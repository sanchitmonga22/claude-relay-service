const mockConfig = { claude: { overloadHandling: { enabled: 0 } } }
const mockRedisStore = new Map()
const mockRedisDel = jest.fn(async (key) => {
  mockRedisStore.delete(key)
  return 1
})
const mockRedisGet = jest.fn(async (key) => mockRedisStore.get(key) || null)
const mockRedisSetex = jest.fn(async (key, _ttl, val) => {
  mockRedisStore.set(key, val)
  return 'OK'
})
const mockRedisTtl = jest.fn(async () => 15 * 24 * 3600)
const mockRedisExpire = jest.fn(async () => 1)
// Opt-in per test: mirrors the two conditional Lua scripts in unifiedClaudeScheduler (atomic like real Redis EVAL).
let mockEvalEnabled = false
const mockRedisEval = jest.fn(async (script, _numKeys, key, expectedId, ttl, value) => {
  const raw = mockRedisStore.get(key)
  const currentId = raw ? JSON.parse(raw).accountId : null
  if (script.includes('SETEX')) {
    if (!raw || currentId === expectedId) {
      mockRedisStore.set(key, value)
      return 1
    }
    return 0
  }
  if (raw && currentId === expectedId) {
    mockRedisStore.delete(key)
    return 1
  }
  return 0
})

jest.mock('../config/config', () => mockConfig)
jest.mock('../src/services/account/claudeAccountService', () => ({
  isAccountRateLimited: jest.fn(async () => false),
  isAccountModelRateLimited: jest.fn(async () => false),
  isAccountOverloaded: jest.fn(async () => false),
  clearExpiredModelRateLimit: jest.fn(async () => ({ success: true })),
  getAccountRateLimitInfo: jest.fn(async () => ({ rateLimitEndAt: null })),
  getAccountModelRateLimitInfo: jest.fn(async () => ({ resetAt: null }))
}))
jest.mock('../src/services/account/claudeConsoleAccountService', () => ({
  getAllAccounts: jest.fn(async () => [
    {
      id: 'console-1',
      name: 'Console-1',
      isActive: true,
      status: 'active',
      accountType: 'shared',
      schedulable: true,
      priority: 50,
      maxConcurrentTasks: 0
    }
  ]),
  isAccountBlocked: jest.fn(async () => false),
  isAccountQuotaExceeded: jest.fn(async () => false),
  isSubscriptionExpired: jest.fn(() => false),
  checkQuotaUsage: jest.fn(async () => {}),
  isAccountRateLimited: jest.fn(async () => false),
  isCountTokensUnavailable: jest.fn(async () => false)
}))
jest.mock('../src/services/account/bedrockAccountService', () => ({
  getAllAccounts: jest.fn(async () => ({ success: true, data: [] }))
}))
jest.mock('../src/services/account/ccrAccountService', () => ({
  getAllAccounts: jest.fn(async () => []),
  getAccount: jest.fn(async () => null),
  isSubscriptionExpired: jest.fn(() => false),
  checkQuotaUsage: jest.fn(async () => {}),
  isAccountRateLimited: jest.fn(async () => false),
  isAccountQuotaExceeded: jest.fn(async () => false),
  isAccountOverloaded: jest.fn(async () => false)
}))
jest.mock('../src/services/accountGroupService', () => ({}))
jest.mock('../src/models/redis', () => ({
  getAllClaudeAccounts: jest.fn(async () => []),
  getClaudeAccount: jest.fn(async () => null),
  getClientSafe: () => ({
    get: mockRedisGet,
    setex: mockRedisSetex,
    del: mockRedisDel,
    ttl: mockRedisTtl,
    expire: mockRedisExpire,
    ...(mockEvalEnabled ? { eval: mockRedisEval } : {})
  }),
  getSessionAccountMapping: jest.fn(async () => null),
  deleteSessionAccountMapping: jest.fn(async () => {})
}))
jest.mock('../src/utils/logger', () => ({
  debug: jest.fn(),
  info: jest.fn(),
  warn: jest.fn(),
  error: jest.fn(),
  success: jest.fn()
}))
jest.mock('../src/utils/upstreamErrorHelper', () => ({
  isTempUnavailable: jest.fn(async () => false)
}))

const claudeAccountService = require('../src/services/account/claudeAccountService')
const redis = require('../src/models/redis')
const scheduler = require('../src/services/scheduler/unifiedClaudeScheduler')
const { loadTracker } = require('../src/services/scheduler/claudeAccountScorer')

const futureIso = (hours) => new Date(Date.now() + hours * 3600 * 1000).toISOString()

const makeOfficialAccount = (id, u7d, hoursLeft) => ({
  id,
  name: id,
  isActive: 'true',
  status: 'active',
  accountType: 'shared',
  schedulable: 'true',
  priority: '50',
  claudeSevenDayUtilization: String(u7d),
  claudeSevenDayResetsAt: futureIso(hoursLeft)
})

const apiKeyData = { id: 'key-pool', name: 'pool-shared' }

describe('unifiedClaudeScheduler urgency-weighted routing & sticky shedding', () => {
  const originalStickyMax = process.env.CLAUDE_STICKY_MAX_INFLIGHT

  beforeEach(() => {
    jest.clearAllMocks()
    mockRedisStore.clear()
    mockEvalEnabled = false
    loadTracker.reset()
    delete process.env.CLAUDE_STICKY_MAX_INFLIGHT
    claudeAccountService.isAccountRateLimited.mockResolvedValue(false)
    claudeAccountService.isAccountModelRateLimited.mockResolvedValue(false)
    claudeAccountService.isAccountOverloaded.mockResolvedValue(false)
  })

  afterAll(() => {
    if (originalStickyMax !== undefined) {
      process.env.CLAUDE_STICKY_MAX_INFLIGHT = originalStickyMax
    } else {
      delete process.env.CLAUDE_STICKY_MAX_INFLIGHT
    }
  })

  test('preserves healthy sticky mapping below sticky concurrency threshold', async () => {
    const acctA = makeOfficialAccount('acct-a', 50, 100)
    const acctB = makeOfficialAccount('acct-b', 40, 24)
    redis.getAllClaudeAccounts.mockResolvedValue([acctA, acctB])
    redis.getClaudeAccount.mockImplementation(async (id) => (id === 'acct-a' ? acctA : acctB))

    await scheduler.setSessionMapping('sess-1', 'acct-a', 'claude-official')
    const picked = await scheduler.selectAccountForApiKey(apiKeyData, 'sess-1', 'claude-opus-5-6')

    expect(picked).toEqual({ accountId: 'acct-a', accountType: 'claude-official' })
    // Synchronously reserves load for sticky hit
    expect(loadTracker.getEffectiveLoad('acct-a')).toBe(1)
  })

  test('spills saturated sticky session to less-loaded account without overwriting sticky mapping', async () => {
    process.env.CLAUDE_STICKY_MAX_INFLIGHT = '2'
    const acctA = makeOfficialAccount('acct-a', 40, 48)
    const acctB = makeOfficialAccount('acct-b', 50, 100)
    redis.getAllClaudeAccounts.mockResolvedValue([acctA, acctB])
    redis.getClaudeAccount.mockImplementation(async (id) => (id === 'acct-a' ? acctA : acctB))

    await scheduler.setSessionMapping('sess-busy', 'acct-a', 'claude-official')
    const rel1 = loadTracker.acquireInflight('acct-a')
    const rel2 = loadTracker.acquireInflight('acct-a')

    mockRedisSetex.mockClear()
    mockRedisDel.mockClear()

    const picked = await scheduler.selectAccountForApiKey(
      apiKeyData,
      'sess-busy',
      'claude-opus-5-6',
      null,
      { onlyAccountTypes: ['claude-official'] }
    )

    expect(picked).toEqual({ accountId: 'acct-b', accountType: 'claude-official', spilled: true })
    // Original sticky mapping must remain intact on acct-a
    expect(mockRedisSetex).not.toHaveBeenCalled()
    expect(mockRedisDel).not.toHaveBeenCalled()
    const mapped = await scheduler._getSessionMapping('sess-busy')
    expect(mapped.accountId).toBe('acct-a')

    rel1()
    rel2()
  })

  test('conditional clearSessionMapping only deletes when mapping matches expectedAccountId', async () => {
    await scheduler.setSessionMapping('sess-race', 'acct-b', 'claude-official')
    mockRedisDel.mockClear()

    // Late failure on acct-a must NOT wipe newer healthy mapping to acct-b
    await scheduler.clearSessionMapping('sess-race', 'acct-a')
    expect(mockRedisDel).not.toHaveBeenCalled()
    expect((await scheduler._getSessionMapping('sess-race')).accountId).toBe('acct-b')

    // Matching expectedAccountId deletes mapping
    await scheduler.clearSessionMapping('sess-race', 'acct-b')
    expect(mockRedisDel).toHaveBeenCalledTimes(1)
  })

  test('onlyAccountTypes restricts failover selection strictly to claude-official (never console)', async () => {
    const acctA = makeOfficialAccount('acct-a', 30, 48)
    redis.getAllClaudeAccounts.mockResolvedValue([acctA])

    await expect(
      scheduler.selectAccountForApiKey(apiKeyData, 'sess-failover', 'claude-opus-5-6', null, {
        excludeAccountIds: new Set(['acct-a']),
        bypassSticky: true,
        persistSticky: false,
        onlyAccountTypes: ['claude-official']
      })
    ).rejects.toThrow(/No available Claude accounts/)
  })

  test('skips overloaded official accounts when isAccountOverloaded returns true', async () => {
    const acctA = makeOfficialAccount('acct-a', 40, 24)
    const acctB = makeOfficialAccount('acct-b', 40, 120)
    redis.getAllClaudeAccounts.mockResolvedValue([acctA, acctB])
    claudeAccountService.isAccountOverloaded.mockImplementation(async (id) => id === 'acct-a')

    const picked = await scheduler.selectAccountForApiKey(
      apiKeyData,
      null,
      'claude-opus-5-6',
      null,
      { onlyAccountTypes: ['claude-official'] }
    )
    expect(picked).toEqual({ accountId: 'acct-b', accountType: 'claude-official' })
  })

  test('concurrent sticky selections reserve synchronously before TTL renewal to prevent burst overshoot', async () => {
    process.env.CLAUDE_STICKY_MAX_INFLIGHT = '4'
    const acctA = makeOfficialAccount('acct-a', 40, 48)
    const acctB = makeOfficialAccount('acct-b', 40, 48)
    redis.getAllClaudeAccounts.mockResolvedValue([acctA, acctB])
    redis.getClaudeAccount.mockImplementation(async (id) => (id === 'acct-a' ? acctA : acctB))

    await scheduler.setSessionMapping('sess-concurrent', 'acct-a', 'claude-official')
    // Simulate 3 active inflight requests already on acct-a (1 slot below threshold 4)
    const r1 = loadTracker.acquireInflight('acct-a')
    const r2 = loadTracker.acquireInflight('acct-a')
    const r3 = loadTracker.acquireInflight('acct-a')

    // Slow down TTL check so all 5 concurrent calls overlap
    mockRedisTtl.mockImplementation(
      () => new Promise((resolve) => setTimeout(() => resolve(100), 15))
    )

    const results = await Promise.all(
      Array.from({ length: 5 }, () =>
        scheduler.selectAccountForApiKey(apiKeyData, 'sess-concurrent', 'claude-opus-5-6', null, {
          onlyAccountTypes: ['claude-official']
        })
      )
    )

    const pickedA = results.filter((r) => r.accountId === 'acct-a')
    const spilledToB = results.filter((r) => r.accountId === 'acct-b' && r.spilled === true)
    expect(pickedA).toHaveLength(1)
    expect(spilledToB).toHaveLength(4)

    r1()
    r2()
    r3()
  })

  test('sticky session on a created seat re-picks an active seat, replaces the old mapping, then sticks', async () => {
    const created = { ...makeOfficialAccount('acct-created', 0, 12), status: 'created' }
    const active = makeOfficialAccount('acct-active', 50, 100)
    redis.getAllClaudeAccounts.mockResolvedValue([created, active])
    redis.getClaudeAccount.mockImplementation(async (id) =>
      id === 'acct-created' ? created : id === 'acct-active' ? active : null
    )

    mockEvalEnabled = true
    await scheduler.setSessionMapping('sess-created', 'acct-created', 'claude-official')
    mockRedisDel.mockClear()

    const picked = await scheduler.selectAccountForApiKey(
      apiKeyData,
      'sess-created',
      'claude-opus-5-6',
      null,
      { onlyAccountTypes: ['claude-official'] }
    )

    expect(picked).toEqual({ accountId: 'acct-active', accountType: 'claude-official' })
    // The created-seat mapping is replaced in one conditional write, never left missing.
    expect(mockRedisDel).not.toHaveBeenCalled()
    expect(mockRedisEval).toHaveBeenCalledWith(
      expect.stringContaining('SETEX'),
      1,
      expect.stringContaining('sess-created'),
      'acct-created',
      expect.any(String),
      expect.stringContaining('acct-active')
    )
    expect((await scheduler._getSessionMapping('sess-created')).accountId).toBe('acct-active')
    expect(loadTracker.getEffectiveLoad('acct-created')).toBe(0)

    // Next turn sticks to the new active seat without touching the mapping again.
    mockRedisDel.mockClear()
    const next = await scheduler.selectAccountForApiKey(
      apiKeyData,
      'sess-created',
      'claude-opus-5-6',
      null,
      { onlyAccountTypes: ['claude-official'] }
    )
    expect(next).toEqual({ accountId: 'acct-active', accountType: 'claude-official' })
    expect(mockRedisDel).not.toHaveBeenCalled()
  })

  test('a turn arriving mid-rebind cannot overwrite the rebind that landed first', async () => {
    const logger = require('../src/utils/logger')
    const created = { ...makeOfficialAccount('acct-created', 0, 12), status: 'created' }
    const activeA = makeOfficialAccount('acct-a', 50, 100)
    const activeB = makeOfficialAccount('acct-b', 50, 100)
    const byId = { 'acct-created': created, 'acct-a': activeA, 'acct-b': activeB }
    redis.getClaudeAccount.mockImplementation(async (id) => byId[id] || null)

    // Turn Y's pool scan waits until turn X has written its new mapping.
    let openGate
    const gate = new Promise((resolve) => {
      openGate = resolve
    })
    let scans = 0
    redis.getAllClaudeAccounts.mockImplementation(async () => {
      scans++
      if (scans > 1) {
        await gate
      }
      return [created, activeA, activeB]
    })
    const defaultEval = mockRedisEval.getMockImplementation()
    mockRedisEval.mockImplementation(async (...args) => {
      const result = await defaultEval(...args)
      if (args[0].includes('SETEX')) {
        openGate()
      }
      return result
    })

    mockEvalEnabled = true
    await scheduler.setSessionMapping('sess-mid-rebind', 'acct-created', 'claude-official')

    const turn = (r) =>
      scheduler.selectAccountForApiKey(apiKeyData, 'sess-mid-rebind', 'claude-opus-5-6', null, {
        onlyAccountTypes: ['claude-official'],
        randomFn: () => r
      })
    // Start turn Y right after turn X decides to leave the created seat.
    let turnY = null
    logger.warn.mockImplementation((msg) => {
      if (!turnY && String(msg).includes('re-picking')) {
        turnY = Promise.resolve().then(() => turn(0.01))
      }
    })

    try {
      const pickX = await turn(0.01)
      const pickY = await turnY
      // X's rebind landed first; Y follows it instead of overwriting it.
      expect(pickX.accountId).toBe('acct-a')
      expect(pickY.accountId).toBe('acct-a')
      expect((await scheduler._getSessionMapping('sess-mid-rebind')).accountId).toBe('acct-a')
    } finally {
      logger.warn.mockImplementation(() => {})
      mockRedisEval.mockImplementation(defaultEval)
      openGate()
    }
  })

  test('sticky session on a created seat stays put when no active OAuth seat exists', async () => {
    const created = { ...makeOfficialAccount('acct-created', 0, 12), status: 'created' }
    const created2 = { ...makeOfficialAccount('acct-created-2', 0, 12), status: 'created' }
    redis.getAllClaudeAccounts.mockResolvedValue([created, created2])
    redis.getClaudeAccount.mockImplementation(async (id) =>
      id === 'acct-created' ? created : id === 'acct-created-2' ? created2 : null
    )

    await scheduler.setSessionMapping('sess-created-only', 'acct-created', 'claude-official')
    mockRedisDel.mockClear()
    mockRedisSetex.mockClear()

    const picked = await scheduler.selectAccountForApiKey(
      apiKeyData,
      'sess-created-only',
      'claude-opus-5-6',
      null,
      { onlyAccountTypes: ['claude-official'] }
    )

    expect(picked).toEqual({ accountId: 'acct-created', accountType: 'claude-official' })
    expect(mockRedisDel).not.toHaveBeenCalled()
    expect(mockRedisSetex).not.toHaveBeenCalled()
    expect((await scheduler._getSessionMapping('sess-created-only')).accountId).toBe('acct-created')
  })

  test('sticky session on an active seat does not trigger a pool scan', async () => {
    const acctA = makeOfficialAccount('acct-a', 50, 100)
    const acctB = makeOfficialAccount('acct-b', 40, 24)
    redis.getAllClaudeAccounts.mockResolvedValue([acctA, acctB])
    redis.getClaudeAccount.mockImplementation(async (id) => (id === 'acct-a' ? acctA : acctB))

    await scheduler.setSessionMapping('sess-active', 'acct-a', 'claude-official')
    redis.getAllClaudeAccounts.mockClear()

    const picked = await scheduler.selectAccountForApiKey(
      apiKeyData,
      'sess-active',
      'claude-opus-5-6'
    )
    expect(picked).toEqual({ accountId: 'acct-a', accountType: 'claude-official' })
    expect(redis.getAllClaudeAccounts).not.toHaveBeenCalled()
  })

  test('a stale rebind from a created seat does not overwrite a newer mapping', async () => {
    const created = { ...makeOfficialAccount('acct-created', 0, 12), status: 'created' }
    const activeB = makeOfficialAccount('acct-b', 10, 48)
    redis.getAllClaudeAccounts.mockResolvedValue([created, activeB])
    redis.getClaudeAccount.mockImplementation(async (id) =>
      id === 'acct-created' ? created : id === 'acct-b' ? activeB : null
    )

    // Another request already rebound this session to acct-a; this one read the old mapping.
    await scheduler.setSessionMapping('sess-stale', 'acct-a', 'claude-official')
    const spy = jest
      .spyOn(scheduler, '_getSessionMapping')
      .mockResolvedValueOnce({ accountId: 'acct-created', accountType: 'claude-official' })

    try {
      const picked = await scheduler.selectAccountForApiKey(
        apiKeyData,
        'sess-stale',
        'claude-opus-5-6',
        null,
        { onlyAccountTypes: ['claude-official'] }
      )
      expect(picked).toEqual({ accountId: 'acct-b', accountType: 'claude-official' })
    } finally {
      spy.mockRestore()
    }
    expect((await scheduler._getSessionMapping('sess-stale')).accountId).toBe('acct-a')
  })

  test('a failed status read while checking a sticky seat keeps the sticky seat', async () => {
    const created = { ...makeOfficialAccount('acct-created', 0, 12), status: 'created' }
    const active = makeOfficialAccount('acct-active', 50, 100)
    redis.getAllClaudeAccounts.mockResolvedValue([created, active])
    let createdReads = 0
    redis.getClaudeAccount.mockImplementation(async (id) => {
      if (id === 'acct-created') {
        createdReads++
        if (createdReads === 2) {
          throw new Error('redis blip')
        }
        return created
      }
      return id === 'acct-active' ? active : null
    })

    await scheduler.setSessionMapping('sess-blip', 'acct-created', 'claude-official')
    const picked = await scheduler.selectAccountForApiKey(
      apiKeyData,
      'sess-blip',
      'claude-opus-5-6',
      null,
      { onlyAccountTypes: ['claude-official'] }
    )
    expect(picked).toEqual({ accountId: 'acct-created', accountType: 'claude-official' })
  })

  test('Bedrock is not picked when onlyAccountTypes leaves it out', async () => {
    const bedrockAccountService = require('../src/services/account/bedrockAccountService')
    const created = {
      ...makeOfficialAccount('acct-created', 0, 12),
      status: 'created',
      priority: '1'
    }
    const active = makeOfficialAccount('acct-active', 40, 48)
    redis.getAllClaudeAccounts.mockResolvedValue([created, active])
    bedrockAccountService.getAllAccounts.mockResolvedValueOnce({
      success: true,
      data: [
        {
          id: 'bedrock-10',
          name: 'bedrock-10',
          isActive: true,
          accountType: 'shared',
          schedulable: true,
          priority: 10
        }
      ]
    })

    const picked = await scheduler.selectAccountForApiKey(
      apiKeyData,
      null,
      'claude-opus-5-6',
      null,
      { onlyAccountTypes: ['claude-official', 'claude-console'] }
    )
    expect(picked).toEqual({ accountId: 'acct-active', accountType: 'claude-official' })
  })

  test('an excluded higher-priority console account does not win the shared pool', async () => {
    const claudeConsoleAccountService = require('../src/services/account/claudeConsoleAccountService')
    const acctA = makeOfficialAccount('acct-a', 40, 48)
    redis.getAllClaudeAccounts.mockResolvedValue([acctA])
    claudeConsoleAccountService.getAllAccounts.mockResolvedValueOnce([
      {
        id: 'console-top',
        name: 'Console-top',
        isActive: true,
        status: 'active',
        accountType: 'shared',
        schedulable: true,
        priority: 1,
        maxConcurrentTasks: 0
      }
    ])

    const picked = await scheduler.selectAccountForApiKey(
      apiKeyData,
      null,
      'claude-opus-5-6',
      null,
      {
        excludeAccountIds: new Set(['console-top']),
        bypassSticky: true,
        persistSticky: false
      }
    )
    expect(picked).toEqual({ accountId: 'acct-a', accountType: 'claude-official' })
  })

  describe('count_tokens never takes Bedrock while another account is available', () => {
    const bedrockAt10 = () => ({
      success: true,
      data: [
        {
          id: 'bedrock-10',
          name: 'bedrock-10',
          isActive: true,
          accountType: 'shared',
          schedulable: true,
          priority: 10
        }
      ]
    })

    test('a new count_tokens session is not sent to Bedrock when only a non-active seat outranks it', async () => {
      const bedrockAccountService = require('../src/services/account/bedrockAccountService')
      const created = {
        ...makeOfficialAccount('acct-created', 0, 12),
        status: 'created',
        priority: '1'
      }
      const active = makeOfficialAccount('acct-active', 40, 48)
      redis.getAllClaudeAccounts.mockResolvedValue([created, active])
      bedrockAccountService.getAllAccounts.mockResolvedValue(bedrockAt10())

      try {
        const counted = await scheduler.selectAccountForApiKey(
          apiKeyData,
          null,
          'claude-opus-5-6',
          null,
          { countTokens: true }
        )
        // spilled: the pick is not mapped, so relay failover does not map it either.
        expect(counted).toEqual({
          accountId: 'acct-active',
          accountType: 'claude-official',
          spilled: true
        })

        // Messages requests still get the priority fix: Bedrock beats the eligible OAuth seat.
        const message = await scheduler.selectAccountForApiKey(apiKeyData, null, 'claude-opus-5-6')
        expect(message).toEqual({ accountId: 'bedrock-10', accountType: 'bedrock' })
      } finally {
        bedrockAccountService.getAllAccounts.mockResolvedValue({ success: true, data: [] })
      }
    })

    test('a count_tokens turn leaving a created seat picks OAuth over Bedrock and leaves the mapping', async () => {
      const bedrockAccountService = require('../src/services/account/bedrockAccountService')
      const created = { ...makeOfficialAccount('acct-created', 0, 12), status: 'created' }
      const active = makeOfficialAccount('acct-active', 40, 48)
      redis.getAllClaudeAccounts.mockResolvedValue([created, active])
      redis.getClaudeAccount.mockImplementation(async (id) =>
        id === 'acct-created' ? created : id === 'acct-active' ? active : null
      )
      bedrockAccountService.getAllAccounts.mockResolvedValue(bedrockAt10())

      mockEvalEnabled = true
      await scheduler.setSessionMapping('sess-count', 'acct-created', 'claude-official')
      mockRedisEval.mockClear()
      mockRedisSetex.mockClear()

      try {
        const counted = await scheduler.selectAccountForApiKey(
          apiKeyData,
          'sess-count',
          'claude-opus-5-6',
          null,
          { countTokens: true }
        )
        // spilled: the pick is not mapped, so relay failover does not map it either.
        expect(counted).toEqual({
          accountId: 'acct-active',
          accountType: 'claude-official',
          spilled: true
        })
        // Passing over Bedrock means the pick is not what a messages turn would map, so no write.
        expect(mockRedisEval).not.toHaveBeenCalled()
        expect(mockRedisSetex).not.toHaveBeenCalled()
        expect((await scheduler._getSessionMapping('sess-count')).accountId).toBe('acct-created')
      } finally {
        bedrockAccountService.getAllAccounts.mockResolvedValue({ success: true, data: [] })
      }
    })

    test('count_tokens does not reuse a Bedrock mapping written by a messages turn, and leaves it in place', async () => {
      const bedrockAccountService = require('../src/services/account/bedrockAccountService')
      const created = {
        ...makeOfficialAccount('acct-created', 0, 12),
        status: 'created',
        priority: '1'
      }
      const active = makeOfficialAccount('acct-active', 40, 48)
      redis.getAllClaudeAccounts.mockResolvedValue([created, active])
      redis.getClaudeAccount.mockImplementation(async (id) =>
        id === 'acct-created' ? created : id === 'acct-active' ? active : null
      )
      bedrockAccountService.getAllAccounts.mockResolvedValue(bedrockAt10())

      try {
        const message = await scheduler.selectAccountForApiKey(
          apiKeyData,
          'sess-msg-then-count',
          'claude-opus-5-6'
        )
        expect(message).toEqual({ accountId: 'bedrock-10', accountType: 'bedrock' })

        const counted = await scheduler.selectAccountForApiKey(
          apiKeyData,
          'sess-msg-then-count',
          'claude-opus-5-6',
          null,
          { countTokens: true }
        )
        // spilled: the pick is not mapped, so relay failover does not map it either.
        expect(counted).toEqual({
          accountId: 'acct-active',
          accountType: 'claude-official',
          spilled: true
        })
        // The messages mapping is untouched, so the next messages turn still sticks to Bedrock.
        expect(await scheduler._getSessionMapping('sess-msg-then-count')).toEqual({
          accountId: 'bedrock-10',
          accountType: 'bedrock'
        })
        expect(loadTracker.getEffectiveLoad('acct-active')).toBe(1)
      } finally {
        bedrockAccountService.getAllAccounts.mockResolvedValue({ success: true, data: [] })
      }
    })

    test('count_tokens after a messages rebind from a created seat to Bedrock still picks OAuth', async () => {
      const bedrockAccountService = require('../src/services/account/bedrockAccountService')
      const created = { ...makeOfficialAccount('acct-created', 0, 12), status: 'created' }
      const active = makeOfficialAccount('acct-active', 40, 48)
      redis.getAllClaudeAccounts.mockResolvedValue([created, active])
      redis.getClaudeAccount.mockImplementation(async (id) =>
        id === 'acct-created' ? created : id === 'acct-active' ? active : null
      )
      bedrockAccountService.getAllAccounts.mockResolvedValue(bedrockAt10())
      mockEvalEnabled = true
      await scheduler.setSessionMapping('sess-rebind-count', 'acct-created', 'claude-official')

      try {
        const message = await scheduler.selectAccountForApiKey(
          apiKeyData,
          'sess-rebind-count',
          'claude-opus-5-6'
        )
        expect(message).toEqual({ accountId: 'bedrock-10', accountType: 'bedrock' })

        const counted = await scheduler.selectAccountForApiKey(
          apiKeyData,
          'sess-rebind-count',
          'claude-opus-5-6',
          null,
          { countTokens: true }
        )
        // spilled: the pick is not mapped, so relay failover does not map it either.
        expect(counted).toEqual({
          accountId: 'acct-active',
          accountType: 'claude-official',
          spilled: true
        })
        expect((await scheduler._getSessionMapping('sess-rebind-count')).accountId).toBe(
          'bedrock-10'
        )
      } finally {
        bedrockAccountService.getAllAccounts.mockResolvedValue({ success: true, data: [] })
      }
    })

    test('count_tokens in a pool without Bedrock maps a new session as before', async () => {
      const active = makeOfficialAccount('acct-active', 40, 48)
      redis.getAllClaudeAccounts.mockResolvedValue([active])

      const counted = await scheduler.selectAccountForApiKey(
        apiKeyData,
        'sess-count-new',
        'claude-opus-5-6',
        null,
        { countTokens: true }
      )
      expect(counted).toEqual({ accountId: 'acct-active', accountType: 'claude-official' })
      expect((await scheduler._getSessionMapping('sess-count-new')).accountId).toBe('acct-active')
    })

    test('count_tokens maps a new session as before when Bedrock is in the pool but cannot win', async () => {
      const bedrockAccountService = require('../src/services/account/bedrockAccountService')
      const activeA = makeOfficialAccount('acct-a', 40, 48)
      redis.getAllClaudeAccounts.mockResolvedValue([activeA])
      bedrockAccountService.getAllAccounts.mockResolvedValue({
        success: true,
        data: [{ ...bedrockAt10().data[0], id: 'bedrock-90', name: 'bedrock-90', priority: 90 }]
      })
      try {
        const counted = await scheduler.selectAccountForApiKey(
          apiKeyData,
          'sess-count-low-bedrock',
          'claude-opus-5-6',
          null,
          { countTokens: true }
        )
        expect(counted).toEqual({ accountId: 'acct-a', accountType: 'claude-official' })
        expect((await scheduler._getSessionMapping('sess-count-low-bedrock')).accountId).toBe(
          'acct-a'
        )
      } finally {
        bedrockAccountService.getAllAccounts.mockResolvedValue({ success: true, data: [] })
      }
    })

    test('count_tokens passing over Bedrock does not land on a console account that cannot count', async () => {
      const bedrockAccountService = require('../src/services/account/bedrockAccountService')
      const claudeConsoleAccountService = require('../src/services/account/claudeConsoleAccountService')
      const created = {
        ...makeOfficialAccount('acct-created', 0, 12),
        status: 'created',
        priority: '1'
      }
      const active = makeOfficialAccount('acct-active', 40, 48)
      redis.getAllClaudeAccounts.mockResolvedValue([created, active])
      bedrockAccountService.getAllAccounts.mockResolvedValue({
        success: true,
        data: [{ ...bedrockAt10().data[0], id: 'bedrock-5', name: 'bedrock-5', priority: 5 }]
      })
      claudeConsoleAccountService.getAllAccounts.mockResolvedValueOnce([
        {
          id: 'console-no-count',
          name: 'console-no-count',
          isActive: true,
          status: 'active',
          accountType: 'shared',
          schedulable: true,
          priority: 10,
          maxConcurrentTasks: 0
        }
      ])
      claudeConsoleAccountService.isCountTokensUnavailable.mockImplementation(
        async (id) => id === 'console-no-count'
      )
      try {
        const counted = await scheduler.selectAccountForApiKey(
          apiKeyData,
          null,
          'claude-opus-5-6',
          null,
          { countTokens: true }
        )
        expect(counted).toEqual({
          accountId: 'acct-active',
          accountType: 'claude-official',
          spilled: true
        })
      } finally {
        bedrockAccountService.getAllAccounts.mockResolvedValue({ success: true, data: [] })
        claudeConsoleAccountService.isCountTokensUnavailable.mockResolvedValue(false)
      }
    })

    test('count_tokens in a Bedrock-only pool still gets Bedrock (the route answers 501 as before)', async () => {
      const bedrockAccountService = require('../src/services/account/bedrockAccountService')
      const claudeConsoleAccountService = require('../src/services/account/claudeConsoleAccountService')
      redis.getAllClaudeAccounts.mockResolvedValue([])
      claudeConsoleAccountService.getAllAccounts.mockResolvedValueOnce([])
      bedrockAccountService.getAllAccounts.mockResolvedValue(bedrockAt10())
      try {
        const counted = await scheduler.selectAccountForApiKey(
          apiKeyData,
          null,
          'claude-opus-5-6',
          null,
          { countTokens: true }
        )
        expect(counted).toEqual({ accountId: 'bedrock-10', accountType: 'bedrock' })
      } finally {
        bedrockAccountService.getAllAccounts.mockResolvedValue({ success: true, data: [] })
      }
    })
  })

  describe('two turns leaving the same created seat at once', () => {
    const created = { ...makeOfficialAccount('acct-created', 0, 12), status: 'created' }
    // acct-a ranks first, acct-b second; randomFn 0.99 draws acct-b.
    const activeA = makeOfficialAccount('acct-a', 80, 24)
    const activeB = makeOfficialAccount('acct-b', 10, 160)

    // The other turn already replaced the created-seat mapping with `winner`; this turn read the
    // old mapping before that write, picks acct-b and loses the conditional write.
    const losingTurn = async (pool, winner, options = {}) => {
      redis.getAllClaudeAccounts.mockResolvedValue(pool)
      const byId = Object.fromEntries(pool.map((acc) => [acc.id, acc]))
      redis.getClaudeAccount.mockImplementation(async (id) => byId[id] || null)
      mockEvalEnabled = true
      await scheduler._setSessionMapping('sess-split', winner.accountId, winner.accountType)
      const spy = jest
        .spyOn(scheduler, '_getSessionMapping')
        .mockResolvedValueOnce({ accountId: 'acct-created', accountType: 'claude-official' })
      try {
        return await scheduler.selectAccountForApiKey(
          apiKeyData,
          'sess-split',
          'claude-opus-5-6',
          null,
          { randomFn: () => 0.99, ...options }
        )
      } finally {
        spy.mockRestore()
      }
    }

    test('the losing turn uses the seat the winning turn mapped and drops its own reservation', async () => {
      const picked = await losingTurn([created, activeA, activeB], {
        accountId: 'acct-a',
        accountType: 'claude-official'
      })
      expect(picked).toEqual({ accountId: 'acct-a', accountType: 'claude-official' })
      expect((await scheduler._getSessionMapping('sess-split')).accountId).toBe('acct-a')
      expect(loadTracker.getEffectiveLoad('acct-a')).toBe(1)
      expect(loadTracker.getEffectiveLoad('acct-b')).toBe(0)
    })

    test('does not follow a winning mapping that points at CCR', async () => {
      const ccrAccountService = require('../src/services/account/ccrAccountService')
      // A healthy CCR account, reachable only by `ccr,`-prefixed requests.
      ccrAccountService.getAccount.mockResolvedValue({
        id: 'ccr-1',
        name: 'ccr-1',
        isActive: true,
        status: 'active',
        schedulable: true
      })
      try {
        const picked = await losingTurn([created, activeA, activeB], {
          accountId: 'ccr-1',
          accountType: 'ccr'
        })
        expect(picked).toEqual({ accountId: 'acct-b', accountType: 'claude-official' })
        expect(loadTracker.getEffectiveLoad('acct-b')).toBe(1)
      } finally {
        ccrAccountService.getAccount.mockResolvedValue(null)
      }
    })

    test('does not follow a winning mapping that points at another non-active seat', async () => {
      const created2 = { ...makeOfficialAccount('acct-created-2', 0, 12), status: 'created' }
      const picked = await losingTurn([created, created2, activeA, activeB], {
        accountId: 'acct-created-2',
        accountType: 'claude-official'
      })
      expect(picked.accountId).not.toBe('acct-created-2')
      expect(loadTracker.getEffectiveLoad('acct-created-2')).toBe(0)
      expect(loadTracker.getEffectiveLoad(picked.accountId)).toBe(1)
    })

    test('does not follow a winning seat this request may not use', async () => {
      const picked = await losingTurn(
        [created, activeA, activeB],
        { accountId: 'acct-a', accountType: 'claude-official' },
        { excludeAccountIds: ['acct-a'] }
      )
      expect(picked).toEqual({ accountId: 'acct-b', accountType: 'claude-official' })
      expect(loadTracker.getEffectiveLoad('acct-a')).toBe(0)
    })

    test('does not follow a winning seat that became unavailable after the pool scan', async () => {
      const original = scheduler._isAccountAvailable.bind(scheduler)
      const spy = jest
        .spyOn(scheduler, '_isAccountAvailable')
        .mockImplementation(async (id, type, model) =>
          id === 'acct-a' ? false : original(id, type, model)
        )
      try {
        const picked = await losingTurn([created, activeA, activeB], {
          accountId: 'acct-a',
          accountType: 'claude-official'
        })
        expect(picked).toEqual({ accountId: 'acct-b', accountType: 'claude-official' })
        expect(loadTracker.getEffectiveLoad('acct-a')).toBe(0)
        expect(loadTracker.getEffectiveLoad('acct-b')).toBe(1)
      } finally {
        spy.mockRestore()
      }
    })

    test('does not follow a winning seat that is already at the sticky concurrency limit', async () => {
      process.env.CLAUDE_STICKY_MAX_INFLIGHT = '1'
      loadTracker.reserveSelection('acct-a')
      // acct-a's load now ranks it below acct-b, so the first draw picks acct-b.
      const picked = await losingTurn(
        [created, activeA, activeB],
        { accountId: 'acct-a', accountType: 'claude-official' },
        { randomFn: () => 0.01 }
      )
      expect(picked).toEqual({ accountId: 'acct-b', accountType: 'claude-official' })
      expect(loadTracker.getEffectiveLoad('acct-a')).toBe(1)
      expect(loadTracker.getEffectiveLoad('acct-b')).toBe(1)
    })
  })

  test('bound claude-console account is ignored when onlyAccountTypes restricts to claude-official', async () => {
    const acctA = makeOfficialAccount('acct-a', 40, 48)
    redis.getAllClaudeAccounts.mockResolvedValue([acctA])
    const keyWithBoundConsole = {
      id: 'key-mixed',
      name: 'mixed',
      claudeConsoleAccountId: 'console-1'
    }

    const picked = await scheduler.selectAccountForApiKey(
      keyWithBoundConsole,
      null,
      'claude-opus-5-6',
      null,
      { onlyAccountTypes: ['claude-official'] }
    )
    expect(picked).toEqual({ accountId: 'acct-a', accountType: 'claude-official' })
  })
})
