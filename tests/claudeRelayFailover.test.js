const https = require('https')
const fs = require('fs')
const os = require('os')
const path = require('path')
const { execFileSync } = require('child_process')
const { EventEmitter } = require('events')

const mockRedisKv = new Map()
const mockRedisTtls = new Map()
const mockRedisHset = jest.fn(async () => 1)
const mockRedisHdel = jest.fn(async () => 2)
const mockHgetall = jest.fn(async () => ({}))
const mockSetClaudeAccount = jest.fn(async () => {})
const mockSetex = jest.fn(async (key, ttl, val) => {
  mockRedisKv.set(key, val)
  mockRedisTtls.set(key, ttl)
  return 'OK'
})
const mockTtl = jest.fn(async (key) => (mockRedisTtls.has(key) ? mockRedisTtls.get(key) : -2))
const mockDel = jest.fn(async (key) => {
  mockRedisKv.delete(key)
  mockRedisTtls.delete(key)
  return 1
})

const mockConfig = {
  requestTimeout: 10000,
  upstreamError: {},
  claude: {
    apiVersion: '2023-06-01',
    betaHeader: 'oauth-2025-04-20',
    systemPrompt: '',
    overloadHandling: { enabled: 10 }
  }
}

jest.mock('../config/config', () => mockConfig)
jest.mock('../src/models/redis', () => ({
  client: {
    del: mockDel,
    incr: jest.fn(async () => 1),
    expire: jest.fn(async () => 1),
    get: jest.fn(async () => null),
    hset: mockRedisHset
  },
  getClientSafe: () => ({
    setex: mockSetex,
    ttl: mockTtl,
    del: mockDel,
    hset: mockRedisHset,
    hdel: mockRedisHdel,
    hgetall: mockHgetall,
    zadd: jest.fn(async () => 1),
    expire: jest.fn(async () => 1),
    zremrangebyrank: jest.fn(async () => 1)
  }),
  setex: mockSetex,
  get: jest.fn(async (key) => mockRedisKv.get(key) || null),
  getClaudeAccount: jest.fn(async (id) => ({
    id,
    name: id,
    status: 'active',
    isActive: 'true',
    errorMessage: '529错误 - 过载10分钟'
  })),
  del: mockDel,
  setClaudeAccount: mockSetClaudeAccount
}))
jest.mock('../src/services/account/claudeAccountService', () => ({
  getAccount: jest.fn(async (id) => ({
    id,
    name: id,
    status: 'active',
    isActive: 'true',
    proxy: null
  })),
  getValidAccessToken: jest.fn(async (id) => `token-${id}`),
  clearExpiredOpusRateLimit: jest.fn(async () => {}),
  isAccountOpusRateLimited: jest.fn(async () => false),
  isAccountOverloaded: jest.fn(async () => false),
  markAccountOverloaded: jest.fn(async () => {}),
  removeAccountOverload: jest.fn(async () => {}),
  markAccountModelRateLimited: jest.fn(async () => {}),
  recordServerError: jest.fn(async () => {}),
  getServerErrorCount: jest.fn(async () => 1),
  clearInternalErrors: jest.fn(async () => {}),
  updateSessionWindowStatus: jest.fn(async () => {})
}))
jest.mock('../src/services/scheduler/unifiedClaudeScheduler', () => ({
  selectAccountForApiKey: jest.fn(),
  markAccountRateLimited: jest.fn(async () => {}),
  markAccountTemporarilyUnavailable: jest.fn(async () => {}),
  markAccountBlocked: jest.fn(async () => {}),
  clearSessionMapping: jest.fn(async () => {}),
  setSessionMapping: jest.fn(async () => {})
}))
jest.mock('../src/services/claudeCodeHeadersService', () => ({
  getAccountHeaders: jest.fn(async () => ({})),
  storeAccountHeaders: jest.fn(async () => {})
}))
jest.mock('../src/services/requestIdentityService', () => ({
  ensureAccountIdentity: jest.fn(async () => null)
}))
jest.mock('../src/services/userMessageQueueService', () => ({
  isUserMessageRequest: jest.fn(() => false),
  acquireQueueLock: jest.fn(async () => ({ acquired: false, skipped: true })),
  releaseQueueLock: jest.fn(async () => {})
}))
jest.mock('../src/utils/logger', () => ({
  debug: jest.fn(),
  info: jest.fn(),
  warn: jest.fn(),
  error: jest.fn(),
  success: jest.fn(),
  performance: jest.fn()
}))

const claudeRelayService = require('../src/services/relay/claudeRelayService')
const unifiedClaudeScheduler = require('../src/services/scheduler/unifiedClaudeScheduler')
const claudeAccountService = require('../src/services/account/claudeAccountService')
const upstreamErrorHelper = require('../src/utils/upstreamErrorHelper')
const { loadTracker } = require('../src/services/scheduler/claudeAccountScorer')

function createMockResponseStream(options = {}) {
  const emitter = new EventEmitter()
  const chunks = []
  const headers = new Map()
  const stream = Object.assign(emitter, {
    headersSent: Boolean(options.headersSent),
    writableEnded: false,
    destroyed: false,
    writable: true,
    statusCode: 200,
    status(code) {
      this.statusCode = code
      return this
    },
    setHeader(name, value) {
      headers.set(name.toLowerCase(), value)
    },
    getHeader(name) {
      return headers.get(name.toLowerCase()) || null
    },
    writeHead(code, hdrs = {}) {
      this.statusCode = code
      this.headersSent = true
      Object.entries(hdrs).forEach(([k, v]) => headers.set(k.toLowerCase(), v))
    },
    write(chunk) {
      this.headersSent = true
      chunks.push(typeof chunk === 'string' ? chunk : chunk.toString())
      return true
    },
    end(chunk) {
      if (chunk !== undefined) {
        this.write(chunk)
      }
      this.headersSent = true
      this.writableEnded = true
      this.writable = false
      this.emit('finish')
      this.emit('close')
    },
    getOutput() {
      return chunks.join('')
    }
  })
  return stream
}

describe('upstreamErrorHelper.markTempUnavailableIfLonger', () => {
  beforeEach(() => {
    jest.clearAllMocks()
    mockRedisKv.clear()
    mockRedisTtls.clear()
    mockConfig.upstreamError = {}
  })

  test('never downgrades a longer 401/403 ban with a 15s burst-429 cooldown', async () => {
    await upstreamErrorHelper.markTempUnavailable('acct-ban', 'claude-official', 401, 1800)
    expect(mockSetex).toHaveBeenCalledTimes(1)
    expect(mockRedisTtls.get('temp_unavailable:claude-official:acct-ban')).toBe(1800)

    mockSetex.mockClear()
    const applied = await upstreamErrorHelper.markTempUnavailableIfLonger(
      'acct-ban',
      'claude-official',
      429,
      15
    )
    expect(applied).toMatchObject({ success: true, preserved: true, ttlSeconds: 1800 })
    expect(mockSetex).not.toHaveBeenCalled()
    expect(mockRedisTtls.get('temp_unavailable:claude-official:acct-ban')).toBe(1800)
  })

  test('writes cooldown when no existing key exists or new TTL is longer', async () => {
    const first = await upstreamErrorHelper.markTempUnavailableIfLonger(
      'acct-burst',
      'claude-official',
      429,
      15
    )
    expect(first).toMatchObject({ success: true, ttlSeconds: 15 })
    expect(mockRedisTtls.get('temp_unavailable:claude-official:acct-burst')).toBe(15)

    const second = await upstreamErrorHelper.markTempUnavailableIfLonger(
      'acct-burst',
      'claude-official',
      429,
      45
    )
    expect(second).toMatchObject({ success: true, ttlSeconds: 45 })
    expect(mockRedisTtls.get('temp_unavailable:claude-official:acct-burst')).toBe(45)
  })

  test('respects per-account disableTempUnavailable policy', async () => {
    mockHgetall.mockResolvedValueOnce({ disableTempUnavailable: 'true' })
    const applied = await upstreamErrorHelper.markTempUnavailableIfLonger(
      'acct-disabled',
      'claude-official',
      429,
      15
    )
    expect(applied).toMatchObject({ success: true, skipped: true })
    expect(mockSetex).not.toHaveBeenCalled()
  })
})

describe('claudeAccountService.markAccountOverloaded field-only hset', () => {
  test('uses config.claude.overloadHandling and field-only hset without full-hash setClaudeAccount', async () => {
    jest.clearAllMocks()
    mockConfig.claude.overloadHandling = { enabled: 10 }
    const actualAccountService = jest.requireActual('../src/services/account/claudeAccountService')
    const result = await actualAccountService.markAccountOverloaded('acct-ov')
    expect(result).toMatchObject({ success: true, duration: 10 })
    expect(mockRedisHset).toHaveBeenCalledWith(
      'claude:account:acct-ov',
      expect.objectContaining({
        lastOverloadAt: expect.any(String),
        errorMessage: expect.stringContaining('529')
      })
    )
    expect(mockSetClaudeAccount).not.toHaveBeenCalled()
  })

  test('removeAccountOverload uses field-only hdel and fences against newer overload marks', async () => {
    jest.clearAllMocks()
    mockRedisKv.clear()
    const actualAccountService = jest.requireActual('../src/services/account/claudeAccountService')

    // Newer overload marked AFTER request started must NOT be cleared
    const requestStartedAt = Date.now() - 5000
    mockRedisKv.set(
      'account:overload:acct-ov',
      JSON.stringify({ markedAt: new Date(requestStartedAt + 2000).toISOString() })
    )
    await actualAccountService.removeAccountOverload('acct-ov', requestStartedAt)
    expect(mockDel).not.toHaveBeenCalled()
    expect(mockRedisHdel).not.toHaveBeenCalled()

    // Older overload marked BEFORE request started IS cleared with field-only hdel (no full-hash setClaudeAccount)
    mockRedisKv.set(
      'account:overload:acct-ov',
      JSON.stringify({ markedAt: new Date(requestStartedAt - 2000).toISOString() })
    )
    await actualAccountService.removeAccountOverload('acct-ov', requestStartedAt)
    expect(mockDel).toHaveBeenCalledWith('account:overload:acct-ov')
    expect(mockRedisHdel).toHaveBeenCalledWith(
      'claude:account:acct-ov',
      'errorMessage',
      'lastOverloadAt'
    )
    expect(mockSetClaudeAccount).not.toHaveBeenCalled()
  })
})

describe('claudeRelayService pre-output HTTP failover (local TLS upstream E2E)', () => {
  let server
  let tmpDir
  let serverPort
  let upstreamHandler
  let tlsAgent
  let proxyAgentSpy
  const originalApiUrl = claudeRelayService.claudeApiUrl

  beforeAll(async () => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'crs-failover-tls-'))
    const keyPath = path.join(tmpDir, 'key.pem')
    const certPath = path.join(tmpDir, 'cert.pem')
    execFileSync(
      'openssl',
      [
        'req',
        '-x509',
        '-newkey',
        'rsa:2048',
        '-keyout',
        keyPath,
        '-out',
        certPath,
        '-days',
        '1',
        '-nodes',
        '-subj',
        '/CN=127.0.0.1'
      ],
      { stdio: 'ignore' }
    )

    server = https.createServer(
      {
        key: fs.readFileSync(keyPath),
        cert: fs.readFileSync(certPath)
      },
      (req, res) => {
        const chunks = []
        req.on('data', (c) => chunks.push(c))
        req.on('end', () => {
          const body = Buffer.concat(chunks).toString()
          upstreamHandler(req, res, body)
        })
      }
    )

    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
    serverPort = server.address().port
    tlsAgent = new https.Agent({ rejectUnauthorized: false, keepAlive: false })
  })

  afterAll(async () => {
    claudeRelayService.claudeApiUrl = originalApiUrl
    if (tlsAgent) {
      tlsAgent.destroy()
    }
    if (server) {
      await new Promise((resolve) => server.close(resolve))
    }
    if (tmpDir) {
      fs.rmSync(tmpDir, { recursive: true, force: true })
    }
  })

  beforeEach(() => {
    jest.clearAllMocks()
    mockRedisKv.clear()
    mockRedisTtls.clear()
    loadTracker.reset()
    claudeRelayService.bodyStore.clear()
    claudeRelayService.claudeApiUrl = `https://127.0.0.1:${serverPort}/v1/messages?beta=true`
    proxyAgentSpy = jest.spyOn(claudeRelayService, '_getProxyAgent').mockResolvedValue(tlsAgent)
  })

  afterEach(() => {
    if (proxyAgentSpy) {
      proxyAgentSpy.mockRestore()
    }
  })

  test('streaming E2E: account A burst 429 fails over transparently to account B 200 SSE', async () => {
    const upstreamCalls = []
    upstreamHandler = (req, res) => {
      const auth = req.headers.authorization || ''
      upstreamCalls.push(auth)
      if (auth === 'Bearer token-acct-a') {
        res.writeHead(429, {
          'Content-Type': 'application/json',
          'Retry-After': '12'
        })
        res.end(
          JSON.stringify({
            type: 'error',
            error: { type: 'rate_limit_error', message: 'Concurrent request limit reached' }
          })
        )
        return
      }
      res.writeHead(200, { 'Content-Type': 'text/event-stream' })
      res.write(
        'event: message_start\n' +
          'data: {"type":"message_start","message":{"id":"msg_1","model":"claude-opus-5-6","usage":{"input_tokens":120,"cache_creation_input_tokens":10,"cache_read_input_tokens":500}}}\n\n'
      )
      res.write(
        'event: content_block_delta\n' +
          'data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hello from acct-b"}}\n\n'
      )
      res.write(
        'event: message_delta\n' +
          'data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":45}}\n\n'
      )
      res.write('event: message_stop\ndata: {"type":"message_stop"}\n\n')
      res.end()
    }

    unifiedClaudeScheduler.selectAccountForApiKey.mockImplementation(
      async (_apiKey, _sessionHash, _model, _forced, opts = {}) => {
        expect(opts.onlyAccountTypes).toEqual(['claude-official'])
        expect(opts.excludeAccountIds.has('acct-a')).toBe(true)
        expect(opts.bypassSticky).toBe(true)
        expect(opts.persistSticky).toBe(false)
        return { accountId: 'acct-b', accountType: 'claude-official' }
      }
    )

    const responseStream = createMockResponseStream()
    const usageCaptured = []
    const onAccountSelected = jest.fn(async () => {})
    const requestBody = {
      model: 'claude-opus-5-6',
      max_tokens: 128,
      stream: true,
      metadata: { user_id: 'user_abc_account__session_test-failover-1' },
      messages: [{ role: 'user', content: 'ping' }]
    }

    await claudeRelayService.relayStreamRequestWithUsageCapture(
      requestBody,
      { id: 'key-1', name: 'pool-shared' },
      responseStream,
      {},
      (usage) => usageCaptured.push(usage),
      null,
      {
        initialAccount: { accountId: 'acct-a', accountType: 'claude-official' },
        onAccountSelected
      }
    )

    // Both upstream accounts tried in sequence
    expect(upstreamCalls).toEqual(['Bearer token-acct-a', 'Bearer token-acct-b'])

    // Caller received ONLY clean SSE from acct-b (zero 429 error event)
    const output = responseStream.getOutput()
    expect(output).toContain('hello from acct-b')
    expect(output).not.toContain('Claude API error')
    expect(responseStream.writableEnded).toBe(true)

    // Usage and session binding attributed to winning acct-b
    expect(usageCaptured).toHaveLength(1)
    expect(usageCaptured[0]).toMatchObject({
      accountId: 'acct-b',
      input_tokens: 120,
      output_tokens: 45,
      cache_read_input_tokens: 500
    })
    expect(onAccountSelected).toHaveBeenCalledWith('acct-b', 'claude-official')
    expect(unifiedClaudeScheduler.setSessionMapping).toHaveBeenCalledWith(
      expect.any(String),
      'acct-b',
      'claude-official',
      'acct-a'
    )

    // Burst 429 applied short 12s cooldown to acct-a via Redis SETEX
    expect(mockRedisTtls.get('temp_unavailable:claude-official:acct-a')).toBe(12)
    expect(unifiedClaudeScheduler.clearSessionMapping).toHaveBeenCalledWith(
      expect.any(String),
      'acct-a'
    )

    // Zero inflight or bodyStore leaks
    expect(loadTracker.getInflight('acct-a')).toBe(0)
    expect(loadTracker.getInflight('acct-b')).toBe(0)
    expect(claudeRelayService.bodyStore.size).toBe(0)
  })

  test('streaming E2E: account A 529 overload fails over transparently to account B', async () => {
    upstreamHandler = (req, res) => {
      if (req.headers.authorization === 'Bearer token-acct-a') {
        res.writeHead(529, { 'Content-Type': 'application/json' })
        res.end(
          JSON.stringify({
            type: 'error',
            error: { type: 'overloaded_error', message: 'Overloaded' }
          })
        )
        return
      }
      res.writeHead(200, { 'Content-Type': 'text/event-stream' })
      res.write(
        'event: message_start\n' +
          'data: {"type":"message_start","message":{"model":"claude-opus-5-6","usage":{"input_tokens":10}}}\n\n'
      )
      res.write(
        'event: message_delta\n' + 'data: {"type":"message_delta","usage":{"output_tokens":5}}\n\n'
      )
      res.end()
    }

    unifiedClaudeScheduler.selectAccountForApiKey.mockResolvedValue({
      accountId: 'acct-b',
      accountType: 'claude-official'
    })

    const responseStream = createMockResponseStream()
    await claudeRelayService.relayStreamRequestWithUsageCapture(
      { model: 'claude-opus-5-6', stream: true, messages: [{ role: 'user', content: 'hi' }] },
      { id: 'key-1', name: 'pool-shared' },
      responseStream,
      {},
      () => {},
      null,
      { initialAccount: { accountId: 'acct-a', accountType: 'claude-official' } }
    )

    expect(claudeAccountService.markAccountOverloaded).toHaveBeenCalledWith('acct-a')
    expect(responseStream.getOutput()).toContain('message_delta')
    expect(responseStream.getOutput()).not.toContain('Overloaded')
    expect(loadTracker.getInflight('acct-a')).toBe(0)
    expect(loadTracker.getInflight('acct-b')).toBe(0)
  })

  test('streaming E2E: writes single terminal SSE error when all failover attempts return 429', async () => {
    upstreamHandler = (_req, res) => {
      res.writeHead(429, { 'Content-Type': 'application/json' })
      res.end(JSON.stringify({ error: { message: 'Still rate limited' } }))
    }

    let retryCall = 0
    unifiedClaudeScheduler.selectAccountForApiKey.mockImplementation(async () => {
      retryCall += 1
      if (retryCall === 1) {
        return { accountId: 'acct-b', accountType: 'claude-official' }
      }
      throw new Error('No available Claude accounts')
    })

    const responseStream = createMockResponseStream()
    await expect(
      claudeRelayService.relayStreamRequestWithUsageCapture(
        { model: 'claude-opus-5-6', stream: true, messages: [{ role: 'user', content: 'hi' }] },
        { id: 'key-1', name: 'pool-shared' },
        responseStream,
        {},
        () => {},
        null,
        { initialAccount: { accountId: 'acct-a', accountType: 'claude-official' } }
      )
    ).rejects.toThrow(/Claude API error: 429/)

    const output = responseStream.getOutput()
    expect((output.match(/event: error/g) || []).length).toBe(1)
    expect(output).toContain('Still rate limited')
    expect(responseStream.writableEnded).toBe(true)
    expect(loadTracker.getInflight('acct-a')).toBe(0)
    expect(loadTracker.getInflight('acct-b')).toBe(0)
    expect(claudeRelayService.bodyStore.size).toBe(0)
  })

  test('streaming does NOT fail over if headersSent is already true', async () => {
    let calls = 0
    upstreamHandler = (_req, res) => {
      calls += 1
      res.writeHead(429, { 'Content-Type': 'application/json' })
      res.end(JSON.stringify({ error: { message: 'Rate limited' } }))
    }

    const responseStream = createMockResponseStream({ headersSent: true })
    await expect(
      claudeRelayService.relayStreamRequestWithUsageCapture(
        { model: 'claude-opus-5-6', stream: true, messages: [{ role: 'user', content: 'hi' }] },
        { id: 'key-1', name: 'pool-shared' },
        responseStream,
        {},
        () => {},
        null,
        { initialAccount: { accountId: 'acct-a', accountType: 'claude-official' } }
      )
    ).rejects.toThrow(/Claude API error: 429/)

    expect(calls).toBe(1)
    expect(unifiedClaudeScheduler.selectAccountForApiKey).not.toHaveBeenCalled()
  })

  test('non-streaming E2E: account A 429 fails over to account B 200 JSON with winning accountId', async () => {
    upstreamHandler = (req, res) => {
      if (req.headers.authorization === 'Bearer token-acct-a') {
        res.writeHead(429, { 'Content-Type': 'application/json', 'Retry-After': '10' })
        res.end(JSON.stringify({ error: { message: 'Burst limit' } }))
        return
      }
      res.writeHead(200, { 'Content-Type': 'application/json' })
      res.end(
        JSON.stringify({
          id: 'msg_nonstream',
          model: 'claude-opus-5-6',
          content: [{ type: 'text', text: 'ok from b' }],
          usage: { input_tokens: 20, output_tokens: 8 }
        })
      )
    }

    unifiedClaudeScheduler.selectAccountForApiKey.mockResolvedValue({
      accountId: 'acct-b',
      accountType: 'claude-official'
    })

    const onAccountSelected = jest.fn(async () => {})
    const clientReq = new EventEmitter()
    const clientRes = createMockResponseStream()

    const resp = await claudeRelayService.relayRequest(
      { model: 'claude-opus-5-6', messages: [{ role: 'user', content: 'hello' }] },
      { id: 'key-1', name: 'pool-shared' },
      clientReq,
      clientRes,
      {},
      {
        initialAccount: { accountId: 'acct-a', accountType: 'claude-official' },
        onAccountSelected
      }
    )

    expect(resp.statusCode).toBe(200)
    expect(resp.accountId).toBe('acct-b')
    expect(JSON.parse(resp.body).content[0].text).toBe('ok from b')
    expect(onAccountSelected).toHaveBeenCalledWith('acct-b', 'claude-official')
    expect(loadTracker.getInflight('acct-a')).toBe(0)
    expect(loadTracker.getInflight('acct-b')).toBe(0)
  })

  test('dedicated API key never fails over to another account', async () => {
    let calls = 0
    upstreamHandler = (_req, res) => {
      calls += 1
      res.writeHead(429, { 'Content-Type': 'application/json' })
      res.end(JSON.stringify({ error: { message: 'Dedicated limit' } }))
    }

    const clientReq = new EventEmitter()
    const clientRes = createMockResponseStream()
    const resp = await claudeRelayService.relayRequest(
      { model: 'claude-opus-5-6', messages: [{ role: 'user', content: 'hello' }] },
      { id: 'key-ded', name: 'dedicated', claudeAccountId: 'acct-ded' },
      clientReq,
      clientRes,
      {},
      { initialAccount: { accountId: 'acct-ded', accountType: 'claude-official' } }
    )

    expect(calls).toBe(1)
    expect(resp.statusCode).toBe(429)
    expect(unifiedClaudeScheduler.selectAccountForApiKey).not.toHaveBeenCalled()
  })

  test('streaming E2E: synchronous onAccountSelected on HTTP 200 never triggers retry', async () => {
    let calls = 0
    upstreamHandler = (_req, res) => {
      calls += 1
      res.writeHead(200, { 'Content-Type': 'text/event-stream' })
      res.write(
        'event: message_start\ndata: {"type":"message_start","message":{"model":"claude-opus-5-6","usage":{"input_tokens":5}}}\n\n'
      )
      res.write(
        'event: message_delta\ndata: {"type":"message_delta","usage":{"output_tokens":3}}\n\n'
      )
      res.end()
    }

    const syncCallback = jest.fn(() => undefined)
    const responseStream = createMockResponseStream()
    await claudeRelayService.relayStreamRequestWithUsageCapture(
      { model: 'claude-opus-5-6', stream: true, messages: [{ role: 'user', content: 'hi' }] },
      { id: 'key-1', name: 'pool-shared' },
      responseStream,
      {},
      () => {},
      null,
      {
        initialAccount: { accountId: 'acct-a', accountType: 'claude-official' },
        onAccountSelected: syncCallback
      }
    )

    expect(calls).toBe(1)
    expect(syncCallback).toHaveBeenCalledWith('acct-a', 'claude-official')
  })

  test('streaming E2E: spilled failover does NOT overwrite original sticky mapping and 529 uses bounded 30s cooldown when overloadHandling disabled', async () => {
    mockConfig.claude.overloadHandling = { enabled: 0 }
    upstreamHandler = (req, res) => {
      if (req.headers.authorization === 'Bearer token-acct-b') {
        res.writeHead(529, { 'Content-Type': 'application/json' })
        res.end(JSON.stringify({ error: { message: 'Overloaded' } }))
        return
      }
      res.writeHead(200, { 'Content-Type': 'text/event-stream' })
      res.write(
        'event: message_start\ndata: {"type":"message_start","message":{"model":"claude-opus-5-6","usage":{"input_tokens":5}}}\n\n'
      )
      res.write(
        'event: message_delta\ndata: {"type":"message_delta","usage":{"output_tokens":3}}\n\n'
      )
      res.end()
    }

    unifiedClaudeScheduler.selectAccountForApiKey.mockResolvedValue({
      accountId: 'acct-c',
      accountType: 'claude-official'
    })

    const responseStream = createMockResponseStream()
    await claudeRelayService.relayStreamRequestWithUsageCapture(
      {
        model: 'claude-opus-5-6',
        stream: true,
        metadata: { user_id: 'user_abc_account__session_spill-test' },
        messages: [{ role: 'user', content: 'hi' }]
      },
      { id: 'key-1', name: 'pool-shared' },
      responseStream,
      {},
      () => {},
      null,
      {
        initialAccount: { accountId: 'acct-b', accountType: 'claude-official', spilled: true }
      }
    )

    expect(unifiedClaudeScheduler.setSessionMapping).not.toHaveBeenCalled()
    expect(mockRedisTtls.get('temp_unavailable:claude-official:acct-b')).toBe(30)
    mockConfig.claude.overloadHandling = { enabled: 10 }
  })

  test('non-streaming E2E: pre-response ECONNRESET on account A fails over cleanly to account B', async () => {
    upstreamHandler = (req, res) => {
      if (req.headers.authorization === 'Bearer token-acct-a') {
        req.socket.destroy()
        return
      }
      res.writeHead(200, { 'Content-Type': 'application/json' })
      res.end(
        JSON.stringify({
          id: 'msg_reset_ok',
          model: 'claude-opus-5-6',
          content: [{ type: 'text', text: 'recovered after reset' }],
          usage: { input_tokens: 10, output_tokens: 4 }
        })
      )
    }

    unifiedClaudeScheduler.selectAccountForApiKey.mockResolvedValue({
      accountId: 'acct-b',
      accountType: 'claude-official'
    })

    const clientReq = new EventEmitter()
    const clientRes = createMockResponseStream()
    const resp = await claudeRelayService.relayRequest(
      { model: 'claude-opus-5-6', messages: [{ role: 'user', content: 'hello' }] },
      { id: 'key-1', name: 'pool-shared' },
      clientReq,
      clientRes,
      {},
      { initialAccount: { accountId: 'acct-a', accountType: 'claude-official' } }
    )

    expect(resp.statusCode).toBe(200)
    expect(resp.accountId).toBe('acct-b')
    expect(JSON.parse(resp.body).content[0].text).toBe('recovered after reset')
    expect(loadTracker.getInflight('acct-a')).toBe(0)
    expect(loadTracker.getInflight('acct-b')).toBe(0)
  })

  test('non-streaming E2E: 429 with unified-status=allowed and overage-status=rejected skips cooldown and sticky clear', async () => {
    upstreamHandler = (_req, res) => {
      res.writeHead(429, {
        'Content-Type': 'application/json',
        'anthropic-ratelimit-unified-status': 'allowed',
        'anthropic-ratelimit-unified-7d-status': 'allowed',
        'anthropic-ratelimit-unified-overage-status': 'rejected',
        'anthropic-ratelimit-unified-overage-disabled-reason': 'org_level_disabled'
      })
      res.end(
        JSON.stringify({ type: 'error', error: { type: 'rate_limit_error', message: 'Error' } })
      )
    }

    unifiedClaudeScheduler.selectAccountForApiKey
      .mockResolvedValueOnce({ accountId: 'acct-b', accountType: 'claude-official' })
      .mockResolvedValueOnce({ accountId: 'acct-c', accountType: 'claude-official' })

    const clientReq = new EventEmitter()
    const clientRes = createMockResponseStream()
    const resp = await claudeRelayService.relayRequest(
      {
        model: 'claude-opus-5-6',
        metadata: { user_id: 'user_abc_account__session_overage-nonstream' },
        messages: [{ role: 'user', content: 'side call' }]
      },
      { id: 'key-1', name: 'pool-shared' },
      clientReq,
      clientRes,
      {},
      { initialAccount: { accountId: 'acct-a', accountType: 'claude-official' } }
    )

    expect(resp.statusCode).toBe(429)
    expect(mockRedisTtls.has('temp_unavailable:claude-official:acct-a')).toBe(false)
    expect(mockRedisTtls.has('temp_unavailable:claude-official:acct-b')).toBe(false)
    expect(mockRedisTtls.has('temp_unavailable:claude-official:acct-c')).toBe(false)
    expect(unifiedClaudeScheduler.clearSessionMapping).not.toHaveBeenCalled()
    expect(unifiedClaudeScheduler.markAccountRateLimited).not.toHaveBeenCalled()
  })

  test('streaming E2E: 429 with unified-status=allowed and overage-status=rejected skips cooldown and sticky clear', async () => {
    upstreamHandler = (_req, res) => {
      res.writeHead(429, {
        'Content-Type': 'application/json',
        'anthropic-ratelimit-unified-status': 'allowed',
        'anthropic-ratelimit-unified-overage-status': 'rejected',
        'anthropic-ratelimit-unified-overage-disabled-reason': 'org_level_disabled'
      })
      res.end(
        JSON.stringify({ type: 'error', error: { type: 'rate_limit_error', message: 'Error' } })
      )
    }

    unifiedClaudeScheduler.selectAccountForApiKey
      .mockResolvedValueOnce({ accountId: 'acct-b', accountType: 'claude-official' })
      .mockResolvedValueOnce({ accountId: 'acct-c', accountType: 'claude-official' })

    const responseStream = createMockResponseStream()
    await expect(
      claudeRelayService.relayStreamRequestWithUsageCapture(
        {
          model: 'claude-opus-5-6',
          stream: true,
          metadata: { user_id: 'user_abc_account__session_overage-stream' },
          messages: [{ role: 'user', content: 'side call' }]
        },
        { id: 'key-1', name: 'pool-shared' },
        responseStream,
        {},
        () => {},
        null,
        { initialAccount: { accountId: 'acct-a', accountType: 'claude-official' } }
      )
    ).rejects.toThrow('Claude API error: 429')

    expect(mockRedisTtls.has('temp_unavailable:claude-official:acct-a')).toBe(false)
    expect(mockRedisTtls.has('temp_unavailable:claude-official:acct-b')).toBe(false)
    expect(mockRedisTtls.has('temp_unavailable:claude-official:acct-c')).toBe(false)
    expect(unifiedClaudeScheduler.clearSessionMapping).not.toHaveBeenCalled()
    expect(unifiedClaudeScheduler.markAccountRateLimited).not.toHaveBeenCalled()
  })

  test('non-streaming E2E: account A 401 pauses account A, clears sticky mapping, and fails over to account B 200', async () => {
    upstreamHandler = (req, res) => {
      if (req.headers.authorization === 'Bearer token-acct-a') {
        res.writeHead(401, { 'Content-Type': 'application/json' })
        res.end(
          JSON.stringify({
            type: 'error',
            error: { type: 'authentication_error', message: 'OAuth token has expired.' }
          })
        )
        return
      }
      res.writeHead(200, { 'Content-Type': 'application/json' })
      res.end(
        JSON.stringify({
          id: 'msg_401_recovered',
          model: 'claude-opus-5-6',
          content: [{ type: 'text', text: 'recovered from 401' }],
          usage: { input_tokens: 15, output_tokens: 6 }
        })
      )
    }

    unifiedClaudeScheduler.selectAccountForApiKey.mockResolvedValue({
      accountId: 'acct-b',
      accountType: 'claude-official'
    })

    const onAccountSelected = jest.fn(async () => {})
    const clientReq = new EventEmitter()
    const clientRes = createMockResponseStream()
    const resp = await claudeRelayService.relayRequest(
      {
        model: 'claude-opus-5-6',
        metadata: { user_id: 'user_abc_account__session_401-nonstream' },
        messages: [{ role: 'user', content: 'hello' }]
      },
      { id: 'key-1', name: 'pool-shared' },
      clientReq,
      clientRes,
      {},
      {
        initialAccount: { accountId: 'acct-a', accountType: 'claude-official' },
        onAccountSelected
      }
    )

    expect(resp.statusCode).toBe(200)
    expect(resp.accountId).toBe('acct-b')
    expect(JSON.parse(resp.body).content[0].text).toBe('recovered from 401')
    expect(mockRedisTtls.get('temp_unavailable:claude-official:acct-a')).toBeGreaterThan(0)
    expect(unifiedClaudeScheduler.clearSessionMapping).toHaveBeenCalledWith(
      expect.any(String),
      'acct-a'
    )
    expect(unifiedClaudeScheduler.setSessionMapping).toHaveBeenCalledWith(
      expect.any(String),
      'acct-b',
      'claude-official',
      'acct-a'
    )
    expect(onAccountSelected).toHaveBeenCalledWith('acct-b', 'claude-official')
    expect(loadTracker.getInflight('acct-a')).toBe(0)
    expect(loadTracker.getInflight('acct-b')).toBe(0)
  })

  test('streaming E2E: account A 401 pauses account A, clears sticky mapping, and fails over to account B 200 SSE', async () => {
    const upstreamCalls = []
    upstreamHandler = (req, res) => {
      const auth = req.headers.authorization || ''
      upstreamCalls.push(auth)
      if (auth === 'Bearer token-acct-a') {
        res.writeHead(401, { 'Content-Type': 'application/json' })
        res.end(
          JSON.stringify({
            type: 'error',
            error: { type: 'authentication_error', message: 'OAuth token has expired.' }
          })
        )
        return
      }
      res.writeHead(200, { 'Content-Type': 'text/event-stream' })
      res.write(
        'event: message_start\n' +
          'data: {"type":"message_start","message":{"id":"msg_401_s","model":"claude-opus-5-6","usage":{"input_tokens":30}}}\n\n'
      )
      res.write(
        'event: content_block_delta\n' +
          'data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"stream ok after 401"}}\n\n'
      )
      res.write(
        'event: message_delta\n' +
          'data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":12}}\n\n'
      )
      res.write('event: message_stop\ndata: {"type":"message_stop"}\n\n')
      res.end()
    }

    unifiedClaudeScheduler.selectAccountForApiKey.mockResolvedValue({
      accountId: 'acct-b',
      accountType: 'claude-official'
    })

    const responseStream = createMockResponseStream()
    const usageCaptured = []
    const onAccountSelected = jest.fn(async () => {})
    await claudeRelayService.relayStreamRequestWithUsageCapture(
      {
        model: 'claude-opus-5-6',
        stream: true,
        metadata: { user_id: 'user_abc_account__session_401-stream' },
        messages: [{ role: 'user', content: 'ping' }]
      },
      { id: 'key-1', name: 'pool-shared' },
      responseStream,
      {},
      (usage) => usageCaptured.push(usage),
      null,
      {
        initialAccount: { accountId: 'acct-a', accountType: 'claude-official' },
        onAccountSelected
      }
    )

    expect(upstreamCalls).toEqual(['Bearer token-acct-a', 'Bearer token-acct-b'])
    expect(responseStream.getOutput()).toContain('stream ok after 401')
    expect(responseStream.getOutput()).not.toContain('Claude API error')
    expect(mockRedisTtls.get('temp_unavailable:claude-official:acct-a')).toBeGreaterThan(0)
    expect(unifiedClaudeScheduler.clearSessionMapping).toHaveBeenCalledWith(
      expect.any(String),
      'acct-a'
    )
    expect(unifiedClaudeScheduler.setSessionMapping).toHaveBeenCalledWith(
      expect.any(String),
      'acct-b',
      'claude-official',
      'acct-a'
    )
    expect(usageCaptured).toHaveLength(1)
    expect(usageCaptured[0]).toMatchObject({
      accountId: 'acct-b',
      input_tokens: 30,
      output_tokens: 12
    })
    expect(onAccountSelected).toHaveBeenCalledWith('acct-b', 'claude-official')
    expect(loadTracker.getInflight('acct-a')).toBe(0)
    expect(loadTracker.getInflight('acct-b')).toBe(0)
    expect(claudeRelayService.bodyStore.size).toBe(0)
  })

  test('dedicated API key never fails over on 401', async () => {
    let calls = 0
    upstreamHandler = (_req, res) => {
      calls += 1
      res.writeHead(401, { 'Content-Type': 'application/json' })
      res.end(
        JSON.stringify({
          type: 'error',
          error: { type: 'authentication_error', message: 'Invalid token' }
        })
      )
    }

    const clientReq = new EventEmitter()
    const clientRes = createMockResponseStream()
    const resp = await claudeRelayService.relayRequest(
      { model: 'claude-opus-5-6', messages: [{ role: 'user', content: 'hello' }] },
      { id: 'key-ded', name: 'dedicated', claudeAccountId: 'acct-ded' },
      clientReq,
      clientRes,
      {},
      { initialAccount: { accountId: 'acct-ded', accountType: 'claude-official' } }
    )

    expect(calls).toBe(1)
    expect(resp.statusCode).toBe(401)
    expect(unifiedClaudeScheduler.selectAccountForApiKey).not.toHaveBeenCalled()
  })
})
