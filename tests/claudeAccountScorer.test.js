const {
  ClaudeAccountLoadTracker,
  computeBaseScore,
  computeEffectiveScore,
  rankClaudeAccounts,
  selectWeightedAccount,
  getStickyMaxInflight,
  DEFAULT_STICKY_MAX_INFLIGHT,
  FALLBACK_ACTIVE_SCORE,
  FALLBACK_INACTIVE_SCORE
} = require('../src/services/scheduler/claudeAccountScorer')

const NOW = Date.parse('2027-01-01T19:00:00.000Z')
const hoursFromNow = (h) => new Date(NOW + h * 3600 * 1000).toISOString()

describe('claudeAccountScorer', () => {
  test('prefers expiring weekly quota over freshly reset quota (use-it-or-lose-it)', () => {
    const expiring = {
      id: 'acct-expiring',
      status: 'active',
      claudeSevenDayUtilization: '56',
      claudeSevenDayResetsAt: hoursFromNow(48)
    }
    const fresh = {
      id: 'acct-fresh',
      status: 'active',
      claudeSevenDayUtilization: '13',
      claudeSevenDayResetsAt: hoursFromNow(167)
    }

    const expiringScore = computeBaseScore(expiring, { nowMs: NOW })
    const freshScore = computeBaseScore(fresh, { nowMs: NOW })

    expect(expiringScore).toBeCloseTo(44 / 48, 5)
    expect(freshScore).toBeCloseTo(87 / 167, 5)
    expect(expiringScore).toBeGreaterThan(freshScore)
  })

  test('applies 12-hour reset floor so imminent resets stay bounded at 14x max advantage', () => {
    const resettingIn1h = {
      id: 'soon',
      status: 'active',
      claudeSevenDayUtilization: '0',
      claudeSevenDayResetsAt: hoursFromNow(1)
    }
    const fullWeek = {
      id: 'week',
      status: 'active',
      claudeSevenDayUtilization: '0',
      claudeSevenDayResetsAt: hoursFromNow(168)
    }

    const ratio =
      computeBaseScore(resettingIn1h, { nowMs: NOW }) / computeBaseScore(fullWeek, { nowMs: NOW })
    expect(ratio).toBeCloseTo(14, 5)
  })

  test('ignores legacy 5-hour utilization fields completely (7-day window only)', () => {
    const withStale5h = {
      id: 'stale-5h',
      status: 'active',
      claudeSevenDayUtilization: '40',
      claudeSevenDayResetsAt: hoursFromNow(60),
      claudeFiveHourUtilization: '99',
      claudeFiveHourResetsAt: '2026-11-01T10:00:00.000Z'
    }
    const withFuture5h = {
      id: 'future-5h',
      status: 'active',
      claudeSevenDayUtilization: '40',
      claudeSevenDayResetsAt: hoursFromNow(60),
      claudeFiveHourUtilization: '99',
      claudeFiveHourResetsAt: hoursFromNow(3)
    }

    expect(computeBaseScore(withStale5h, { nowMs: NOW })).toBeCloseTo(60 / 60, 5)
    expect(computeBaseScore(withFuture5h, { nowMs: NOW })).toBeCloseTo(60 / 60, 5)
  })

  test('treats expired 7-day reset timestamp as freshly reset 100% / 168h', () => {
    const expired7d = {
      id: 'expired-7d',
      status: 'active',
      claudeSevenDayUtilization: '98',
      claudeSevenDayResetsAt: hoursFromNow(-2)
    }
    expect(computeBaseScore(expired7d, { nowMs: NOW })).toBeCloseTo(100 / 168, 5)
  })

  test('discounts non-active (created) and missing-meter seats below healthy active seats', () => {
    const createdSeat = {
      id: 'acct-created',
      status: 'created',
      claudeSevenDayUtilization: '10',
      claudeSevenDayResetsAt: hoursFromNow(20)
    }
    const unknownActiveSeat = {
      id: 'unknown-active',
      status: 'active'
    }
    const healthySeat = {
      id: 'healthy',
      status: 'active',
      claudeSevenDayUtilization: '60',
      claudeSevenDayResetsAt: hoursFromNow(100)
    }

    expect(computeBaseScore(createdSeat, { nowMs: NOW })).toBe(FALLBACK_INACTIVE_SCORE)
    expect(computeBaseScore(unknownActiveSeat, { nowMs: NOW })).toBe(FALLBACK_ACTIVE_SCORE)
    expect(computeBaseScore(healthySeat, { nowMs: NOW })).toBeGreaterThan(FALLBACK_ACTIVE_SCORE)
    expect(FALLBACK_ACTIVE_SCORE).toBeGreaterThan(FALLBACK_INACTIVE_SCORE)
  })

  test('tightens drain rate using active model-scoped weekly limits (e.g., Fable)', () => {
    const account = {
      id: 'fable-limited',
      status: 'active',
      claudeSevenDayUtilization: '20',
      claudeSevenDayResetsAt: hoursFromNow(80),
      claudeWeeklyScopedModels: JSON.stringify([
        {
          modelName: 'Fable',
          utilization: 90,
          resetsAt: hoursFromNow(80),
          isActive: true
        }
      ])
    }

    const opusScore = computeBaseScore(account, { requestedModelFamily: 'opus', nowMs: NOW })
    const fableScore = computeBaseScore(account, { requestedModelFamily: 'fable', nowMs: NOW })

    expect(opusScore).toBeCloseTo(80 / 80, 5)
    expect(fableScore).toBeCloseTo(10 / 80, 5)
    expect(fableScore).toBeLessThan(opusScore)
  })

  test('quadratic load damping makes a busy urgent seat yield to an idle seat', () => {
    const tracker = new ClaudeAccountLoadTracker()
    const urgent = {
      id: 'urgent',
      status: 'active',
      claudeSevenDayUtilization: '0',
      claudeSevenDayResetsAt: hoursFromNow(12)
    }
    const idle = {
      id: 'idle',
      status: 'active',
      claudeSevenDayUtilization: '0',
      claudeSevenDayResetsAt: hoursFromNow(168)
    }

    // 3 inflight requests on urgent -> 1/(1+3)^2 = 1/16, overriding max 14x urgency ratio
    const r1 = tracker.acquireInflight('urgent', NOW)
    const r2 = tracker.acquireInflight('urgent', NOW)
    const r3 = tracker.acquireInflight('urgent', NOW)

    const urgentEff = computeEffectiveScore(urgent, { nowMs: NOW, tracker })
    const idleEff = computeEffectiveScore(idle, { nowMs: NOW, tracker })
    expect(idleEff).toBeGreaterThan(urgentEff)

    // Idempotent release
    r1()
    r1()
    r2()
    r3()
    expect(tracker.getInflight('urgent')).toBe(0)
  })

  test('synchronous reservations prevent burst herding and are consumed on acquireInflight', () => {
    const tracker = new ClaudeAccountLoadTracker()
    tracker.reserveSelection('acct-1', NOW, 2000)
    expect(tracker.getEffectiveLoad('acct-1', NOW)).toBe(1)

    // Consuming reservation via acquireInflight keeps total load at 1 (no double count)
    const release = tracker.acquireInflight('acct-1', NOW + 100)
    expect(tracker.getInflight('acct-1')).toBe(1)
    expect(tracker.getEffectiveLoad('acct-1', NOW + 100)).toBe(1)

    release()
    expect(tracker.getEffectiveLoad('acct-1', NOW + 100)).toBe(0)

    // Unconsumed reservations expire automatically after TTL
    tracker.reserveSelection('acct-2', NOW, 2000)
    expect(tracker.getEffectiveLoad('acct-2', NOW + 1000)).toBe(1)
    expect(tracker.getEffectiveLoad('acct-2', NOW + 2500)).toBe(0)
  })

  test('full-pool weighted selection gives every healthy active seat non-zero share', () => {
    const accounts = [
      {
        id: 'acct-1',
        status: 'active',
        claudeSevenDayUtilization: '56',
        claudeSevenDayResetsAt: hoursFromNow(48)
      },
      {
        id: 'acct-2',
        status: 'active',
        claudeSevenDayUtilization: '57',
        claudeSevenDayResetsAt: hoursFromNow(48)
      },
      {
        id: 'acct-3',
        status: 'active',
        claudeSevenDayUtilization: '57',
        claudeSevenDayResetsAt: hoursFromNow(61)
      },
      {
        id: 'acct-4',
        status: 'active',
        claudeSevenDayUtilization: '13',
        claudeSevenDayResetsAt: hoursFromNow(167)
      },
      {
        id: 'acct-5',
        status: 'active',
        claudeSevenDayUtilization: '49',
        claudeSevenDayResetsAt: hoursFromNow(137)
      }
    ]

    const ranked = rankClaudeAccounts(accounts, { nowMs: NOW })
    expect(ranked[0].account.id).toBe('acct-1')

    const counts = new Map()
    const draws = 1000
    for (let i = 0; i < draws; i++) {
      const picked = selectWeightedAccount(accounts, {
        nowMs: NOW,
        randomFn: () => (i + 0.5) / draws,
        reserve: false
      })
      counts.set(picked.id, (counts.get(picked.id) || 0) + 1)
    }

    // Zero starvation: every seat gets traffic, and expiring seat gets the largest share.
    for (const acc of accounts) {
      expect(counts.get(acc.id)).toBeGreaterThan(50)
    }
    expect(counts.get('acct-1')).toBeGreaterThan(counts.get('acct-5'))
    expect(counts.get('acct-1')).toBeGreaterThan(counts.get('acct-4'))
  })

  test('never selects non-active (created) OAuth seats when any active seat exists, and falls back only if zero active exist', () => {
    const mixed = [
      {
        id: 'acct-active-1',
        status: 'active',
        claudeSevenDayUtilization: '50',
        claudeSevenDayResetsAt: hoursFromNow(100)
      },
      {
        id: 'acct-created-1',
        status: 'created',
        claudeSevenDayUtilization: '0',
        claudeSevenDayResetsAt: hoursFromNow(12)
      },
      {
        id: 'acct-created-2',
        status: 'created'
      }
    ]

    const draws = 1000
    for (let i = 0; i < draws; i++) {
      const picked = selectWeightedAccount(mixed, {
        nowMs: NOW,
        randomFn: () => (i + 0.5) / draws,
        reserve: false
      })
      expect(picked.id).toBe('acct-active-1')
    }

    const onlyCreated = mixed.slice(1)
    const fallbackPicked = selectWeightedAccount(onlyCreated, {
      nowMs: NOW,
      randomFn: () => 0.1,
      reserve: false
    })
    expect(['acct-created-1', 'acct-created-2']).toContain(fallbackPicked.id)
  })

  test('an OAuth seat with an empty status is treated as non-active, not as active', () => {
    const active = {
      id: 'acct-active',
      status: 'active',
      claudeSevenDayUtilization: '90',
      claudeSevenDayResetsAt: hoursFromNow(160)
    }
    const emptyStatus = {
      id: 'acct-empty-status',
      status: '',
      claudeSevenDayUtilization: '0',
      claudeSevenDayResetsAt: hoursFromNow(12)
    }

    expect(computeBaseScore(emptyStatus, { nowMs: NOW })).toBe(FALLBACK_INACTIVE_SCORE)
    expect(computeBaseScore({ id: 'acct-no-status' }, { nowMs: NOW })).toBe(FALLBACK_INACTIVE_SCORE)

    const draws = 200
    for (let i = 0; i < draws; i++) {
      const picked = selectWeightedAccount([active, emptyStatus], {
        nowMs: NOW,
        randomFn: () => (i + 0.5) / draws,
        reserve: false
      })
      expect(picked.id).toBe('acct-active')
    }
  })

  test('a non-eligible OAuth seat with top priority does not hide a higher-priority console account', () => {
    const accounts = [
      { id: 'oauth-created-top', accountType: 'claude-official', status: 'created', priority: 1 },
      { id: 'console-mid', accountType: 'claude-console', priority: 10, lastUsedAt: '0' },
      {
        id: 'oauth-active-low',
        accountType: 'claude-official',
        status: 'active',
        priority: 50,
        claudeSevenDayUtilization: '10',
        claudeSevenDayResetsAt: hoursFromNow(48)
      }
    ]

    const picked = selectWeightedAccount(accounts, {
      nowMs: NOW,
      randomFn: () => 0.5,
      reserve: false
    })
    expect(picked.id).toBe('console-mid')
  })

  test('priorityAgainstAllOfficial keeps the old comparison: any OAuth seat at or above blocks the override', () => {
    const accounts = [
      { id: 'oauth-created-top', accountType: 'claude-official', status: 'created', priority: 1 },
      { id: 'bedrock-mid', accountType: 'bedrock', priority: 10, lastUsedAt: '0' },
      {
        id: 'oauth-active-low',
        accountType: 'claude-official',
        status: 'active',
        priority: 50,
        claudeSevenDayUtilization: '10',
        claudeSevenDayResetsAt: hoursFromNow(48)
      }
    ]
    const opts = { nowMs: NOW, randomFn: () => 0.5, reserve: false }

    expect(selectWeightedAccount(accounts, opts).id).toBe('bedrock-mid')
    expect(selectWeightedAccount(accounts, { ...opts, priorityAgainstAllOfficial: true }).id).toBe(
      'oauth-active-low'
    )
    // A non-OAuth account above every OAuth seat still wins, as before.
    const bedrockTop = [accounts[1], { ...accounts[0], priority: 20 }, accounts[2]]
    expect(
      selectWeightedAccount(bedrockTop, { ...opts, priorityAgainstAllOfficial: true }).id
    ).toBe('bedrock-mid')
  })

  test('releaseSelection drops only the reservation made at the given time', () => {
    const tracker = new ClaudeAccountLoadTracker()
    tracker.reserveSelection('acct-1', NOW, 2000)
    tracker.reserveSelection('acct-1', NOW + 10, 2000)
    expect(tracker.getEffectiveLoad('acct-1', NOW + 20)).toBe(2)
    tracker.releaseSelection('acct-1', NOW, 2000, NOW + 20)
    expect(tracker.getEffectiveLoad('acct-1', NOW + 20)).toBe(1)
    // Already released (or never made): no-op, never below zero.
    tracker.releaseSelection('acct-1', NOW, 2000, NOW + 20)
    expect(tracker.getEffectiveLoad('acct-1', NOW + 20)).toBe(1)
    tracker.releaseSelection('acct-unknown', NOW, 2000, NOW)
    expect(tracker.getEffectiveLoad('acct-unknown', NOW)).toBe(0)
  })

  test('releaseSelection does not remove a newer reservation once its own has expired', () => {
    const tracker = new ClaudeAccountLoadTracker()
    tracker.reserveSelection('acct-b', NOW, 2000)
    tracker.reserveSelection('acct-b', NOW + 1500, 2000)
    tracker.releaseSelection('acct-b', NOW, 2000, NOW + 2100)
    expect(tracker.getEffectiveLoad('acct-b', NOW + 2100)).toBe(1)
  })

  test('a console account does not beat eligible OAuth seats of equal or higher priority', () => {
    const accounts = [
      { id: 'console-low', accountType: 'claude-console', priority: 50, lastUsedAt: '0' },
      {
        id: 'oauth-active',
        accountType: 'claude-official',
        status: 'active',
        priority: 50,
        claudeSevenDayUtilization: '10',
        claudeSevenDayResetsAt: hoursFromNow(48)
      }
    ]

    const picked = selectWeightedAccount(accounts, {
      nowMs: NOW,
      randomFn: () => 0.5,
      reserve: false
    })
    expect(picked.id).toBe('oauth-active')
  })

  test('missing weekly reset falls back to 0.15 and saturated model-scoped weekly limit zeroes score before fallback', () => {
    const missingReset = {
      id: 'missing-reset',
      status: 'active',
      claudeSevenDayUtilization: '0'
    }
    const missingWeeklyButSaturatedFable = {
      id: 'sat-fable-no-7d',
      status: 'active',
      claudeWeeklyScopedModels: JSON.stringify([
        {
          modelName: 'Fable',
          utilization: 100,
          resetsAt: hoursFromNow(24),
          isActive: true
        }
      ])
    }

    expect(computeBaseScore(missingReset, { nowMs: NOW })).toBe(FALLBACK_ACTIVE_SCORE)
    expect(
      computeBaseScore(missingWeeklyButSaturatedFable, {
        requestedModelFamily: 'fable',
        nowMs: NOW
      })
    ).toBe(0)
  })

  test('non-OAuth accounts preserve priority order and do not reserve OAuth inflight slots', () => {
    const tracker = new ClaudeAccountLoadTracker()
    const consoles = [
      { id: 'c-low', accountType: 'claude-console', priority: 100, lastUsedAt: '0' },
      { id: 'c-high', accountType: 'claude-console', priority: 1, lastUsedAt: '0' }
    ]

    for (let i = 0; i < 10; i++) {
      const picked = selectWeightedAccount(consoles, {
        nowMs: NOW,
        tracker,
        randomFn: () => i / 10,
        reserve: true
      })
      expect(picked.id).toBe('c-high')
    }
    expect(tracker.getEffectiveLoad('c-high', NOW)).toBe(0)
  })

  test('defaults sticky max inflight to 10 to preserve prompt cache under normal concurrency', () => {
    const prev = process.env.CLAUDE_STICKY_MAX_INFLIGHT
    delete process.env.CLAUDE_STICKY_MAX_INFLIGHT
    try {
      expect(DEFAULT_STICKY_MAX_INFLIGHT).toBe(10)
      expect(getStickyMaxInflight()).toBe(10)
    } finally {
      if (prev !== undefined) {
        process.env.CLAUDE_STICKY_MAX_INFLIGHT = prev
      }
    }
  })
})
