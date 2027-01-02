const { sortAccountsByPriority } = require('../../utils/commonHelper')

const MIN_RESET_HOURS = 12
const MAX_RESET_HOURS = 168
const FALLBACK_ACTIVE_SCORE = 0.15
const FALLBACK_INACTIVE_SCORE = 0.05
const RESERVATION_TTL_MS = 2000
const DEFAULT_STICKY_MAX_INFLIGHT = 10

const isOfficialOAuthAccount = (account) => {
  if (!account) {
    return false
  }
  const accountType = account.accountType || account.platform || 'claude-official'
  return accountType === 'claude-official' || accountType === 'shared' || accountType === 'claude'
}

const clamp = (value, min, max) => Math.min(max, Math.max(min, value))

const parseTimestampMs = (value) => {
  if (!value) {
    return null
  }
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) {
      return null
    }
    return value > 1e12 ? value : value * 1000
  }
  const ms = Date.parse(String(value))
  return Number.isFinite(ms) ? ms : null
}

const parseNumber = (value) => {
  if (value === undefined || value === null || value === '') {
    return null
  }
  const num = Number(value)
  return Number.isFinite(num) ? num : null
}

const parseScopedModels = (raw) => {
  if (!raw) {
    return []
  }
  if (Array.isArray(raw)) {
    return raw
  }
  if (typeof raw === 'string') {
    try {
      const parsed = JSON.parse(raw)
      return Array.isArray(parsed) ? parsed : []
    } catch {
      return []
    }
  }
  return []
}

const extractScopedFamilyEntry = (account, requestedModelFamily) => {
  if (!requestedModelFamily) {
    return null
  }
  const familyLower = String(requestedModelFamily).toLowerCase()
  const entries = parseScopedModels(account.claudeWeeklyScopedModels)
  for (const entry of entries) {
    if (!entry || entry.is_active === false || entry.isActive === false) {
      continue
    }
    const label = String(
      entry.modelName ||
        entry.family ||
        entry.model ||
        entry.displayName ||
        entry.display_name ||
        entry.scope?.model?.display_name ||
        ''
    ).toLowerCase()
    if (label && label.includes(familyLower)) {
      return entry
    }
  }
  return null
}

/**
 * Compute urgency-weighted base headroom score (% weekly quota per remaining hour,
 * bounded by any active model-scoped weekly limits such as Fable 7d_oi).
 *
 * Higher score = more urgent/plentiful headroom to drain first.
 */
function computeBaseScore(account, options = {}) {
  const { requestedModelFamily = null, nowMs = Date.now() } = options
  if (!account) {
    return 0
  }

  // Console / Bedrock accounts do not carry OAuth 7d utilization meters.
  if (!isOfficialOAuthAccount(account)) {
    return 0.5
  }

  // Never let unverified/created seats outrank healthy active accounts. Every OAuth write path sets
  // status, so an empty status is not a known-good seat either.
  if (account.status !== 'active') {
    return FALLBACK_INACTIVE_SCORE
  }

  // Check active model-scoped weekly limits (e.g., Fable 7d_oi) BEFORE weekly fallback.
  let scopedDrainRate = null
  const scopedEntry = extractScopedFamilyEntry(account, requestedModelFamily)
  if (scopedEntry) {
    const familyResetMs = parseTimestampMs(scopedEntry.resetsAt || scopedEntry.resets_at)
    const familyUtil = parseNumber(
      scopedEntry.utilization ?? scopedEntry.percent ?? scopedEntry.usedPercent
    )
    if (familyResetMs !== null && familyResetMs > nowMs && familyUtil !== null) {
      const familyRemaining = clamp(100 - familyUtil, 0, 100)
      if (familyRemaining <= 1) {
        return 0
      }
      const familyHours = clamp((familyResetMs - nowMs) / 3600000, MIN_RESET_HOURS, MAX_RESET_HOURS)
      scopedDrainRate = familyRemaining / familyHours
    }
  }

  const u7d = parseNumber(account.claudeSevenDayUtilization)
  const r7dMs = parseTimestampMs(account.claudeSevenDayResetsAt)

  let drainRate
  if (r7dMs !== null && r7dMs <= nowMs) {
    // Weekly window already reset; treat as fresh full week until next poll.
    drainRate = 100 / MAX_RESET_HOURS
  } else if (u7d !== null && r7dMs !== null && r7dMs > nowMs) {
    const remaining7d = clamp(100 - u7d, 0, 100)
    if (remaining7d <= 1) {
      return 0
    }
    const hoursUntil7dReset = clamp((r7dMs - nowMs) / 3600000, MIN_RESET_HOURS, MAX_RESET_HOURS)
    drainRate = remaining7d / hoursUntil7dReset
  } else {
    // Missing or unparseable 7-day utilization/reset falls back to conservative active score.
    drainRate = FALLBACK_ACTIVE_SCORE
  }

  if (scopedDrainRate !== null) {
    drainRate = Math.min(drainRate, scopedDrainRate)
  }

  return drainRate
}

class ClaudeAccountLoadTracker {
  constructor() {
    this.inflight = new Map()
    this.reservations = new Map()
  }

  _pruneReservations(accountId, nowMs = Date.now()) {
    const list = this.reservations.get(accountId)
    if (!list || list.length === 0) {
      return 0
    }
    let writeIdx = 0
    for (let i = 0; i < list.length; i++) {
      if (list[i] > nowMs) {
        list[writeIdx++] = list[i]
      }
    }
    if (writeIdx === 0) {
      this.reservations.delete(accountId)
      return 0
    }
    list.length = writeIdx
    return writeIdx
  }

  reserveSelection(accountId, nowMs = Date.now(), ttlMs = RESERVATION_TTL_MS) {
    if (!accountId) {
      return
    }
    this._pruneReservations(accountId, nowMs)
    let list = this.reservations.get(accountId)
    if (!list) {
      list = []
      this.reservations.set(accountId, list)
    }
    list.push(nowMs + ttlMs)
  }

  // Undo the reserveSelection made at reservedAtMs when its request went to another account instead.
  // No-op if that reservation already expired or was consumed, so other requests' reservations stay.
  releaseSelection(accountId, reservedAtMs, ttlMs = RESERVATION_TTL_MS, nowMs = Date.now()) {
    if (!accountId || this._pruneReservations(accountId, nowMs) === 0) {
      return
    }
    const list = this.reservations.get(accountId)
    const idx = list.lastIndexOf(reservedAtMs + ttlMs)
    if (idx === -1) {
      return
    }
    list.splice(idx, 1)
    if (list.length === 0) {
      this.reservations.delete(accountId)
    }
  }

  acquireInflight(accountId, nowMs = Date.now()) {
    if (!accountId) {
      return () => {}
    }
    // Consume one pending selection reservation if present so load is not double-counted.
    const pendingCount = this._pruneReservations(accountId, nowMs)
    if (pendingCount > 0) {
      const list = this.reservations.get(accountId)
      list.shift()
      if (list.length === 0) {
        this.reservations.delete(accountId)
      }
    }

    const current = this.inflight.get(accountId) || 0
    this.inflight.set(accountId, current + 1)

    let released = false
    return () => {
      if (released) {
        return
      }
      released = true
      const next = (this.inflight.get(accountId) || 0) - 1
      if (next <= 0) {
        this.inflight.delete(accountId)
      } else {
        this.inflight.set(accountId, next)
      }
    }
  }

  getInflight(accountId) {
    return this.inflight.get(accountId) || 0
  }

  getEffectiveLoad(accountId, nowMs = Date.now()) {
    return this.getInflight(accountId) + this._pruneReservations(accountId, nowMs)
  }

  reset() {
    this.inflight.clear()
    this.reservations.clear()
  }
}

const loadTracker = new ClaudeAccountLoadTracker()

function getStickyMaxInflight() {
  const envVal = parseInt(process.env.CLAUDE_STICKY_MAX_INFLIGHT || '', 10)
  if (Number.isFinite(envVal) && envVal > 0) {
    return envVal
  }
  return DEFAULT_STICKY_MAX_INFLIGHT
}

function computeEffectiveScore(account, options = {}) {
  const { requestedModelFamily = null, nowMs = Date.now(), tracker = loadTracker } = options
  const accountId = account?.accountId || account?.id
  const baseScore = computeBaseScore(account, { requestedModelFamily, nowMs })
  if (baseScore <= 0) {
    return 0
  }
  const load = tracker.getEffectiveLoad(accountId, nowMs)
  return baseScore / Math.pow(1 + load, 2)
}

function rankClaudeAccounts(accounts, options = {}) {
  if (!Array.isArray(accounts) || accounts.length === 0) {
    return []
  }
  const { requestedModelFamily = null, nowMs = Date.now(), tracker = loadTracker } = options

  // Start from priority/lastUsedAt tie-break order, then sort by effectiveScore desc.
  const baseline = sortAccountsByPriority([...accounts])
  const scored = baseline.map((account, index) => {
    const accountId = account.accountId || account.id
    const baseScore = computeBaseScore(account, { requestedModelFamily, nowMs })
    const load = tracker.getEffectiveLoad(accountId, nowMs)
    const effectiveScore = baseScore > 0 ? baseScore / Math.pow(1 + load, 2) : 0
    return { account, baseScore, load, effectiveScore, index }
  })

  scored.sort((a, b) => {
    if (b.effectiveScore !== a.effectiveScore) {
      return b.effectiveScore - a.effectiveScore
    }
    if (a.load !== b.load) {
      return a.load - b.load
    }
    return a.index - b.index
  })

  return scored
}

/**
 * Full-pool weighted selection proportional to effectiveScore = baseScore / (1 + load)^2.
 * Synchronously reserves the chosen account to eliminate async burst races.
 */
function selectWeightedAccount(accounts, options = {}) {
  if (!Array.isArray(accounts) || accounts.length === 0) {
    return null
  }
  const {
    requestedModelFamily = null,
    nowMs = Date.now(),
    tracker = loadTracker,
    randomFn = Math.random,
    reserve = true,
    // count_tokens: compare against every OAuth seat (the pre-fix rule), so a Bedrock/CCR account the
    // endpoint rejects never wins just because the seats above it are ineligible.
    priorityAgainstAllOfficial = false
  } = options

  // Preserve existing priority-first selection for non-OAuth pools (Console/Bedrock/CCR).
  const officialAccounts = accounts.filter((acc) => isOfficialOAuthAccount(acc))
  if (officialAccounts.length === 0) {
    return sortAccountsByPriority([...accounts])[0]
  }

  // Strictly exclude non-active seats (e.g. status='created') whenever any active OAuth seat exists,
  // while still falling back gracefully if no active seat is available.
  const activeOfficial = officialAccounts.filter((acc) => acc.status === 'active')
  const candidatePool = activeOfficial.length > 0 ? activeOfficial : officialAccounts

  // When mixed pools exist, honor higher-priority non-OAuth accounts if strictly prioritized above
  // every eligible OAuth seat (candidatePool), ignoring OAuth seats excluded above.
  const nonOfficialAccounts = accounts.filter((acc) => !isOfficialOAuthAccount(acc))
  if (nonOfficialAccounts.length > 0) {
    const bestNonOfficial = sortAccountsByPriority(nonOfficialAccounts)[0]
    const bestOfficialPriority = Math.min(
      ...(priorityAgainstAllOfficial ? officialAccounts : candidatePool).map(
        (acc) => parseInt(acc.priority, 10) || 50
      )
    )
    const bestNonOfficialPriority = parseInt(bestNonOfficial.priority, 10) || 50
    if (bestNonOfficialPriority < bestOfficialPriority) {
      return bestNonOfficial
    }
  }

  const ranked = rankClaudeAccounts(candidatePool, { requestedModelFamily, nowMs, tracker })
  const positive = ranked.filter((entry) => entry.effectiveScore > 0)

  let chosen
  if (positive.length === 0) {
    chosen = ranked[0].account
  } else if (positive.length === 1) {
    chosen = positive[0].account
  } else {
    const totalWeight = positive.reduce((sum, entry) => sum + entry.effectiveScore, 0)
    const draw = clamp(Number(randomFn()), 0, 0.999999999999) * totalWeight
    let cumulative = 0
    chosen = positive[positive.length - 1].account
    for (const entry of positive) {
      cumulative += entry.effectiveScore
      if (draw < cumulative) {
        chosen = entry.account
        break
      }
    }
  }

  if (reserve && chosen && isOfficialOAuthAccount(chosen)) {
    tracker.reserveSelection(chosen.accountId || chosen.id, nowMs)
  }
  return chosen
}

function formatRoutingStats(account, options = {}) {
  const { requestedModelFamily = null, nowMs = Date.now(), tracker = loadTracker } = options
  if (!account) {
    return ''
  }
  const accountId = account.accountId || account.id
  const baseScore = computeBaseScore(account, { requestedModelFamily, nowMs })
  const load = tracker.getEffectiveLoad(accountId, nowMs)
  const effectiveScore = baseScore > 0 ? baseScore / Math.pow(1 + load, 2) : 0
  const u7d = parseNumber(account.claudeSevenDayUtilization)
  const r7dMs = parseTimestampMs(account.claudeSevenDayResetsAt)
  const resetHours = r7dMs !== null ? Math.max(0, Math.round((r7dMs - nowMs) / 3600000)) : null
  const parts = [
    `score=${effectiveScore.toFixed(2)}`,
    `base=${baseScore.toFixed(2)}`,
    `load=${load}`
  ]
  if (u7d !== null) {
    parts.push(`7d=${Math.round(u7d)}%`)
  }
  if (resetHours !== null) {
    parts.push(`reset=${resetHours}h`)
  }
  return parts.join(' ')
}

module.exports = {
  MIN_RESET_HOURS,
  MAX_RESET_HOURS,
  FALLBACK_ACTIVE_SCORE,
  FALLBACK_INACTIVE_SCORE,
  RESERVATION_TTL_MS,
  DEFAULT_STICKY_MAX_INFLIGHT,
  ClaudeAccountLoadTracker,
  loadTracker,
  isOfficialOAuthAccount,
  computeBaseScore,
  computeEffectiveScore,
  rankClaudeAccounts,
  selectWeightedAccount,
  getStickyMaxInflight,
  formatRoutingStats
}
