const mockRouter = { get: jest.fn(), post: jest.fn(), use: jest.fn(), all: jest.fn() }

jest.mock('express', () => ({ Router: () => mockRouter }), { virtual: true })
jest.mock('../src/middleware/auth', () => ({ authenticateApiKey: jest.fn() }))
jest.mock('../src/services/relay/claudeRelayService', () => ({ relayRequest: jest.fn() }))
jest.mock('../src/services/relay/claudeConsoleRelayService', () => ({ relayRequest: jest.fn() }))
jest.mock('../src/services/relay/bedrockRelayService', () => ({}))
jest.mock('../src/services/relay/ccrRelayService', () => ({}))
jest.mock('../src/services/account/bedrockAccountService', () => ({}))
jest.mock('../src/services/account/claudeAccountService', () => ({}))
jest.mock('../src/services/account/claudeConsoleAccountService', () => ({
  isCountTokensUnavailable: jest.fn(async () => false)
}))
jest.mock('../src/services/account/geminiAccountService', () => ({}))
jest.mock('../src/services/scheduler/unifiedClaudeScheduler', () => ({
  selectAccountForApiKey: jest.fn(),
  clearSessionMapping: jest.fn(async () => {})
}))
jest.mock('../src/services/scheduler/unifiedGeminiScheduler', () => ({}))
jest.mock('../src/services/apiKeyService', () => ({ hasPermission: jest.fn(() => true) }))
jest.mock('../src/services/claudeRelayConfigService', () => ({
  extractOriginalSessionId: jest.fn(() => null),
  validateNewSession: jest.fn(async () => ({ valid: true, isNewSession: false, binding: null })),
  getConfig: jest.fn(async () => ({}))
}))
jest.mock('../src/services/modelService', () => ({}))
jest.mock('../src/services/anthropicGeminiBridgeService', () => ({}))
jest.mock('../src/utils/sessionHelper', () => ({ generateSessionHash: jest.fn(() => 'sess-hash') }))
jest.mock('../src/utils/logger', () => ({
  debug: jest.fn(),
  info: jest.fn(),
  warn: jest.fn(),
  error: jest.fn(),
  success: jest.fn(),
  api: jest.fn()
}))

const unifiedClaudeScheduler = require('../src/services/scheduler/unifiedClaudeScheduler')
const claudeConsoleRelayService = require('../src/services/relay/claudeConsoleRelayService')
require('../src/routes/api')

const countTokensHandler = () => {
  const route = mockRouter.post.mock.calls.find((call) => call[0] === '/v1/messages/count_tokens')
  return route[route.length - 1]
}

const createResponse = () => {
  const res = {
    statusCode: 200,
    body: null,
    headersSent: false,
    status: jest.fn((code) => {
      res.statusCode = code
      return res
    }),
    json: jest.fn((payload) => {
      res.body = payload
      return res
    }),
    end: jest.fn()
  }
  return res
}

describe('count_tokens route', () => {
  test('selects with countTokens and its retry clears only a mapping that points at the account it picked', async () => {
    unifiedClaudeScheduler.selectAccountForApiKey
      .mockResolvedValueOnce({ accountId: 'console-1', accountType: 'claude-console' })
      .mockResolvedValueOnce({ accountId: 'console-2', accountType: 'claude-console' })
    const concurrencyFull = Object.assign(new Error('full'), {
      code: 'CONSOLE_ACCOUNT_CONCURRENCY_FULL'
    })
    claudeConsoleRelayService.relayRequest
      .mockRejectedValueOnce(concurrencyFull)
      .mockRejectedValueOnce(concurrencyFull)

    const req = {
      apiKey: { id: 'key-1', name: 'key-1', permissions: 'all' },
      body: { model: 'claude-opus-5-6', messages: [{ role: 'user', content: 'hi' }] },
      headers: {}
    }
    const res = createResponse()
    await countTokensHandler()(req, res)

    expect(unifiedClaudeScheduler.selectAccountForApiKey).toHaveBeenCalledWith(
      req.apiKey,
      'sess-hash',
      'claude-opus-5-6',
      null,
      { countTokens: true }
    )
    // A Bedrock mapping kept for the messages turns (not console-1) survives the retry.
    expect(unifiedClaudeScheduler.clearSessionMapping).toHaveBeenCalledTimes(1)
    expect(unifiedClaudeScheduler.clearSessionMapping).toHaveBeenCalledWith(
      'sess-hash',
      'console-1'
    )
    expect(res.statusCode).toBe(503)
  })

  test('a concurrency error raised by selection itself does not clear the session mapping', async () => {
    unifiedClaudeScheduler.clearSessionMapping.mockClear()
    unifiedClaudeScheduler.selectAccountForApiKey.mockReset()
    const concurrencyFull = Object.assign(new Error('full'), {
      code: 'CONSOLE_ACCOUNT_CONCURRENCY_FULL'
    })
    unifiedClaudeScheduler.selectAccountForApiKey
      .mockRejectedValueOnce(concurrencyFull)
      .mockRejectedValueOnce(concurrencyFull)
    const req = {
      apiKey: { id: 'key-1', name: 'key-1', permissions: 'all' },
      body: { model: 'claude-opus-5-6', messages: [{ role: 'user', content: 'hi' }] },
      headers: {}
    }
    const res = createResponse()
    await countTokensHandler()(req, res)

    expect(unifiedClaudeScheduler.selectAccountForApiKey).toHaveBeenCalledTimes(2)
    expect(unifiedClaudeScheduler.clearSessionMapping).not.toHaveBeenCalled()
    expect(res.statusCode).toBe(503)
  })

  test('passes a pick the scheduler left unmapped to the relay as spilled, so failover does not map it', async () => {
    const claudeRelayService = require('../src/services/relay/claudeRelayService')
    unifiedClaudeScheduler.selectAccountForApiKey.mockResolvedValueOnce({
      accountId: 'acct-a',
      accountType: 'claude-official',
      spilled: true
    })
    claudeRelayService.relayRequest.mockResolvedValueOnce({
      statusCode: 200,
      headers: {},
      body: JSON.stringify({ input_tokens: 3 })
    })
    const req = {
      apiKey: { id: 'key-1', name: 'key-1', permissions: 'all' },
      body: { model: 'claude-opus-5-6', messages: [{ role: 'user', content: 'hi' }] },
      headers: {}
    }
    const res = createResponse()
    res.setHeader = jest.fn()
    res.send = jest.fn()
    await countTokensHandler()(req, res)

    expect(claudeRelayService.relayRequest.mock.calls[0][5].initialAccount).toEqual({
      accountId: 'acct-a',
      accountType: 'claude-official',
      spilled: true
    })
  })
})
