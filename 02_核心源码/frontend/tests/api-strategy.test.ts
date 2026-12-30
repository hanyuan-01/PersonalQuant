import { afterEach, describe, expect, it, vi } from 'vitest'

import { getStrategyRuns } from '../src/api'

describe('M2 strategy run query API', () => {
  afterEach(() => {
    vi.unstubAllGlobals()
  })

  it('encodes strategy, status and closed time-range filters into the backend contract', async () => {
    const fetchMock = vi.fn().mockResolvedValue({
      ok: true,
      json: async () => ({ runs: [] }),
    })
    vi.stubGlobal('fetch', fetchMock)

    await getStrategyRuns({
      limit: 20,
      strategyId: 'dual_ma',
      status: 'FAILED',
      createdFrom: '2024-01-01',
      createdTo: '2024-03-31T23:59:59Z',
    })

    expect(fetchMock).toHaveBeenCalledTimes(1)
    expect(fetchMock.mock.calls[0][0]).toBe(
      '/api/v1/strategy-runs?limit=20&strategy_id=dual_ma&status=FAILED'
      + '&created_from=2024-01-01&created_to=2024-03-31T23%3A59%3A59Z',
    )
    expect(fetchMock.mock.calls[0][1]).toMatchObject({ headers: { 'Content-Type': 'application/json' } })
  })

  it('omits blank optional query fields and accepts legacy numeric limit', async () => {
    const fetchMock = vi.fn().mockResolvedValue({
      ok: true,
      json: async () => ({ runs: [] }),
    })
    vi.stubGlobal('fetch', fetchMock)

    await getStrategyRuns(7)
    expect(fetchMock.mock.calls[0][0]).toBe('/api/v1/strategy-runs?limit=7')
  })
})
