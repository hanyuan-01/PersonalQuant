import { describe, expect, it } from 'vitest'
import { isBusyStatus, isTerminalControlStatus, summariseCounts } from '../src/format'

describe('M0 console formatting helpers', () => {
  it('renders empty and non-empty status counts', () => {
    expect(summariseCounts([])).toBe('无记录')
    expect(summariseCounts(undefined)).toBe('无记录')
    expect(summariseCounts([{ status: 'done', count: 2 }, { status: 'rejected', count: 1 }])).toBe('done 2 · rejected 1')
  })

  it('treats only confirmed control outcomes as terminal', () => {
    expect(isTerminalControlStatus('accepted')).toBe(false)
    expect(isTerminalControlStatus('active')).toBe(true)
    expect(isTerminalControlStatus('done')).toBe(true)
    expect(isTerminalControlStatus('rejected')).toBe(true)
    expect(isTerminalControlStatus('reset')).toBe(true)
  })

  it('does not treat 202 acceptance as a settled outcome', () => {
    expect(isBusyStatus('accepted')).toBe(true)
    expect(isBusyStatus('active')).toBe(false)
  })
})
