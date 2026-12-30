export type StatusCount = { status: string; count: number }

export function formatTime(value?: string | null): string {
  if (!value) return '—'
  const parsed = new Date(value)
  if (Number.isNaN(parsed.getTime())) return value
  return parsed.toLocaleString('zh-CN', { hour12: false })
}

export function summariseCounts(rows: StatusCount[] | undefined): string {
  if (!rows || rows.length === 0) return '无记录'
  return rows.map((row) => `${row.status} ${row.count}`).join(' · ')
}

export function isTerminalControlStatus(status: string | undefined): boolean {
  return status === 'active' || status === 'done' || status === 'failed' || status === 'rejected' || status === 'reset'
}

export function isBusyStatus(status: string | undefined): boolean {
  return status === 'accepted' || status === 'pending' || status === 'APPLIED'
}
