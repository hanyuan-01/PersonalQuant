export type Health = {
  status: string
  version: string
  environment: string
  db_ok: boolean
  kill_switch_active: boolean | null
  prototype_api_enabled: boolean
}

export type KillSwitchState = {
  id: number
  active: boolean
  generation: number
  request_id: string | null
  reason: string | null
  source: string | null
  activated_at: string | null
  reset_at: string | null
  reset_reason: string | null
  updated_at: string | null
}

export type StatusCount = { status: string; count: number }

export type ComputeRun = {
  request_id: string
  job_id: number
  status: string
  pid: number | null
  started_at: string | null
  ended_at: string | null
}

export type RuntimeStatus = {
  kill_switch: KillSwitchState
  jobs: StatusCount[]
  commands: StatusCount[]
  compute_runs: ComputeRun[]
  orders_total: number
  orders_by_status: StatusCount[]
}

export type CommandStatus = {
  request_id: string
  kind: string
  status: string
  error?: string | null
  result?: unknown
}

export type AcceptedCommand = {
  request_id: string
  kind: string
  status: string
  deduplicated?: boolean
}

export type StrategyParameterSpec = {
  type: 'int' | 'float' | 'bool' | 'str'
  default: unknown
  description: string
  minimum?: number
  maximum?: number
  choices?: string[]
}

export type StrategyMetadata = {
  api_version: string
  strategy_id: string
  version: string
  name: string
  description: string
  lifecycle: string
  runnable: boolean
  implementation_fingerprint: string
  implementation_fingerprint_algorithm: string
  parameter_schema: Record<string, StrategyParameterSpec>
  history_spec: {
    lookback_bars: number
    min_bars: number
    timeframe: string
    adjust_mode: string
  }
}

export type StrategySignal = {
  symbol: string
  as_of: string
  action: string
  target_weight: number
  score: number
  reason: string
}

export type StrategyExecutionIdentity = {
  schema_version: string
  strategy_id: string
  strategy_version: string
  implementation_fingerprint: string
  implementation_fingerprint_algorithm: string
  python_version: string
  python_implementation: string
  dependency_versions: Record<string, string>
  uv_lock_sha256: string
  build_git_commit: string
}

export type StrategyRunRecord = {
  request_id: string
  strategy_id: string
  strategy_version: string
  lifecycle: string
  parameters: Record<string, unknown>
  parameters_hash: string
  input_kind: string
  dataset_version: string | null
  input_spec: Record<string, unknown>
  input_hash: string
  as_of: string
  status: string
  result: { signals?: StrategySignal[]; order_intents?: unknown[] } | null
  signals_hash: string | null
  error_code: string | null
  error_detail: string | null
  error_category: string | null
  error_summary: string | null
  cancel_reason: string | null
  implementation_fingerprint: string | null
  implementation_fingerprint_algorithm: string | null
  build_git_commit: string | null
  execution_identity: StrategyExecutionIdentity | null
  execution_identity_hash: string | null
  runtime_identity_hash: string | null
  created_at: string
  completed_at: string | null
}

export type StrategyRunRequest = {
  strategy_id: string
  strategy_version?: string
  parameters: Record<string, unknown>
  input: Record<string, unknown>
}

const base = (import.meta.env.VITE_API_BASE as string | undefined) ?? ''

export class ApiError extends Error {
  constructor(
    public readonly status: number,
    message: string,
  ) {
    super(message)
  }
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(`${base}${path}`, {
    ...init,
    headers: { 'Content-Type': 'application/json', ...(init?.headers ?? {}) },
  })
  if (!response.ok) {
    let detail = `${response.status} ${response.statusText}`
    try {
      const body = (await response.json()) as { detail?: unknown }
      if (typeof body.detail === 'string') detail = body.detail
      else if (body.detail && typeof body.detail === 'object') detail = JSON.stringify(body.detail)
    } catch {
      // keep the HTTP status line
    }
    throw new ApiError(response.status, detail)
  }
  return (await response.json()) as T
}

export function getHealth(): Promise<Health> {
  return request<Health>('/api/v1/health')
}

export function getRuntimeStatus(): Promise<RuntimeStatus> {
  return request<RuntimeStatus>('/api/v1/runtime/status')
}

export function getCommand(requestId: string): Promise<CommandStatus> {
  return request<CommandStatus>(`/api/v1/commands/${encodeURIComponent(requestId)}`)
}

export function requestKillSwitch(reason: string): Promise<CommandStatus> {
  return request<CommandStatus>('/api/v1/control/kill-switch', {
    method: 'POST',
    headers: { 'Idempotency-Key': crypto.randomUUID() },
    body: JSON.stringify({ reason }),
  })
}

export function requestReset(reason: string): Promise<CommandStatus> {
  return request<CommandStatus>('/api/v1/control/kill-switch/reset', {
    method: 'POST',
    headers: { 'Idempotency-Key': crypto.randomUUID() },
    body: JSON.stringify({ reason, confirm: true }),
  })
}

export function getStrategies(): Promise<{ strategies: StrategyMetadata[] }> {
  return request<{ strategies: StrategyMetadata[] }>('/api/v1/strategies')
}

export function getStrategy(strategyId: string, version?: string): Promise<StrategyMetadata> {
  const suffix = version ? `?version=${encodeURIComponent(version)}` : ''
  return request<StrategyMetadata>(`/api/v1/strategies/${encodeURIComponent(strategyId)}${suffix}`)
}

export type StrategyRunQuery = {
  limit?: number
  strategyId?: string
  status?: '' | 'SUCCEEDED' | 'FAILED' | 'CANCELLED'
  createdFrom?: string
  createdTo?: string
}

export function getStrategyRuns(
  limitOrQuery: number | StrategyRunQuery = 20,
): Promise<{ runs: StrategyRunRecord[] }> {
  const query = typeof limitOrQuery === 'number' ? { limit: limitOrQuery } : limitOrQuery
  const params = new URLSearchParams()
  params.set('limit', String(query.limit ?? 20))
  if (query.strategyId?.trim()) params.set('strategy_id', query.strategyId.trim())
  if (query.status) params.set('status', query.status)
  if (query.createdFrom?.trim()) params.set('created_from', query.createdFrom.trim())
  if (query.createdTo?.trim()) params.set('created_to', query.createdTo.trim())
  return request<{ runs: StrategyRunRecord[] }>(`/api/v1/strategy-runs?${params.toString()}`)
}

export function getStrategyRun(requestId: string): Promise<StrategyRunRecord> {
  return request<StrategyRunRecord>(`/api/v1/strategy-runs/${encodeURIComponent(requestId)}`)
}

export function submitStrategyRun(
  body: StrategyRunRequest,
  requestId: string = crypto.randomUUID(),
): Promise<AcceptedCommand> {
  return request<AcceptedCommand>('/api/v1/commands', {
    method: 'POST',
    headers: { 'Idempotency-Key': requestId },
    body: JSON.stringify({
      kind: 'strategy.run',
      request_id: requestId,
      idempotency_key: requestId,
      payload: body,
    }),
  })
}
