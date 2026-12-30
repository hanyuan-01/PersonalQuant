<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import {
  ApiError,
  getCommand,
  getStrategies,
  getStrategy,
  getStrategyRun,
  getStrategyRuns,
  submitStrategyRun,
  type StrategyMetadata,
  type StrategyRunRecord,
  type StrategyRunRequest,
} from './api'
import { formatTime } from './format'

const strategies = ref<StrategyMetadata[]>([])
const selectedId = ref('')
const detail = ref<StrategyMetadata | null>(null)
const runs = ref<StrategyRunRecord[]>([])
const activeRun = ref<StrategyRunRecord | null>(null)
const parametersJson = ref('{}')
const symbols = ref('600519,000001,300750')
const startDate = ref('2024-01-02')
const endDate = ref('2024-03-29')
const seed = ref('7')
const asOf = ref('')
const inputKind = ref<'synthetic' | 'dataset'>('synthetic')
const datasetVersion = ref('')
const loading = ref(false)
const runBusy = ref(false)
const message = ref('')
const errorMessage = ref('')
const filterStrategyId = ref('')
const filterStatus = ref<'' | 'SUCCEEDED' | 'FAILED' | 'CANCELLED'>('')
const filterFrom = ref('')
const filterTo = ref('')

const selectedSummary = computed(() => {
  const found = strategies.value.find((item) => item.strategy_id === selectedId.value)
  return found ?? detail.value
})
const signals = computed(() => activeRun.value?.result?.signals ?? [])
const dependencyVersions = computed(() => {
  const versions = activeRun.value?.execution_identity?.dependency_versions ?? {}
  return Object.entries(versions).sort(([left], [right]) => left.localeCompare(right))
})

function describe(exc: unknown): string {
  if (exc instanceof ApiError) return `${exc.message}（HTTP ${exc.status}）`
  if (exc instanceof Error) return exc.message
  return String(exc)
}

function defaultsFor(metadata: StrategyMetadata): Record<string, unknown> {
  const values: Record<string, unknown> = {}
  for (const [name, spec] of Object.entries(metadata.parameter_schema)) {
    values[name] = spec.default
  }
  return values
}

function symbolList(): string[] {
  return symbols.value.split(/[,\s，]+/).map((item) => item.trim()).filter(Boolean)
}

async function loadRuns(): Promise<void> {
  try {
    runs.value = (
      await getStrategyRuns({
        limit: 20,
        strategyId: filterStrategyId.value || undefined,
        status: filterStatus.value,
        createdFrom: filterFrom.value || undefined,
        createdTo: filterTo.value || undefined,
      })
    ).runs
  } catch (exc) {
    errorMessage.value = `无法读取策略运行记录：${describe(exc)}`
  }
}

async function resetFilters(): Promise<void> {
  filterStrategyId.value = ''
  filterStatus.value = ''
  filterFrom.value = ''
  filterTo.value = ''
  await loadRuns()
}

async function loadDetail(): Promise<void> {
  if (!selectedId.value) return
  loading.value = true
  errorMessage.value = ''
  try {
    const metadata = await getStrategy(selectedId.value)
    detail.value = metadata
    parametersJson.value = JSON.stringify(defaultsFor(metadata), null, 2)
  } catch (exc) {
    errorMessage.value = `无法读取策略详情：${describe(exc)}`
  } finally {
    loading.value = false
  }
}

async function selectStrategy(id: string): Promise<void> {
  selectedId.value = id
  activeRun.value = null
  message.value = ''
  await loadDetail()
}

async function loadRun(requestId: string): Promise<void> {
  try {
    activeRun.value = await getStrategyRun(requestId)
  } catch (exc) {
    errorMessage.value = `无法读取运行结果：${describe(exc)}`
  }
}

async function waitForCommand(requestId: string): Promise<{ status: string; error?: string | null } | null> {
  const deadline = Date.now() + 15000
  while (Date.now() < deadline) {
    try {
      const status = await getCommand(requestId)
      if (['done', 'failed', 'rejected'].includes(status.status)) return status
    } catch (exc) {
      if (!(exc instanceof ApiError) || exc.status !== 404) throw exc
    }
    await new Promise((resolve) => window.setTimeout(resolve, 250))
  }
  return null
}

async function submitRun(): Promise<void> {
  if (!detail.value || runBusy.value) return
  let parameters: unknown
  try {
    parameters = JSON.parse(parametersJson.value)
  } catch {
    errorMessage.value = '参数 JSON 无法解析，请检查格式。'
    return
  }
  if (!parameters || typeof parameters !== 'object' || Array.isArray(parameters)) {
    errorMessage.value = '参数必须是 JSON 对象。'
    return
  }
  const input: Record<string, unknown> = { kind: inputKind.value }
  const requestedSymbols = symbolList()
  if (inputKind.value === 'synthetic') {
    if (!requestedSymbols.length) {
      errorMessage.value = '合成数据至少需要一个 A 股代码。'
      return
    }
    input.symbols = requestedSymbols
    input.start_date = startDate.value
    input.end_date = endDate.value
    if (seed.value.trim()) input.seed = Number(seed.value)
    if (asOf.value.trim()) input.as_of = asOf.value.trim()
  } else {
    if (!datasetVersion.value.trim() || !asOf.value.trim()) {
      errorMessage.value = '已注册数据集需要 dataset_version 和 as_of。'
      return
    }
    input.dataset_version = datasetVersion.value.trim()
    input.as_of = asOf.value.trim()
    if (requestedSymbols.length) input.symbols = requestedSymbols
  }
  const body: StrategyRunRequest = {
    strategy_id: detail.value.strategy_id,
    strategy_version: detail.value.version,
    parameters: parameters as Record<string, unknown>,
    input,
  }
  runBusy.value = true
  errorMessage.value = ''
  message.value = ''
  activeRun.value = null
  try {
    const accepted = await submitStrategyRun(body)
    message.value = `已受理，等待 worker 确认。request_id=${accepted.request_id}`
    const final = await waitForCommand(accepted.request_id)
    if (!final) {
      message.value = `已受理但 15 秒内未完成（request_id=${accepted.request_id}）。请刷新运行记录，不要假定成功。`
      return
    }
    if (final.status !== 'done') {
      message.value = `运行未完成：status=${final.status}${final.error ? `，${final.error}` : ''}`
      return
    }
    await loadRun(accepted.request_id)
    await loadRuns()
    message.value = `worker 已确认完成。request_id=${accepted.request_id}`
  } catch (exc) {
    errorMessage.value = `提交失败：${describe(exc)}`
  } finally {
    runBusy.value = false
  }
}

onMounted(async () => {
  loading.value = true
  try {
    const response = await getStrategies()
    strategies.value = response.strategies
    if (response.strategies.length) {
      selectedId.value = response.strategies[0].strategy_id
      await loadDetail()
    }
    await loadRuns()
  } catch (exc) {
    errorMessage.value = `无法读取策略目录：${describe(exc)}`
  } finally {
    loading.value = false
  }
})
</script>

<template>
  <section class="card wide strategy-panel">
    <h2>M2 策略研究（仅研究信号）</h2>
    <p class="muted">
      策略只读取截至 <code>as_of</code> 的历史行情并输出研究信号与目标权重；不创建订单、不改变现金或持仓，不连接虚拟或真实交易。
    </p>
    <div v-if="errorMessage" class="error" role="alert">{{ errorMessage }}</div>
    <div class="strategy-layout">
      <div>
        <h3>策略目录</h3>
        <p v-if="loading && !strategies.length" class="muted">正在加载策略…</p>
        <div v-for="item in strategies" :key="item.strategy_id" class="strategy-option" :class="{ selected: item.strategy_id === selectedId }">
          <button class="btn" :disabled="runBusy || item.strategy_id === selectedId" @click="selectStrategy(item.strategy_id)">
            {{ item.name }}
          </button>
          <div class="fine">
            <code>{{ item.strategy_id }}</code> · v{{ item.version }} · {{ item.lifecycle }} · {{ item.runnable ? '研究可运行' : '不可运行' }}
          </div>
        </div>
      </div>
      <div v-if="detail">
        <h3>{{ detail.name }}</h3>
        <p class="muted">{{ detail.description }}</p>
        <dl class="kv">
          <dt>策略 / 版本</dt><dd><code>{{ detail.strategy_id }}</code> v{{ detail.version }}</dd>
          <dt>生命周期</dt><dd>{{ detail.lifecycle }}（{{ detail.runnable ? '仅研究可运行' : '不可运行' }}）</dd>
          <dt>历史要求</dt><dd>至少 {{ detail.history_spec.min_bars }} 根，回看 {{ detail.history_spec.lookback_bars }} 根，{{ detail.history_spec.timeframe }} / {{ detail.history_spec.adjust_mode }}</dd>
          <dt>输入契约</dt><dd>synthetic 合成数据（可复现 seed）或已注册 dataset_version（只读 as-of 截断）</dd>
        </dl>
        <h3>参数 JSON</h3>
        <textarea v-model="parametersJson" class="json-input" rows="8" aria-label="策略参数 JSON" spellcheck="false"></textarea>
        <p class="fine">参数会经过策略参数契约校验并记录参数哈希；未知字段或越界值会由后端拒绝。</p>

        <h3>输入与运行</h3>
        <div class="form-row">
          <label class="check"><input v-model="inputKind" type="radio" value="synthetic" /> 合成数据</label>
          <label class="check"><input v-model="inputKind" type="radio" value="dataset" /> 已注册数据集</label>
        </div>
        <div class="form-row">
          <input v-model="symbols" type="text" aria-label="标的代码" placeholder="A 股代码，逗号分隔" />
          <input v-model="asOf" type="text" aria-label="as-of 时间" placeholder="as_of（数据集必填，如 2024-01-08）" />
        </div>
        <template v-if="inputKind === 'synthetic'">
          <div class="form-row">
            <input v-model="startDate" type="text" aria-label="开始日期" placeholder="开始日期 YYYY-MM-DD" />
            <input v-model="endDate" type="text" aria-label="结束日期" placeholder="结束日期 YYYY-MM-DD" />
            <input v-model="seed" type="text" aria-label="随机种子" placeholder="seed（整数）" />
          </div>
        </template>
        <div v-else class="form-row">
          <input v-model="datasetVersion" type="text" aria-label="数据集版本" placeholder="dataset_version（ds-…）" />
        </div>
        <div class="toolbar">
          <button class="btn" :disabled="runBusy || !selectedSummary?.runnable" @click="submitRun">
            {{ runBusy ? '提交并等待 worker…' : '提交研究运行' }}
          </button>
        </div>
        <p v-if="message" class="fine" role="status">{{ message }}</p>
        <p class="fine">提交只返回 202 Accepted；页面等待 worker 完成后才展示结果。急停期间 worker 会拒绝运行命令。</p>
      </div>
    </div>

    <h3>策略运行记录（成功 / 失败 / 取消，最多 20 条）</h3>
    <div class="toolbar strategy-filters">
      <input v-model="filterStrategyId" type="text" aria-label="按策略 ID 筛选" placeholder="策略 ID（可选）" />
      <select v-model="filterStatus" aria-label="按状态筛选">
        <option value="">全部状态</option>
        <option value="SUCCEEDED">SUCCEEDED</option>
        <option value="FAILED">FAILED</option>
        <option value="CANCELLED">CANCELLED</option>
      </select>
      <input v-model="filterFrom" type="text" aria-label="开始时间筛选" placeholder="开始日期/时间（UTC）" />
      <input v-model="filterTo" type="text" aria-label="结束时间筛选" placeholder="结束日期/时间（UTC）" />
      <button class="btn" @click="loadRuns">筛选</button>
      <button class="btn" @click="resetFilters">重置</button>
    </div>
    <p class="fine">时间边界为闭区间；日期或 ISO 时间未带时区时按 UTC 处理。失败和取消记录只读展示，不删除、不覆盖。</p>
    <table v-if="runs.length">
      <thead><tr><th>request_id</th><th>策略</th><th>输入</th><th>状态</th><th>as_of</th><th>信号数</th><th>创建时间</th></tr></thead>
      <tbody>
        <tr v-for="run in runs" :key="run.request_id" @click="loadRun(run.request_id)">
          <td><code>{{ run.request_id.slice(0, 12) }}…</code></td>
          <td>{{ run.strategy_id }} v{{ run.strategy_version }}</td>
          <td>{{ run.input_kind }}{{ run.dataset_version ? ` · ${run.dataset_version}` : '' }}</td>
          <td>{{ run.status }}</td>
          <td>{{ formatTime(run.as_of) }}</td>
          <td>{{ run.result?.signals?.length ?? 0 }}</td>
          <td>{{ formatTime(run.created_at) }}</td>
        </tr>
      </tbody>
    </table>
    <p v-else class="muted">当前筛选条件下暂无策略运行记录。可调整筛选或提交新的研究运行。</p>

    <div v-if="activeRun" class="strategy-result">
      <h3>运行结果 <code>{{ activeRun.request_id }}</code></h3>
      <dl class="kv">
        <dt>状态</dt><dd>{{ activeRun.status }} · 生命周期 {{ activeRun.lifecycle }}</dd>
        <dt>策略 / 版本</dt><dd><code>{{ activeRun.strategy_id }}</code> v{{ activeRun.strategy_version }}</dd>
        <dt>参数</dt><dd><code>{{ JSON.stringify(activeRun.parameters) }}</code></dd>
        <dt>输入哈希</dt><dd><code>{{ activeRun.input_hash }}</code></dd>
        <dt>参数 / 信号哈希</dt><dd><code>{{ activeRun.parameters_hash }}</code> / <code>{{ activeRun.signals_hash ?? '—' }}</code></dd>
        <template v-if="activeRun.status === 'FAILED'">
          <dt>错误类别</dt><dd data-testid="error-category">{{ activeRun.error_category ?? '—' }}</dd>
          <dt>错误摘要</dt><dd data-testid="error-summary">{{ activeRun.error_summary ?? activeRun.error_detail ?? '—' }}</dd>
        </template>
        <template v-if="activeRun.status === 'CANCELLED'">
          <dt>取消原因</dt><dd data-testid="cancel-reason">{{ activeRun.cancel_reason ?? activeRun.error_detail ?? '—' }}</dd>
        </template>
        <dt>错误代码 / 详情</dt><dd>{{ activeRun.error_code ?? '—' }}{{ activeRun.error_detail ? `：${activeRun.error_detail}` : '' }}</dd>
        <dt>实现指纹算法</dt><dd><code>{{ activeRun.implementation_fingerprint_algorithm ?? '—' }}</code></dd>
        <dt>实现指纹</dt><dd><code>{{ activeRun.implementation_fingerprint ?? '—' }}</code></dd>
        <dt>构建 Git commit</dt><dd><code>{{ activeRun.build_git_commit ?? '—' }}</code></dd>
        <dt>完整执行身份哈希</dt><dd><code>{{ activeRun.execution_identity_hash ?? '—' }}</code></dd>
        <dt>运行环境身份哈希</dt><dd><code>{{ activeRun.runtime_identity_hash ?? '—' }}</code></dd>
        <dt>数据集 / 输入</dt><dd>{{ activeRun.dataset_version ?? activeRun.input_kind }} · <code>{{ activeRun.input_hash }}</code></dd>
      </dl>
      <h4>执行身份与环境（可审计）</h4>
      <dl v-if="activeRun.execution_identity" class="kv execution-identity">
        <dt>身份结构版本</dt><dd><code>{{ activeRun.execution_identity.schema_version }}</code></dd>
        <dt>Python</dt><dd>{{ activeRun.execution_identity.python_version }} · {{ activeRun.execution_identity.python_implementation }}</dd>
        <dt>uv.lock SHA-256</dt><dd><code>{{ activeRun.execution_identity.uv_lock_sha256 }}</code></dd>
        <dt>直接依赖版本</dt><dd><code>{{ dependencyVersions.map(([name, version]) => `${name}=${version}`).join(', ') }}</code></dd>
      </dl>
      <p v-else class="muted">这是兼容的历史运行记录：当时未记录完整执行身份，保留原有指纹与构建 commit，不补造运行环境。</p>
      <table v-if="signals.length">
        <thead><tr><th>symbol</th><th>as_of</th><th>action</th><th>target_weight</th><th>score</th><th>reason</th></tr></thead>
        <tbody>
          <tr v-for="signal in signals" :key="`${signal.symbol}-${signal.as_of}`">
            <td>{{ signal.symbol }}</td>
            <td>{{ formatTime(signal.as_of) }}</td>
            <td>{{ signal.action }}</td>
            <td>{{ signal.target_weight.toFixed(4) }}</td>
            <td>{{ signal.score.toFixed(6) }}</td>
            <td>{{ signal.reason }}</td>
          </tr>
        </tbody>
      </table>
      <p v-else-if="activeRun.status === 'SUCCEEDED'" class="muted">本次运行没有信号。</p>
      <p v-else class="muted">该运行未产生研究信号。</p>
    </div>
  </section>
</template>
