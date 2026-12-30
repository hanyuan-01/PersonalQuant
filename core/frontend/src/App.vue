<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import {
  ApiError,
  getCommand,
  getHealth,
  getRuntimeStatus,
  requestKillSwitch,
  requestReset,
  type CommandStatus,
  type Health,
  type RuntimeStatus,
} from './api'
import { formatTime, summariseCounts } from './format'
import StrategyPanel from './StrategyPanel.vue'

const health = ref<Health | null>(null)
const runtime = ref<RuntimeStatus | null>(null)
const loading = ref(false)
const error = ref('')
const killReason = ref('M0 人工演练：停止新的模拟交易/计算')
const resetReason = ref('M0 人工演练：确认后复位')
const confirmed = ref(false)
const controlMessage = ref('')
const controlBusy = ref(false)
const lastUpdated = ref('')
let refreshTimer: number | undefined

const online = computed(() => health.value?.status === 'ok')
const controlActive = computed(() => runtime.value?.kill_switch.active === true)
const computeRunning = computed(
  () => runtime.value?.compute_runs.filter((run) => run.status === 'RUNNING').length ?? 0,
)

function describe(errorValue: unknown): string {
  if (errorValue instanceof ApiError) return `${errorValue.message}（HTTP ${errorValue.status}）`
  if (errorValue instanceof Error) return errorValue.message
  return String(errorValue)
}

async function refresh(): Promise<void> {
  loading.value = true
  try {
    // Health first: an M0 API with a missing/uninitialised DB may return degraded,
    // still useful to render; runtime/status may then fail with 503.
    const [healthResult, runtimeResult] = await Promise.all([getHealth(), getRuntimeStatus()])
    health.value = healthResult
    runtime.value = runtimeResult
    lastUpdated.value = new Date().toLocaleString('zh-CN', { hour12: false })
    error.value = ''
  } catch (exc) {
    health.value = null
    runtime.value = null
    error.value = `无法连接后端 API：${describe(exc)}。请确认后端 uvicorn 已启动且 worker 已初始化数据库。`
  } finally {
    loading.value = false
  }
}

async function waitForControl(requestId: string, target: 'kill' | 'reset'): Promise<CommandStatus | null> {
  const deadline = Date.now() + 8000
  while (Date.now() < deadline) {
    try {
      const status = await getCommand(requestId)
      if (target === 'kill' && (status.status === 'active' || ['failed', 'rejected'].includes(status.status))) {
        return status
      }
      if (target === 'reset' && (status.status === 'done' || ['failed', 'rejected'].includes(status.status))) {
        return status
      }
    } catch (exc) {
      if (!(exc instanceof ApiError) || exc.status !== 404) throw exc
    }
    await new Promise((resolve) => window.setTimeout(resolve, 250))
  }
  return null
}

async function performControl(target: 'kill' | 'reset'): Promise<void> {
  const reason = (target === 'kill' ? killReason.value : resetReason.value).trim()
  if (!reason) {
    controlMessage.value = '必须填写原因。'
    return
  }
  if (target === 'reset' && !confirmed.value) {
    controlMessage.value = '复位必须勾选确认。'
    return
  }
  controlBusy.value = true
  controlMessage.value = target === 'kill' ? '正在提交急停请求…' : '正在提交复位请求…'
  try {
    const accepted = target === 'kill' ? await requestKillSwitch(reason) : await requestReset(reason)
    // A 202 only means ACCEPTED. Never label it as active/done before the worker confirms.
    controlMessage.value = `已受理，尚未生效。request_id=${accepted.request_id}；等待 worker 确认…`
    const finalStatus = await waitForControl(accepted.request_id, target)
    if (!finalStatus) {
      controlMessage.value = `已受理但 8 秒内未确认（request_id=${accepted.request_id}）。请刷新状态并查看 /api/v1/commands/{request_id}；不要假设已生效。`
    } else if (target === 'kill' && finalStatus.status === 'active') {
      controlMessage.value = `已由 worker 确认生效：急停 active。request_id=${finalStatus.request_id}`
    } else if (target === 'reset' && finalStatus.status === 'done') {
      controlMessage.value = `已由 worker 确认复位完成。request_id=${finalStatus.request_id}`
      confirmed.value = false
    } else {
      controlMessage.value = `请求未生效：status=${finalStatus.status}${finalStatus.error ? `，${finalStatus.error}` : ''}`
    }
    await refresh()
  } catch (exc) {
    controlMessage.value = `请求失败：${describe(exc)}`
  } finally {
    controlBusy.value = false
  }
}

onMounted(() => {
  void refresh()
  refreshTimer = window.setInterval(() => void refresh(), 5000)
})
onBeforeUnmount(() => {
  if (refreshTimer !== undefined) window.clearInterval(refreshTimer)
})
</script>

<template>
  <div class="shell">
    <div class="topline">
      <div>
        <h1>Personal Quant · M0/M2 本地运行台</h1>
        <p class="muted">模拟可靠性与策略研究原型 · 不是实盘 · 不含真实券商账户 · 策略运行不连接虚拟或真实交易</p>
      </div>
      <span class="pill" :class="online ? 'ok' : 'bad'">{{ loading ? '检查中…' : online ? 'API 在线' : 'API 离线' }}</span>
    </div>

    <div v-if="error" class="banner active" role="alert">{{ error }}</div>
    <div v-else class="banner" :class="controlActive ? 'active' : 'idle'">
      {{ controlActive ? '急停已生效：新的模拟提交/计算将被拒绝。' : '急停未生效：模拟原型可接收命令。' }}
      <span v-if="lastUpdated" class="fine">　最后刷新：{{ lastUpdated }}</span>
    </div>

    <div class="grid">
      <section class="card">
        <h2>服务与配置</h2>
        <dl v-if="health" class="kv">
          <dt>API 版本</dt><dd>{{ health.version }}</dd>
          <dt>环境</dt><dd>{{ health.environment }}</dd>
          <dt>数据库可读</dt><dd>{{ health.db_ok ? '是' : '否' }}</dd>
          <dt>原型 API</dt><dd>{{ health.prototype_api_enabled ? '启用' : '禁用' }}</dd>
          <dt>急停（健康检查）</dt><dd>{{ health.kill_switch_active === null ? '未知' : health.kill_switch_active ? 'active' : '未生效' }}</dd>
        </dl>
        <p v-else class="muted">尚无健康检查数据。</p>
      </section>

      <section class="card">
        <h2>运行态摘要</h2>
        <dl v-if="runtime" class="kv">
          <dt>订单总数</dt><dd>{{ runtime.orders_total }}</dd>
          <dt>订单状态</dt><dd>{{ summariseCounts(runtime.orders_by_status) }}</dd>
          <dt>作业状态</dt><dd>{{ summariseCounts(runtime.jobs) }}</dd>
          <dt>命令状态</dt><dd>{{ summariseCounts(runtime.commands) }}</dd>
          <dt>运行中计算</dt><dd>{{ computeRunning }}</dd>
        </dl>
        <p v-else class="muted">等待运行态数据。</p>
        <div class="toolbar">
          <button class="btn" :disabled="loading" @click="refresh">{{ loading ? '刷新中…' : '立即刷新' }}</button>
        </div>
      </section>

      <section class="card wide">
        <h2>Kill Switch 状态（数据库真值）</h2>
        <dl v-if="runtime" class="kv">
          <dt>active</dt><dd><code>{{ runtime.kill_switch.active }}</code></dd>
          <dt>generation</dt><dd>{{ runtime.kill_switch.generation }}</dd>
          <dt>request_id</dt><dd>{{ runtime.kill_switch.request_id ?? '—' }}</dd>
          <dt>原因</dt><dd>{{ runtime.kill_switch.reason ?? '—' }}</dd>
          <dt>生效时间</dt><dd>{{ formatTime(runtime.kill_switch.activated_at) }}</dd>
          <dt>上次复位时间</dt><dd>{{ formatTime(runtime.kill_switch.reset_at) }}</dd>
          <dt>复位原因</dt><dd>{{ runtime.kill_switch.reset_reason ?? '—' }}</dd>
        </dl>
        <p v-else class="muted">等待 worker 初始化数据库并刷新。</p>

        <div class="form-row">
          <input v-model="killReason" type="text" maxlength="500" aria-label="急停原因" placeholder="急停原因（必填）" />
          <button class="btn danger" :disabled="controlBusy || !online" @click="performControl('kill')">提交急停</button>
        </div>
        <div class="form-row">
          <input v-model="resetReason" type="text" maxlength="500" aria-label="复位原因" placeholder="复位原因（必填）" />
          <button class="btn" :disabled="controlBusy || !online || !confirmed" @click="performControl('reset')">复位急停</button>
        </div>
        <label class="check" style="margin-top: 10px">
          <input v-model="confirmed" type="checkbox" />
          我确认要复位 Kill Switch（仅人工确认后生效，不自动重启策略、不补单）
        </label>
        <p v-if="controlMessage" class="fine" role="status">{{ controlMessage }}</p>
        <p class="fine">提交急停/复位只返回 <code>202 Accepted</code>；页面会等待 <code>/api/v1/commands/request_id</code> 的 worker 确认，并以数据库状态为准。仅作用于本项目模拟链，不宣称券商实时撤单或已平仓。</p>
      </section>

      <section class="card wide">
        <h2>最近计算子进程（compute_runs，最多 10 条）</h2>
        <table v-if="runtime && runtime.compute_runs.length">
          <thead><tr><th>request_id</th><th>job_id</th><th>状态</th><th>PID</th><th>开始</th><th>结束</th></tr></thead>
          <tbody>
            <tr v-for="run in runtime.compute_runs" :key="run.request_id">
              <td><code>{{ run.request_id.slice(0, 10) }}…</code></td>
              <td>{{ run.job_id }}</td>
              <td>{{ run.status }}</td>
              <td>{{ run.pid ?? '—' }}</td>
              <td>{{ formatTime(run.started_at) }}</td>
              <td>{{ formatTime(run.ended_at) }}</td>
            </tr>
          </tbody>
        </table>
        <p v-else class="muted">暂无计算记录。长计算在独立子进程中运行，可被急停终止。</p>
      </section>

      <StrategyPanel />
    </div>

    <p class="footer">M0 用于可靠性、存储、只读 API 与 Kill Switch 原型验证；M2 仅增加离线策略研究、合成数据与可追溯运行记录。本页面不展示真实行情、不接券商、不产生真实交易，也不启动 M3 回测。</p>
  </div>
</template>
