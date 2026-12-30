import { flushPromises, mount } from '@vue/test-utils'
import { beforeEach, describe, expect, it, vi } from 'vitest'

const api = vi.hoisted(() => ({
  getStrategies: vi.fn(),
  getStrategy: vi.fn(),
  getStrategyRuns: vi.fn(),
  getStrategyRun: vi.fn(),
  getCommand: vi.fn(),
  submitStrategyRun: vi.fn(),
}))

vi.mock('../src/api', () => ({
  ApiError: class ApiError extends Error {
    status = 500
  },
  ...api,
}))

import StrategyPanel from '../src/StrategyPanel.vue'

const metadata = {
  api_version: 'm2-strategy-v1',
  strategy_id: 'dual_ma',
  version: '1.0.0',
  name: '双均线趋势(研究)',
  description: '测试策略',
  lifecycle: 'research',
  runnable: true,
  parameter_schema: {
    short_window: { type: 'int', default: 5, description: '短窗', minimum: 2, maximum: 60 },
    long_window: { type: 'int', default: 20, description: '长窗', minimum: 3, maximum: 120 },
  },
  history_spec: { lookback_bars: 121, min_bars: 21, timeframe: '1d', adjust_mode: 'none' },
}

const record = {
  request_id: 'req-strategy-1',
  strategy_id: 'dual_ma',
  strategy_version: '1.0.0',
  lifecycle: 'research',
  parameters: { short_window: 5, long_window: 20 },
  parameters_hash: 'params-hash',
  input_kind: 'synthetic',
  dataset_version: null,
  input_spec: { kind: 'synthetic' },
  input_hash: 'input-hash',
  as_of: '2024-03-29T15:00:00+08:00',
  status: 'SUCCEEDED',
  result: {
    signals: [
      { symbol: '600519', as_of: '2024-03-29T15:00:00+08:00', action: 'BUY', target_weight: 0.5, score: 0.12, reason: 'golden cross' },
    ],
  },
  signals_hash: 'signals-hash',
  error_code: null,
  error_detail: null,
  created_at: '2024-03-29T15:00:00+08:00',
  completed_at: '2024-03-29T15:00:00+08:00',
}

const failedRecord = {
  ...record,
  request_id: 'req-strategy-failed',
  status: 'FAILED',
  result: null,
  signals_hash: null,
  error_code: 'SYMBOL_NOT_IN_DATASET',
  error_detail: 'STOCK_NOT_FOUND: symbol 600000 is absent from dataset',
  error_category: 'INPUT_ERROR',
  error_summary: 'STOCK_NOT_FOUND: symbol 600000 is absent from dataset',
  cancel_reason: null,
  implementation_fingerprint_algorithm: 'sha256-strategy-source-v2',
  build_git_commit: '1234567890abcdef',
  execution_identity: {
    schema_version: 'm2-strategy-execution-identity-v1',
    strategy_id: 'dual_ma',
    strategy_version: '1.0.0',
    python_version: '3.11.9',
    python_implementation: 'CPython',
    dependency_versions: { pandas: '2.2.3', numpy: '1.26.4' },
    uv_lock_sha256: 'lock-sha256',
    build_git_commit: '1234567890abcdef',
    implementation_fingerprint: 'fingerprint',
    implementation_fingerprint_algorithm: 'sha256-strategy-source-v2',
  },
  execution_identity_hash: 'execution-identity-hash',
  runtime_identity_hash: 'runtime-identity-hash',
}

const cancelledRecord = {
  ...record,
  request_id: 'req-strategy-cancelled',
  status: 'CANCELLED',
  result: null,
  signals_hash: null,
  error_code: 'KILL_SWITCH_ACTIVE',
  error_detail: 'kill switch active: strategy kill test',
  error_category: 'KILL_SWITCH',
  error_summary: 'kill switch active: strategy kill test',
  cancel_reason: 'KILL_SWITCH_ACTIVE: kill switch active: strategy kill test',
  execution_identity: null,
  execution_identity_hash: null,
  runtime_identity_hash: null,
}

describe('M2 strategy research panel', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    api.getStrategies.mockResolvedValue({ strategies: [metadata] })
    api.getStrategy.mockResolvedValue(metadata)
    api.getStrategyRuns.mockResolvedValue({ runs: [] })
    api.getStrategyRun.mockResolvedValue(record)
    api.getCommand.mockResolvedValue({ request_id: 'req-strategy-1', kind: 'strategy.run', status: 'done' })
    api.submitStrategyRun.mockResolvedValue({
      request_id: 'req-strategy-1',
      kind: 'strategy.run',
      status: 'accepted',
    })
  })

  it('loads research strategies and submits a synthetic run through the command path', async () => {
    const wrapper = mount(StrategyPanel)
    await flushPromises()

    expect(wrapper.text()).toContain('M2 策略研究')
    expect(wrapper.text()).toContain('双均线趋势(研究)')
    expect(wrapper.find('textarea').element.value).toContain('"short_window": 5')
    expect(wrapper.text()).toContain('不创建订单')

    const submit = wrapper.findAll('button').find((button) => button.text().includes('提交研究运行'))
    expect(submit).toBeTruthy()
    await submit!.trigger('click')
    await flushPromises()

    expect(api.submitStrategyRun).toHaveBeenCalledTimes(1)
    expect(api.submitStrategyRun).toHaveBeenCalledWith({
      strategy_id: 'dual_ma',
      strategy_version: '1.0.0',
      parameters: { short_window: 5, long_window: 20 },
      input: {
        kind: 'synthetic',
        symbols: ['600519', '000001', '300750'],
        start_date: '2024-01-02',
        end_date: '2024-03-29',
        seed: 7,
      },
    })
    expect(api.getCommand).toHaveBeenCalledWith('req-strategy-1')
    expect(wrapper.text()).toContain('worker 已确认完成')
    expect(wrapper.text()).toContain('600519')
    expect(wrapper.text()).toContain('golden cross')
  })

  it('rejects malformed parameter JSON locally without submitting a command', async () => {
    const wrapper = mount(StrategyPanel)
    await flushPromises()
    await wrapper.find('textarea').setValue('{not-json')
    const submit = wrapper.findAll('button').find((button) => button.text().includes('提交研究运行'))
    await submit!.trigger('click')
    await flushPromises()

    expect(wrapper.text()).toContain('参数 JSON 无法解析')
    expect(api.submitStrategyRun).not.toHaveBeenCalled()
  })

  it('filters runs by strategy, status and UTC time bounds and resets filters', async () => {
    const wrapper = mount(StrategyPanel)
    await flushPromises()
    expect(api.getStrategyRuns).toHaveBeenLastCalledWith({
      limit: 20,
      strategyId: undefined,
      status: '',
      createdFrom: undefined,
      createdTo: undefined,
    })

    await wrapper.find('input[aria-label="按策略 ID 筛选"]').setValue('dual_ma')
    await wrapper.find('select[aria-label="按状态筛选"]').setValue('FAILED')
    await wrapper.find('input[aria-label="开始时间筛选"]').setValue('2024-01-01')
    await wrapper.find('input[aria-label="结束时间筛选"]').setValue('2024-03-31')
    const filterButton = wrapper.findAll('button').find((button) => button.text() === '筛选')
    expect(filterButton).toBeTruthy()
    await filterButton!.trigger('click')
    await flushPromises()
    expect(api.getStrategyRuns).toHaveBeenLastCalledWith({
      limit: 20,
      strategyId: 'dual_ma',
      status: 'FAILED',
      createdFrom: '2024-01-01',
      createdTo: '2024-03-31',
    })

    const resetButton = wrapper.findAll('button').find((button) => button.text() === '重置')
    await resetButton!.trigger('click')
    await flushPromises()
    expect(api.getStrategyRuns).toHaveBeenLastCalledWith({
      limit: 20,
      strategyId: undefined,
      status: '',
      createdFrom: undefined,
      createdTo: undefined,
    })
  })

  it('shows failed run category, summary and complete execution identity', async () => {
    api.getStrategyRuns.mockResolvedValue({ runs: [failedRecord] })
    api.getStrategyRun.mockResolvedValue(failedRecord)
    const wrapper = mount(StrategyPanel)
    await flushPromises()
    expect(wrapper.text()).toContain('FAILED')
    await wrapper.find('tbody tr').trigger('click')
    await flushPromises()

    expect(api.getStrategyRun).toHaveBeenCalledWith('req-strategy-failed')
    expect(wrapper.find('[data-testid="error-category"]').text()).toBe('INPUT_ERROR')
    expect(wrapper.find('[data-testid="error-summary"]').text()).toContain('STOCK_NOT_FOUND')
    expect(wrapper.text()).toContain('lock-sha256')
    expect(wrapper.text()).toContain('pandas=2.2.3')
    expect(wrapper.text()).toContain('1234567890abcdef')
    expect(wrapper.find('[data-testid="cancel-reason"]').exists()).toBe(false)
    expect(wrapper.text()).toContain('该运行未产生研究信号')
  })

  it('shows cancellation reason and preserves legacy null identity without fabricating it', async () => {
    api.getStrategyRuns.mockResolvedValue({ runs: [cancelledRecord] })
    api.getStrategyRun.mockResolvedValue(cancelledRecord)
    const wrapper = mount(StrategyPanel)
    await flushPromises()
    await wrapper.find('tbody tr').trigger('click')
    await flushPromises()

    expect(wrapper.find('[data-testid="cancel-reason"]').text()).toContain('KILL_SWITCH_ACTIVE')
    expect(wrapper.find('[data-testid="error-category"]').exists()).toBe(false)
    expect(wrapper.text()).toContain('兼容的历史运行记录')
    expect(wrapper.text()).not.toContain('lock-sha256')
  })
})
