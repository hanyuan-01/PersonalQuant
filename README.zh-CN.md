# PersonalQuant · 个人量化研究平台

[English](README.md) · [路线图](ROADMAP.md) · [安全说明](SECURITY.md)

PersonalQuant 是本地优先的量化研究基础设施，重点解决可复现策略运行、数据质量与时点约束、命令可靠性、独立急停和研究与模拟账本隔离等工程问题。

**首发版本：v0.7.2-alpha；当前仅为研究原型。** M0 可靠性、M1 数据底座和 M2 授权策略研究切片已实现。M1-07 覆盖审计仍不足（0 verified / 8 partial / 1 insufficient），M3 回测冻结。尚无完整回测、真实交易、券商接入或 AI Agent 训练功能。

## 核心技术

- Python 3.11、FastAPI、Vue 3、TypeScript、Vite；前端展示运行状态和策略研究结果。
- SQLite 单写者 Worker，原子文件投递、异步受理与幂等键；业务、终态和审计同事务提交，支持崩溃恢复及在线备份。
- 独立急停通道、持久化 latch、提交前终检、绑定 generation/request ID 的人工复位；Windows Job Object 隔离计算子进程。
- AKShare/Baostock 适配器、日线数据契约、交易日历和缺失证据门禁；DuckDB / Parquet、版本 manifest 与哈希溯源。
- 版本化策略注册、只读 as-of 输入、带 seed 的合成数据、研究结果记录；策略实现指纹与 Python、直接依赖版本、锁文件及 Git commit 身份追踪。

```mermaid
flowchart LR
    UI[Web 运行台] --> API[FastAPI]
    API --> Q[原子文件 inbox]
    CLI[策略 CLI] --> Q
    Q --> W[单写者 Worker]
    W --> DB[(SQLite)]
    DB --> API
    API --> K[独立急停]
    K --> W
    W --> C[隔离计算进程]
    S[合成数据] --> C
    P[行情适配器] --> V[质量门禁]
    V --> D[(Parquet 数据集)]
    D --> C
    C --> W
```

策略执行从输入版本、参数、时点及策略版本开始，在研究计算中生成信号与诊断，随后由 Worker 记录结果，不直接修改订单、成交、现金和持仓。现有时点约束不意味着真实全市场历史数据已具备完备的 Point-in-Time 质量。

## 本地安装与演示（Windows PowerShell）

需要 Git、uv、Python 3.11.5–3.11.x、Node.js 22.12+。从仓库根目录执行：

```powershell
cd 'core/backend'
$env:PYTHONUTF8 = "1"
uv sync --locked --python 3.11
cd ../frontend
npm.cmd ci
```

Windows 建议克隆至纯 ASCII 路径（如 `C:\dev\PersonalQuant`）；每个运行 Python 或 uv 的 PowerShell 终端先设置 `$env:PYTHONUTF8 = "1"`。另开三个终端，在 `core/backend` 分别运行 `uv run --locked quant-worker`、`uv run --locked quant-api`，在 `core/frontend` 运行 `npm.cmd run dev`。打开 http://127.0.0.1:5173/。Worker 初始化本地数据库。

在额外的后端终端运行无需行情账户的合成演示：

```powershell
uv run --locked quant-strategy list
uv run --locked quant-strategy run dual_ma --symbols 000001,000002 --start-date 2024-01-02 --end-date 2024-03-29 --as-of 2024-03-29T15:00:00+08:00 --seed 7 --wait
uv run --locked quant-strategy runs
Invoke-RestMethod http://127.0.0.1:8000/api/v1/strategies
```

示例股票代码仅作合成序列标识，不代表实际历史行情或投资建议。API 文档：http://127.0.0.1:8000/docs。

## 测试

后端目录：`uv run --locked pytest`、`uv run --locked ruff check src tests`、`uv run --locked mypy src`。前端目录：`npm.cmd run typecheck`、`npm.cmd test`、`npm.cmd run build`。默认不执行联网测试；CI 以 Windows 为目标。测试覆盖故障恢复、幂等冲突、急停竞态、进程隔离、账本一致性、数据质量和策略身份。

## 边界与许可证

仅适合本地研究及教学，不是生产交易系统。模拟账本原型不等于完整撮合或回测。无公网认证和多租户保护，不应暴露服务。软件源码采用 [Apache-2.0 许可证](LICENSE)；第三方行情数据的获取及分发权利独立，不随代码授权，本仓库不附带原始行情。后续计划见 [ROADMAP.md](ROADMAP.md)。
