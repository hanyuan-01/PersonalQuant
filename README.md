# PersonalQuant

Local-first quantitative research infrastructure with reproducible strategy execution, point-in-time data contracts, durable command processing, and an independent emergency control path.

[简体中文](README.zh-CN.md) · [Roadmap](ROADMAP.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)

**Version:** `v0.7.2-alpha` | **Platform:** Windows, Python 3.11, Node.js 22.12+ | **Status:** Research prototype

PersonalQuant separates research execution from the simulated ledger and keeps SQLite writes under a single worker. It is intended for studying reliable research workflows, not for generating investment recommendations or connecting to a broker.

## What's implemented

| Component | Implementation |
| --- | --- |
| Operations | FastAPI, Vue 3, TypeScript, Vite; health, job and command status, simulation and emergency controls |
| Reliability | Single-writer SQLite, atomic file inbox, request and idempotency keys, transactional state transitions, replay after interruption, online backup |
| Emergency control | Independent kill channel, persistent latch, generation-bound manual reset, commit-time guard and Windows Job Object isolation |
| Market data | AKShare/Baostock adapters, daily A-share data contracts, calendar-aware validation, Parquet datasets and DuckDB queries, manifests and hashes |
| Research | Versioned strategy registry, read-only as-of input views, seeded synthetic data and recorded research runs; three built-in research strategies |
| Provenance | Strategy implementation fingerprint, Python/direct dependency versions, lockfile SHA-256 and Git commit where available |

M0 reliability, M1 data infrastructure and the authorized M2 research slice are implemented. M1-07 remains **insufficient** (0 verified, 8 partial, 1 insufficient); M3 historical backtesting is frozen. Full backtesting, real trading, broker connectivity, AI agents, production-grade multi-user security and complete historical coverage are not implemented.

## Architecture

```mermaid
flowchart LR
    UI[Vue 3 operations console] --> API[FastAPI]
    CLI[Research CLI] --> Inbox[Atomic command inbox]
    API --> Inbox
    API --> Read[Read-only SQLite queries]
    Inbox --> W[Single writer worker]
    W --> DB[(SQLite state and ledger)]
    DB --> Read
    API --> Kill[Independent kill channel]
    Kill --> Guard[Persistent latch and commit guard]
    Guard --> W
    W --> Compute[Isolated compute processes]
    P[Provider adapters] --> Q[Quality and coverage gates]
    Q --> D[(Versioned Parquet and manifests)]
    D --> Compute
    S[Seeded synthetic input] --> Compute
    Compute --> W
```

Commands are accepted asynchronously with request IDs, claimed from disk, and completed by the worker. Business writes, terminal command state and audit events are committed together. A crash before commit permits replay; a committed command is not applied again. The kill channel is separate from the normal command inbox; the worker checks the latch before committing guarded work. Reset is explicit and tied to the current generation/request. Windows Job Objects contain compute process trees. These are prototype safeguards, not a validated production risk management system.

### Data and research flow

1. Fetch data explicitly through a provider or use deterministic, clearly labeled synthetic bars.
2. Validate requested dates, calendar coverage and missing-bar evidence; reject unsupported gaps. Publish immutable-versioned Parquet with manifests and source hashes.
3. Resolve strategy ID and version; limit the strategy view to its declared as-of boundary. Historical provider coverage limitations still apply; present-day adjusted prices do not establish historical point-in-time validity.
4. Run the strategy in a compute subprocess and store signals, diagnostics and provenance in `strategy_runs`. A research run does not write orders, cash or positions.
5. Inspect outputs and their identity through the CLI or read-only API. Fingerprints cover strategy classes, relevant same-module helpers and constants; execution identity also captures the direct runtime dependency versions, Python, lockfile hash and commit. This aids replay and comparison but does not guarantee bitwise identity across machines.

## Quick start (Windows PowerShell)

Prerequisites: Git, [uv](https://docs.astral.sh/uv/), Python 3.11.5–3.11.x, and Node.js 22.12+ with npm. Use a local, trusted workstation. No paid feed, token or account is required for the synthetic demo.

On Windows, clone into an ASCII-only path (for example, `C:\dev\PersonalQuant`) to avoid Python 3.11 editable-install encoding issues. Set `$env:PYTHONUTF8 = "1"` for each Python/uv terminal. From the repository root, install the locked dependencies:

```powershell
cd 'core/backend'
uv sync --locked --python 3.11
cd ../frontend
npm.cmd ci
```

Open three terminals at the repository root:

```powershell
# Terminal 1: initializes the local state database
cd 'core/backend'
uv run --locked quant-worker
```

```powershell
# Terminal 2: API (binds to loopback by default)
cd 'core/backend'
uv run --locked quant-api
```

```powershell
# Terminal 3: web console
cd 'core/frontend'
npm.cmd run dev
```

Open http://127.0.0.1:5173/ for the console or http://127.0.0.1:8000/docs for the API schema. The existing interface is Chinese. Runtime state, logs and data are generated locally and ignored by Git. Stop the three terminals with Ctrl+C; do not expose the API to an untrusted network.

### Offline synthetic research demo

In another backend terminal, while the worker runs:

```powershell
uv run --locked quant-strategy list
uv run --locked quant-strategy run dual_ma --symbols 000001,000002 --start-date 2024-01-02 --end-date 2024-03-29 --as-of 2024-03-29T15:00:00+08:00 --seed 7 --wait
uv run --locked quant-strategy runs
```

These symbols identify generated series, not downloaded historical observations. The dashboard also allows selecting a registered strategy and synthetic input. No live or real-money orders are sent.

### API examples

```powershell
Invoke-RestMethod http://127.0.0.1:8000/api/v1/health
Invoke-RestMethod http://127.0.0.1:8000/api/v1/strategies
Invoke-RestMethod 'http://127.0.0.1:8000/api/v1/strategy-runs?limit=10'
```

## Layout

```text
core/
  backend/             Python package, locked dependencies and tests
    src/personal_quant/
      marketdata/      Data adapters, validation, storage and coverage
      strategy/        Research contracts, registry, execution and identity
    scripts/           Optional provider and coverage audit utilities
  frontend/            Vue operations console, API types and tests
config/default.toml    Local configuration
.github/               CI and contribution templates
docs/                  Release documentation
```

The public main branch uses the ASCII `core/` directory for reliable Python 3.11 editable installation on Windows; the initial alpha tag retains the original layout. It intentionally omits internal development history, review packages, local databases and downloaded provider evidence.

See [third-party dependency and data notes](docs/THIRD_PARTY.md). An actual console screenshot will be added only after a successful live browser capture.

## Quality checks

```powershell
cd 'core/backend'
uv run --locked pytest
uv run --locked ruff check src tests
uv run --locked mypy src
cd ../frontend
npm.cmd run typecheck
npm.cmd test
npm.cmd run build
```

Backend tests exercise crash boundaries, replay, idempotency conflicts, kill/reset races, ledger consistency, real compute process isolation, data integrity and strategy identity. The default pytest selection excludes network-dependent provider tests. CI targets Windows because the original process-isolation tests depend on Windows behavior. Local pre-release verification using a separate copied locked-dependency environment passed 163 backend tests (one network test excluded), Ruff, mypy, 10 frontend tests, typechecking and build. A synthetic strategy run succeeded. Clean online dependency installation and live screenshots were not verified due to environment/network restrictions.

## Limits, license and data

- No full backtesting engine or real-money execution. The paper ledger is a prototype with immediate simulated fills, not a validated exchange simulator.
- No authentication, TLS, deployment hardening or multi-user isolation. Keep it on loopback.
- Provider data is not bundled or relicensed; access and redistribution rights are separate from the software license. The offline demo uses generated data.
- Source code is licensed under [Apache-2.0](LICENSE). See [SECURITY.md](SECURITY.md) for vulnerability reporting and deployment boundaries.

For research and engineering education only. No performance, accuracy or investment outcome is promised.
