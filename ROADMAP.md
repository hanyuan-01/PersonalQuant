# Roadmap

| Area | Status |
| --- | --- |
| M0: command and worker reliability, prototype ledger, emergency controls | Implemented |
| M1: data adapters, validated Parquet, provenance, coverage evaluator | Implemented infrastructure; coverage incomplete |
| M2: research strategy contract, registry, synthetic runs, read-only APIs, UI panel | Implemented authorized slice |
| M2: complete market console, expanded research ergonomics and operational improvements | Planned |
| M3: historical backtesting | Frozen: M1-07 coverage is insufficient; `m3_allowed=false` |
| Historical replay, virtual-funds simulation, strategy arena, agent research/training | Planned |
| Independent real-money trading center and global multi-market support | Long-term, not implemented; separate authorization and risk review required |

M1-07 assesses delisting, historical ST status, constituents, corporate actions/adjustment, suspensions, trading calendar, listing/delisting dates, code/name changes, and announcement dates/historical universe. Current result: 0 verified, 8 partial, 1 insufficient. Resolve evidence gaps, or explicitly redefine the supported data scope and rerun the audit before M3. Never infer historical coverage solely from a provider's availability.
