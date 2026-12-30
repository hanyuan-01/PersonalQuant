# Backend

See the [root README](../../README.md) for setup, architecture, synthetic strategy demos and quality checks.

This Python 3.11 package exposes `quant-worker`, `quant-api`, `quant`, `quant-data`, `quant-strategy`, `quant-backup` and `quant-compute`. The worker is the only application SQLite writer. Strategy execution is research-only. Optional provider/audit scripts can contact external sources if explicitly invoked; generated data and source evidence are excluded from the public repository. No broker or real trade integration is provided.
