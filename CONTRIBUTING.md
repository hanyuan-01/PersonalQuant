# Contributing

Discuss a change in an issue before substantial implementation. Keep research, simulated funds and any future real execution strictly separate. Do not bypass the coverage gate or the single-writer boundary.

1. Fork, create a feature branch and install the locked dependencies as described in the README.
2. Make focused changes and add regression tests, especially for failure paths and data-contract behavior.
3. Run backend pytest, Ruff and mypy; run frontend typecheck, tests and build.
4. Explain behavioral changes, test results and relevant risk implications in the pull request. Do not add credentials, datasets, machine-specific paths or test databases.

Use synthetic fixtures by default. Network provider tests must be opt-in and respect the source terms. Do not post private data or report vulnerabilities in public issues.
