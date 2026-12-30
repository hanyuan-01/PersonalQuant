# Security policy

The alpha is a local research prototype, without authentication or multi-tenant security. Use loopback only. Do not connect live brokerage accounts, publish local databases, expose the API on the internet or store tokens in source files.

Report suspected vulnerabilities privately to the maintainer through GitHub private vulnerability reporting when enabled. If unavailable, ask the maintainer for a private reporting channel without publishing details or credentials. Include affected version, impact and a minimal synthetic reproduction. No response-time guarantee is provided.

If a credential has been exposed, revoke or rotate it at its issuer and remove it from any subsequent public snapshot. Deleting it from the current working tree is not sufficient if it has appeared in published history.
