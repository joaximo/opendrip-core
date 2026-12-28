# Security policy

OpenDrip holds exchange API keys and places real orders, so please report security problems privately.

**[Report a vulnerability](https://github.com/joaximo/opendrip-core/security/advisories/new)**. Don't open a public issue for it.

Say which version you use, how to reproduce the problem and what it allows. Never include real API keys. If you think a key has leaked, revoke it on the exchange first.

A way to make OpenDrip buy twice, buy more than configured, or place an order in dry-run mode counts as a security problem.

## Supported versions

Only the latest release gets fixes.

## Protecting yourself

- Create API keys that can only trade spot. Never allow withdrawals.
- Limit the keys to your server's IP address if your exchange supports it.
- Never commit or share `config.json` or `.env`.
