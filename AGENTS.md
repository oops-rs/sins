# Working on SINS

- Trace the affected public call to its commit or read boundary. Preserve the distinction between identity, seat, office and authority, including on retries and after restart.
- Keep product defaults, UI, transport and provider integrations in consumers. Preserve the standalone SDK and its memory-only dependency graph.
- Keep committee history append-only. Exercise replay of older data when changing stored formats.
- Use temporary stores and synthetic identities. Never use a live agent, personal credentials or a production database.
- Follow [CONTRIBUTING.md](CONTRIBUTING.md). Report what changed, the comparison you ran and what remains unverified.
