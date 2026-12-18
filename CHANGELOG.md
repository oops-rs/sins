# Changelog

## Unreleased

- Batch mandate status reads in the built-in stores. Custom stores can opt into the same optimization by overriding `LogStore::registry_slots`. Existing keys, limits and receipts are unchanged.

- Configure the service run ceiling separately from human Chair delegation via `Charter::service_run_limit` or the top-level `service_run_limit` setting. Existing configurations keep their previous limits. Rust struct literals for the kernel's `ServerConfig` need `service_run_limit: None` for legacy behavior.

- Seat-grant triage now includes the exact matches in `seat_grants`. New receivers use these records when checking an agent against the current grants. Older notes still use their original English or Chinese reason. Keep the old reason format while supporting older clients.
- Rust source compatibility: callers constructing `TriagePayload` literals must add `seat_grants: None` for ordinary verdicts. Use `seat_grant_triage` for deterministic grant matches. This change requires a coordinated dependency update before publication.
- Service dispatch, execution, proxy checks and root/relay triage share internal checks. Grant lifetimes, budgets and the points where authority is rechecked are unchanged.

## 0.2.0 (2026-12-18)

- Identify a running organization with `Senate::id` or `Client::senate_id`. The ID conveys no authority.
- Enable `rpc` for negotiated task submission, receipt recovery and status reads. The host supplies transport and authenticates peers.
- Enable `federation` for GreatSeal credentials, key rotation and bilateral treaties. Sign requests through a locally pinned `TreatyRef`. The host retains the private keys.

### Migrating from 0.1.0

Keep the existing feature selection for local use. Test the upgrade on a copy of the complete store with the former owner stopped. The first engine startup on an existing built-in SQLite log records an organization ID in the registry. The schema, epoch and committee sequences stay unchanged.

Custom stores default to session-local identity and no task exchange. Before opting in, check the [identity requirements](docs/federation.md) and [atomic receipt contract](docs/rpc.md). A 0.1.0 peer has no built-in dispatcher. Require a matching offer before sending work.

## 0.1.0

First public version of the SINS coordination kernel.

- Convene a Senate with a human or service Speaker and independently owned agents.
- Use authenticated typed operations, committee subscriptions and replayable task receipts.
- Bound autonomous execution and delegation with scoped mandates, budgets and revocation.
- Select volatile memory or SQLite persistence. Add transport hosting explicitly.

Requires Rust 1.95. See the [architecture guide](docs/architecture.md) for trust boundaries and the [examples](verification/standalone) for a minimal consumer.
