# Changelog

## 0.3.0 (2026-12-19)

- Deterministic seat triage records structured grant matches. Service dispatch, execution, secretary proxy and triage paths share internal checks.
- Hosts can set a per-policy service run ceiling independently of human Chair delegation.
- Built-in stores batch mandate status reads. Custom stores inherit the exact-read fallback and may override `LogStore::registry_slots` for efficiency.

### Migrating from 0.2.0

**Rust source changes.** Update struct literals and exhaustive patterns. For ordinary `TriagePayload` literals add `seat_grants: None`. For trusted seat decisions use `sins::seat_grant_triage` with the matched grants. For `sins::engine::ServerConfig` literals add `service_run_limit: None` to keep the old limits. The constructor already does this.

**Mixed versions.** No SQLite migration is required. Retain both `meta.triage.seat_grants` and the original English or Chinese reason. Older readers depend on the reason and may drop the structured field on reserialization. Forward raw metadata unchanged. New readers use legacy text for agent delivery only when the field is absent. See [seat-grant evidence](docs/architecture.md#seat-grant-evidence).

**Budget and rollback.** Without an override the ceiling remains `min(delegation.max_children, 8)`. Set `Charter::service_run_limit` once or supply the top-level runtime setting. Increasing the ceiling preserves bound terms and spent slots. Lowering it below a registered policy's `max_runs` prevents startup. Before rolling back, remove registrations that exceed the old ceiling or must remain disabled. Older hosts may ignore a restrictive new setting, including zero. See [service execution budgets](README.md#service-execution-budgets).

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
