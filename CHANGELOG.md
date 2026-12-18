# Changelog

## 0.2.0 (unreleased)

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
