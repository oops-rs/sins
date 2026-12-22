# SINS 0.4.1 release assessment

Compared: 0.4.0 (`a823f36`, crates.io) and the candidate at `6c829cd`. `src/`, `Cargo.toml` and
`Cargo.lock` have not changed since `2df6db9`, where most runs below were made. Everything ran on
macOS 27.2 arm64 with rustc 1.100.1. This file authorizes no tag, push or publication.

**Recommendation: 0.4.1 is the right version. It is not ready to publish.** Nothing found needs
0.5.0. The open items are in [Release blockers](#release-blockers).

## Why a patch release

Cargo treats 0.4.x releases as compatible, so `sins = "0.4"` moves to 0.4.1 on `cargo update`.

| Change | Class | Reason |
| --- | --- | --- |
| `list_grants`, `issue_tenure_grant` | Additive | New functions behind `host`. No public type, trait, variant or field changed. |
| Reservation value of a tenure-bound grant | Additive and opt-in | Only `issue_tenure_grant` writes it. Default grants keep the 0.4.0 value. 0.4.0 refuses the new value and never reads it as a default grant. |
| Writer rebuild after an uncertain chair change | Fix, visible to callers | See below. Seat changes already did this in 0.4.0. |
| Registry guard for grant records | Internal | The guarded write is not public. Its rejection cannot reach a 0.4.0 consumer. |
| Features, dependencies, minimum Rust version | Unchanged | Only the version of `sins` changed in each lockfile that 0.4.0 had. |

`cargo-semver-checks` was not installed. The public API was compared through rustdoc JSON of the
published 0.4.0 archive and the candidate, for the default, `memory`, `embedded`, `host` and all
features. Nothing was removed. `VERSION` changed, and the two functions were added under `host` and
all features. Comparing in reverse reported both as removed. The futures of all five host functions
are `Send`. No public type gained `non_exhaustive` or `deny_unknown_fields`.

**The chair change.** A store fault made the chair event durable and lost its reply. Both versions
return 500 to the caller, so that error is not new. The rest differs:

| Observed after the fault | 0.4.0 | 0.4.1 |
| --- | --- | --- |
| Permit read queued behind the change | Old permit still valid | 503 |
| Dispatch queued behind the change | New root admitted under the old Chair | 503 |
| Permit read, then the same slot again | Old permit still valid, slot accepted | No permit, slot refused with 403 |

A caller that never handled 503 can now meet one here. 0.4.0 could already answer 503 when a writer
timed out or rebuilt after a seat change, though its documents did not say so. The alternative was
authority from an ended tenure. The effect on open event
streams was not measured.

**What would have needed 0.5.0:** a tenure field on `SecretaryGrant`, a changed default for
`issue_grant`, or a bound grant that 0.4.0 accepts as unbound. None of these is in the candidate.

## Compatibility matrix

### Shared SDK operations

`verification/compat/run.py`, SQLite, one process per step. Each cell is: row writes, column reads and
extends, row reads again. It covers tasks, cursors, receipts, a mandate and its withdrawal, and triage.

| Writer | 0.1.0 | 0.2.0 | 0.3.0 | 0.4.0 | 0.4.1 |
| --- | --- | --- | --- | --- | --- |
| 0.1.0 | pass | pass | pass | pass | pass |
| 0.2.0 | pass | pass | pass | pass | pass |
| 0.3.0 | pass | pass | pass | pass | pass |
| 0.4.0 | pass | pass | pass | pass | pass |
| 0.4.1 | pass | pass | pass | pass | pass |

### A 0.4.1 log that holds personal grants

`verification/tenure/older.py` and `downgrade.sh`. "Bound" is from `issue_tenure_grant`, "default" from
`issue_grant`.

| Opened with | Bound grant | Default grant | Rest of the log | Dismiss, then appoint again |
| --- | --- | --- | --- | --- |
| 0.1.0, 0.2.0, 0.3.0 | No permit, child refused (403) | No permit, child refused (403) | Readable, appends work | **Both kinds can be usable again after an upgrade within the same tenure** |
| 0.4.0 | Every use fails: 500, or 403 where another check refuses first | Works as before | Readable, appends work | Both kinds retired |
| 0.4.1 | Works inside its tenure | Works as before | Readable, appends work | Both kinds retired |

After any of these releases changed the Chair and changed it back, 0.4.1 refused the bound grant and
accepted a new dispatch under the default one.

### Consumers and task exchange

| Check | Result |
| --- | --- |
| 0.4.0's own consumers, sources unchanged, on the candidate archive | embedded 39, personal 3, standalone builds |
| `verification/exchange` with each of 0.1.0 to 0.4.0 as the intervening reader | 12 of 12 for each version |
| Loopback and ablation suites against the independent Python peer | 10 of 10, and 29 of its own tests |
| Tests with `rpc`, `log`, `federation,embedded` and all features | 374, 396, 478 and 535 passed, 1 ignored |

The ignored test runs inside `downgrade.sh`, where it passed.

## Package

- The archive packaged from this branch on `6c829cd` has 209 files. 0.4.0 has 204. The five additions
  are tests: `api_min`, `personal_query`, `s86_lifecycle`, `s9_term` and `tenure`. Nothing was removed.
- Changed files: five under `src/engine`, `CHANGELOG.md`, three under `docs`, the manifest, the lockfile
  and the VCS record. No verification file is packaged.
- `cargo tree` gives the same graph as `a823f36` for the default, `memory`, `embedded`, `host`,
  `assembly`, `rpc`, `federation`, `log` and all features, for this host and for all targets. The default
  and `memory` graphs contain no SQLite.
- `cargo publish --dry-run --locked` passes. With `--offline` it stops before packaging, because Cargo
  has to refresh the registry index first. `cargo package --offline` works.

## Release notes for 0.4.1

- **Tenure-bound grants.** `issue_tenure_grant` issues a personal Secretary grant that ends with the
  Chair's current tenure. It stays ended if the same Chair returns. The Chair must be explicitly appointed.
  The writer checks for a waiting caller after taking the personal gate and reading the epoch. Cancellation
  after that check can still leave a grant or an ID reservation.
- **Grant listing.** `list_grants` returns the calling person's registered, unexpired grants on current team sessions, including
  unused and exhausted ones and bound grants whose tenure is over. It authorizes nothing.
- **Fixed: authority after an uncertain chair change.** If an explicit chair appointment was stored but its reply was
  lost, the committee writer kept the old Chair until a restart or another chair change. Old permits
  stayed valid and new requests were admitted under that Chair. The writer now rebuilds from the log.
- Grants from `issue_grant`, their storage and the SQLite schema are unchanged.

## Migration from 0.4.0

1. Run `cargo update -p sins --precise 0.4.1`. No source, feature or database change is needed.
2. Allow for 503 from calls that wait behind an explicit chair appointment whose result is uncertain. Retry reads. Settle
   writes with their original ID, as for any unknown outcome.
3. Tenure binding is opt-in. An existing grant cannot be converted. Issue a new ID with
   `issue_tenure_grant` and revoke the old one.
4. Record in the host's own receipt which call issued a grant. The listing does not say.
5. Before the first bound grant, decide how far back a rollback may go. See below.

## Rollback

SQLite needs no reverse migration. Stop the engine before changing the version.

**To 0.4.0, planned:** while still on 0.4.1, revoke each bound grant with `revoke_grant`, then pin
`=0.4.0`. If none was ever issued, just pin the version.

**To 0.4.0, already done:** a bound grant is unusable there, and `revoke_grant` also answers 500. To
retire it, dismiss its session with `put_session`. That retires every grant the dismissing person holds on the session,
including default ones. Otherwise let it expire. A bound grant left alone is usable again after an
upgrade if its tenure still holds.

**To 0.3.0 or earlier:** revoke all personal grants first, of both kinds. These releases cannot retire
them. Reappointment can restore access after upgrade if the other conditions still hold. An ended
tenure stays ended. This risk also applies when rolling back from 0.4.0 to an earlier version with
default grants. Keep a compatible typed reader for existing personal requests. Revocation leaves
their history intact.

A rollback also brings back the chair-change defect. On 0.4.0, after a 5xx from a chair change, stop
dispatching in that committee, read the Chair, and restart the engine or repeat the change until it
succeeds.

## Release blockers

| # | Item | Status |
| --- | --- | --- |
| 1 | The final commit and the delivered archive match, with fresh checksums, bundle and conference manifest | **Open.** The delivered archive is from `fe84b60`. The chair repackages at the freeze. |
| 2 | Full contributor matrix on the final commit | **Open.** It passed at `10479db`, with the same `src/`. `tests/api_min.rs` is newer than that run. |
| 3 | Native Linux run | **Open, unverified.** No environment was available. |
| 4 | Native Windows run | **Open, unverified here.** Cross-compiling does not replace it. |
| 5 | Native macOS x86_64 run, which CI uses | **Open, unverified.** |
| 6 | Independent review of this round (R5) | **Open.** |
| 7 | `CHANGELOG.md` still says "candidate, not released" | **Open.** Set the date in the release commit, before the final package. |
| 8 | Conference sign-off by both sides on the same manifest | **Open.** |
| 9 | A person authorizes the merge, tag and publication | **Open.** Not granted by the current request. |
| 10 | Patch compatibility with 0.4.0 | Closed. No disqualifying change found. |
| 11 | Older releases never use a bound grant | Closed for 0.1.0 to 0.4.0 on macOS arm64. |

Not blocking: five README links point to the `v0.4.0` tag. They still resolve, and earlier releases
moved them in the release commit.

## Reproduce

Run from the repository root with the locked packages in Cargo's cache. SINS 0.3.0 was missing here and
was downloaded from crates.io with the documented fetch, checked against its pinned checksum.

```sh
python3 verification/compat/run.py --fetch --output /new/dir/compat
python3 verification/tenure/older.py /new/dir/older
verification/tenure/downgrade.sh
cargo publish --dry-run --locked
```

`verification/exchange/README.md` has the loop over published versions. The API comparison and the
chair-change fault were run from scratch copies and are not part of this repository.
