# Conference creation under interruption

This standalone test consumer uses only public SINS APIs. The minimum
feature for `engine::host::ops::conference` is `host`, which pulls in SQLite
even for the memory cases. There is no listener. All people, streams, rooms
and stores are synthetic.

## v0.4.0 control

Run from this directory with the path dependency at `a823f36`.

```sh
cargo fmt --check
nice -n 10 cargo test --locked -j 8 -- --nocapture --test-threads=1
nice -n 10 cargo clippy --locked -j 8 --all-targets -- -D warnings
```

O deliberately calls plain create. A passing O test reproduces the
baseline, including its failures. A separate compile-fail test checks that
the keyed operation cannot be imported. No keyed caller retries through
plain create. A transport's 404/405 response is outside this library.

## Can a host implement the contract?

Each control below made **two complete rooms** on both stores. Even if
the host serializes its own callers and identifies an incomplete room,
v0.4.0 exposes no operation that resumes its opening and pending invites.

| Test | Observation |
| --- | --- |
| `intent` | An exclusive registry reservation contains the identical pending request before dispatch and after a lost reply. Stopping leaves the first case unfinished. Dispatching again duplicates the second. |
| `linked_threads` | Two rooms with identical links are accepted. Bob sees both, and Beta's invites contain Alpha's link. A key encoded there would be visible to recipients. |
| `topic_lookup` | A barrier forces both lookups to finish before either create. Each sees no match. Both rooms then match. |
| `event_ids` | Repeating an ordinary note with its original ID is a duplicate. Repeating create gives the Alpha invites distinct IDs. The caller cannot set the generated IDs. |
| `unknown_key_field` | Deserializing a body with an extra key yields exactly the original request. An optional field cannot signal unsupported operation. |

## How to read the matrix

Each triple is one saved room's counts for **opening, Alpha invite, Beta
invite**. The probe scans the room registry and the underlying event streams,
including rooms without a stream. It checks the target committee and rejects
orphan events. All test rooms begin in the convening state. The chair and
privacy cases also inspect destination or authority.

The probe retains the SQLite engine lease for one launch. It can return an
error *after* a selected durable write, pause its acknowledgement, or exit
the child process there. The restart test does the latter at all three
boundaries, reopens each temporary SQLite file in the parent and checks the
stored state before retry. The 16-call case pauses the first room save and
polls all 15 other calls before releasing the winner. No race uses sleeps.

`tests/matrix/v040.json` contains a synthetic registry value and three events
captured from the public store after plain create at `a823f36`. The legacy
test loads them before host launch, preserving event IDs and allowing the
store to assign new sequences and timestamps. It checks list/get and zero
writes. This exercises record compatibility within a fresh database.

## Comparing revisions

With the dependency cache populated, run the following from this directory.
Each command copies the SDK sources from the requested Git revision and the
consumer from this checkout. The two modes keep separate build directories.
The reported error E0432 in the original doctest is expected.

```sh
bash compare.sh original a823f36cda5f03aa4a8cdc9c58c0ad8c4970c3d7
bash compare.sh keyed HEAD
```

The keyed tests also call `settle_invites`, so they need a revision that has
it. Plain create appears in the keyed build only in `settle_late_seat`, to
make an unkeyed room to settle.

On aarch64-apple-darwin with Rust 1.100.1, O passed 27 integration tests
and the compile-fail doctest. The keyed candidate passed 25 integration
tests. Both passed Clippy with warnings denied. O has five extra ablations.
The candidate has three extra checks for key scope, private contexts and
late seats.

A plus separates rooms. Every case runs on both memory and SQLite except
the process restarts (SQLite) and the missing operation (compile time).
The four read cases use separate rooms so one read cannot mask the effects
of the next.

| Case | O after retry or operation | Observed keyed result |
| --- | --- | --- |
| Interrupted after save | 000 + 111 | 111 in the original room |
| Interrupted after opening | 100 + 111 | 111 in the original room |
| Interrupted after Alpha invite | 110 + 111 | 111 in the original room |
| Process exit at each of those points | Same three outcomes as above | Same three repairs as above |
| Lost successful reply | 111 + 111 | 111 with unchanged deadline |
| 16 overlapping calls | 16 × 111 | 111, one created and 15 replayed |
| Six changed inputs | 7 × 111 | 111, six redacted conflicts |
| Trimmed topic and repeated target | 111 + 111 | 111, replayed |
| Change Beta chair during Alpha invite | 111 to former chair | 111 to current chair |
| Change requested inside Beta append | 111 before chair change | 111, no repeat for successor |
| Offline Beta agent, connect and retry without reading | 110 + 111 | 111 in the original room |
| Initially private seat or origin | Zero rooms, 403 | Zero rooms, 403 |
| Beta becomes private during Alpha invite | 111 | 110, Beta `not_sent` |
| Beta becomes private before retry | 110, 403 | 110, replayed with Beta `not_sent` |
| Origin becomes private before retry | 110, 403 | 110, 403 |
| Stranger retries as Alice's agent | 110, 403 | 110, redacted 403 |
| Adjourn after interrupted Alpha invite, then retry | 110 + 111 | 110, still closed |
| Participant get/list, stranger get/list after connection | 111, even on 403 or empty list | 110, zero writes |
| Legacy record and events | 111 | 111, zero writes |
| Key, origin, session and other person with own session | No keyed API | Five independent rooms, each 111, stable on retry |
| Private caller with public origin, private origin with no caller | No keyed API | 110, redacted 403, zero writes |
| Late seat in a keyed and an unkeyed room, `settle_invites` before and after it connects, then again | No such call | 110 + 110, then 111 + 111, zero writes on the repeat and for a stranger |
| Old SDK | Missing import, zero calls | No fallback |

The changed inputs vary topic, profile, seat order, linked threads, SLA,
and an absolute deadline equal to the first call's computed deadline.
The chair cases distinguish a change **committed before** Beta's invite
from a change **requested while** Beta's writer is inside append. The
latter logs the invite first. Neither case establishes atomicity between
every eligibility check and admission to the writer.
