# S8.6.3 Personal authorization lifecycle review

Subject: SINS v0.4.0, a823f36. Line numbers refer to that commit, and the findings describe it. Tests: [tests/s86_lifecycle.rs](../../tests/s86_lifecycle.rs). The review itself changed no source.

**Status in the candidate:** 1e56cec fixes the SetChair defect and its test now runs. ef925c2 adds the two missing registry prefixes.

## Conclusions

1. **There is one defect.** When a chair event commits but its reply is lost, the committee writer stays on the old Chair. Old roots keep their permits and new roots under the old Chair are still admitted. This is the state at a823f36. The candidate fixes it in 1e56cec.
2. **Revocation needs no new upstream notice or serialization API.** Any permit read that starts after a revocation returns gets `None`. The host must also use a lock of its own to order "read the permit and record the start" against "revoke". A host that only watches the Event Log cannot see a revocation.
3. **Issuance reads the Chair before it takes the gate. That is acceptable under 0.4.0 semantics.** Moving the read inside the gate would not stop a chair change, because chair changes never take the gate. Strict tenure binding must compare the tenure inside the writer.
4. There are four documentation gaps. No repeated read or write needs a change.

## Ordering

`personal_gate` is one process-wide read-write lock (`src/engine/seats.rs:26`).

|Operation|Lock|Held until|
|---|---|---|
|Issue, revoke|Write, `personal_api.rs:44,69`|The store write ends. It runs in its own task, so a cancelled caller cannot release the lock early|
|Appoint or dismiss a session|Write, `hub/secretary_work.rs:141`|Both the grant list and the team list are written|
|Admit a personal root or child|Read, `actors/committee.rs:1978`|The event and its usage note are committed|
|Read a permit|Read, `actors/committee.rs:564`|The permit is computed|
|Change the Chair, ordinary messages|None|Not applicable|

An admission and a revocation therefore have two possible outcomes. Either the admission commits first and its permit then lapses, or the revocation comes first and the admission is refused with the log unchanged. Tests cover both directions for roots, children and permit reads, and the revocation-second direction for usage notes.

W1's `list_grants` (feat/s86-query, 1ac5f60) takes the read lock once and then only reads the store. It never calls a writer or takes the lock again, so it adds no deadlock. It does one team read plus one grant-list read per team member under the lock, which delays grant changes for that long. This was checked by reading the code.

**Constraint for W2:** never wait for a writer while holding the write lock. A writer handling a personal admission or a permit read waits for the read lock, so the two would block each other until the 30-second call timeout (`hub.rs:95`). This follows from the lock order and has no test.

## Findings

### Defect: a lost chair reply keeps the old tenure

SetChair uses `reply_or_log` (`actors/committee.rs:2119`). The other state-changing commands use `reply_change` (line 1731), which makes the writer rebuild from the log when a commit's outcome is uncertain.

The test `a_lost_chair_reply_must_not_keep_the_old_tenure_alive` stores the chair event and then returns an error. `GetChair` already names the new Chair, but (old permit, new root) is (true, true) and should be (false, false). This lasts until the writer is rebuilt or a later chair change succeeds.

SetChair should also use `reply_change`. With only that change in a scratch copy, this test and the existing personal suite passed. At a823f36 the test fails, so the review branch first carried it as `#[ignore]`. Commit 1e56cec makes this change in the candidate and enables the test.

**Search for the same problem elsewhere:**

- Issue, revoke and dismissal in `personal.rs` keep no copy in memory. Every call reads the store, so after a write that succeeds but returns an error, the next call sees the true state. Tests cover all three.
- A failed write that carries authorization metadata already rebuilds the writer (line 2100). Tests cover lost replies for roots and children.
- A lost reply for an ordinary message or a presence event can make the writer miss the implicit first-agent Chair. Issuance follows the log and admission follows the writer. When they disagree the request is refused, so no extra authority results. This was checked by reading the code.

### Conclusions with and without the fix

|Conclusion|Without the fix|With the fix|
|---|---|---|
|Permits lapse as soon as a revocation or dismissal returns|Holds|Holds|
|Old permits lapse after a chair change|Only if the call returned success or the writer has been rebuilt|Holds once the chair event commits|
|Rechecking the permit before starting is enough|For revocation, but not for a chair change with a lost reply|Holds|
|`ChairView.since` can support strict tenure binding|Unreliable, because it goes stale in the same way|Usable|

Without the fix, a host that gets a 5xx from `PutChair` should stop dispatching and starting work in that committee. It should then read `GetChair`, because every retry is a new appointment and could override a later one. If the intended Chair is still wanted, repeat the change until it succeeds, or restart the engine.

### Documentation gaps

1. **Retrying an issue.** `personal_api.rs:23` says a retry with the same ID and terms is safe. If the ID was reserved but the terms were never written, every retry returns 400, with the same error as different terms or a revoked grant. `docs/architecture.md` says such a reservation is inert, but the API comment does not. Suggested text: after a 5xx, retry once with the same ID. On a 400, check that the ID was not used for other terms that are still wanted. Then revoke that ID and issue a new one.
2. **A refused dispatch does not prove that nothing was written.** If a root commits, its reply is lost and the grant is then revoked, a retry returns 403 while the root is in the log. A 503 can also be a timeout with the original call still queued, so a log read made straight away can be too early. Let calls in flight finish first. After that, the log is the authority.
3. **Revocation writes no event.** The documentation asks for a fresh permit before work. It does not say that a revocation is invisible in the log, or that the host owns the gap between reading the permit and starting.
4. **Power loss.** SQLite runs in WAL mode with `synchronous=NORMAL` (`storage/sqlite.rs:545`). According to the SQLite documentation, committed data survives a process crash, but an operating system crash or power loss can lose recent commits. Those can include a revocation that already returned success. The host should store its intent to revoke and revoke again after an unclean restart. Repeating a revocation is safe. This was not tested.

### Acceptable

- **A chair change can land in the middle of an issue.** The grant is stored but cannot be used until the named Chair returns, exactly as if it had been issued first. If the chair change finishes first, the issue returns 403.
- **Reserving the ID and writing the terms are two writes.** The reservation comes first, so an interruption leaves only an inert ID. Other grants for the same session are unaffected. Memory and SQLite behave the same after a restart. The SQLite test runs with the engine lease held and released normally.
- **Dismissal removes grants before membership.** An interruption can only reduce authority.
- **The lock is global.** One slow grant write delays personal admissions, child delegation and permit reads in every committee. A waiting writer handles no other messages. Grant changes are rare, so splitting the lock is not worthwhile now.
- **`registry::is_privileged` omits `personal-id:` and `personal-grants:`** (`registry.rs:83`). This is not exploitable in a normal build:
  - The check guards only the generic `ServerHub::put_registry`. Its one production caller is `Admin::save_checkpoint`, which first accepts only five unrelated key prefixes (`admin.rs:742`). Other production writes go directly to the store under keys with their own fixed prefixes.
  - A probe with the `assembly` feature was refused for both prefixes, for writes and for reads.
  - With the `fixture` feature, `fixture_put_registry` accepted both prefixes but refused `secretary-team:`. That feature is for internal tests, and the call needs an `Admin` handle, which only the program that starts the engine can obtain.
  - The list still contradicts its own comment, which says these records are written only through checked operations. Adding the two prefixes is a cheap safeguard against a future caller. The candidate does so in ef925c2.

## Storage operations

Counts per call, measured on the memory store.

|Call|Reservation reads|Grant list reads|Team reads|Registry writes|Append calls|Thread reads|
|---|---|---|---|---|---|---|
|Issue|1|1|1|2|0|0|
|Repeat issue|1|1|1|0|0|0|
|Dispatch|1|2|1|0|1|0|
|Repeat dispatch|1|2|1|0|1|1|
|Root permit|1|1|1|0|0|1|
|Delegate a child|1|1|1|0|2|2|
|Child permit|1|1|1|0|0|1|
|Repeat appointment|0|0|1|1|0|0|
|Revoke|1|1|0|1|0|0|
|Repeat revoke|1|1|0|0|0|0|

- Dispatch reads the grant list twice. The first read only finds the committee. The second is the writer's own check under the lock and must stay.
- The store recognizes a repeated dispatch as a duplicate and adds no event.
- The only redundant write is a repeated appointment, which rewrites the same team list. It is rare and harmless, so no change is recommended.

## Keeping work from starting after revocation

The log is identical before and after a revocation. A cached permit still passes `allows`, which compares only the event, the identities and the expiry. A host that relies on either one can start revoked work.

A host pattern that works:

```text
Start:  take the host read lock  → ReadDelegation → allows → record the start → release
Revoke: take the host write lock → revoke_grant → read the list of started work → release
```

The test `a_host_start_gate_leaves_nothing_to_start_after_revocation` fixes both orders. If the revocation comes first, the task does not start. If the start comes first, the revocation waits until it is recorded and then gets the complete list of started work. Queued tasks do not start.

Conditions:

- Dismissing a session also ends its grants, so it should take the same host lock.
- The start must be recorded in the process that holds the lock. If another process does the work, the handover counts as the start.
- If a revocation returns an error, its outcome is unknown. Keep work stopped and retry.
- External effects that have already begun cannot be recalled. The host must reconcile them.

If Senate wants its interface to update promptly, it can send its own notice after a successful revocation, since it makes that call itself. The notice is for display only and does not replace the permit check.

## Limits of the guarantees

|Operation|Atomic unit|Retry|
|---|---|---|
|Issue|Two writes, effective once the terms are written|Same ID and terms may be retried. Fails permanently if only the reservation was written|
|Revoke|One write|Always safe|
|Dispatch|One event|The same slot and text return the original root and use no extra slot. Different text returns 409. Returns 403 once the authority has lapsed|
|Delegate a child|The child and its usage note are separate writes|The same command ID returns the original child and adds a missing note|
|Dismiss|Grants first, then the team list|Safe|
|Change the Chair|One event|Every retry is a new event. See the defect above|

## Verification

```sh
cargo fmt --check
nice -n 10 cargo clippy -j 6 --locked --all-targets --all-features -- -D warnings
nice -n 10 cargo test -j 6 --locked --features host --test s86_lifecycle --test personal
nice -n 10 cargo test -j 6 --locked --manifest-path verification/personal/Cargo.toml --all-targets
```

|Source|s86_lifecycle|
|---|---|
|a823f36|14 passed, 1 failed. The failure is the SetChair defect|
|Candidate afea730 with the updated test file (the afea730 tree itself has 13 tests)|15 passed, 0 failed, 0 ignored. 20 of 20 repeated runs passed|

On the candidate, personal passes 5/5 and fmt and clippy are clean. verification/personal passed 3/3 on the review branch and was not repeated for this update.

Each protection was broken in turn in a scratch copy of afea730 to confirm that the tests notice:

|Change|Failing tests|
|---|---|
|Admission does not take the read lock|3|
|Permit reads do not take the read lock|1|
|The caller holds the lock instead of the write task|1|
|Terms are written before the ID is reserved|3|

The race tests use a memory store wrapper that pauses or fails a named operation. The SQLite tests open the plain store, so the engine takes its lease, and a trigger aborts the chosen write. They also check that a second handle cannot take the log until shutdown. An earlier version wrapped SQLite and ran without the lease, which the independent review caught. No test uses sleeps or timers. The registry probe also ran in a scratch copy and is not committed.

## Not verified

- SQLite disk errors, killed processes and power loss. On SQLite the only injected fault is a trigger that aborts one statement. A write that commits and then reports an error was simulated only in memory.
- Concurrent ordering on SQLite. The race tests use the memory store. SQLite covers log ownership and a restart after an interrupted reservation.
- Senate's real execution path. The host pattern was tested only with the minimal host in the tests.
- Consistency between the registry and the in-memory roster when ownership changes, which was out of scope.
- Performance. This review counts operations only. W4 measures time.
