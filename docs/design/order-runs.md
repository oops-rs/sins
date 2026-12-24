# Standing-order runs: one dispatch and one completion per run

Status: design for review, second revision. Nothing in `src/` has changed. Baseline `main@704c614` (0.6.2).

Revised after review (thread 442, seq 454): a refusal by the writer no longer counts as proof that nothing was written, staged events are appended as the server and not with a caller's bearer, and there is a rule for an order that changed before its events reached the log. See [Settling](#settling).

## Conclusion

A standing order writes a run to the committee log and then stores the order's state in the registry, as two writes. A failure, a lost reply or a caller that goes away between them makes the next tick, delivery or Run-Now repeat the run under a new id. Ten ignored tests in [`tests/secretary/order_runs.rs`](../../tests/secretary/order_runs.rs) show this on the memory and SQLite stores. Two more in that file pass today and pin behaviour that the design relies on.

Recommendation: store the decision first. The order's registry entry gets one optional field, `staged`, which holds the events that a state change has decided, each with its final id. The engine saves the entry, appends those events, and saves again to clear the field. Whoever next holds the order's gate appends them again with the same ids, and the log already ignores a second append of a known id. The change stays in `src/engine/hub/orders.rs`. It needs no new event, no change to the log format, no new store method and no change in Senate.

The log then holds one dispatch per decided run and at most one completion note per run. Carrying a run out stays at-least-once in the places listed under [Limits](#limits).

## What happens today

Checked in the code and by the tests.

- `dispatch` appends the event and only then sets `Runtime.active` in memory (`orders.rs:429`). The caller saves later (`:731`, `:877`, `:1211`). `finish` appends the completion note (`:550`), may dispatch a follow-up, and the caller saves after that (`:670`, `:944`).
- Every dispatch draws a new event id, so a repeat is a second event. `LogStore::append` treats a known `(committee, id)` as a duplicate and stores nothing, which today protects nothing here.
- A reply can be lost after the event is stored. The call to the committee's writer also gives up after 30 s while the append may still land. The engine treats both as "not written".
- `save` finishes on its own task, so a caller that goes away during the save is covered. A caller that goes away during the append is not: the event lands, nothing is saved, and the gate is free while the append is still queued.
- A silent clear completion writes no event. The log alone cannot tell a run in flight from one that ended silently.
- The server gives a run up after 6 hours (`RUN_TIMEOUT`, `:53`), not 2. The 2 hours are Senate's own limit for a run's session (`order_runner.rs`).

### Where it can be cut

"Cut" means that the events are in the log, or may be, and the save after them did not happen: a failed or lost registry write, a lost append reply, a writer timeout, a dropped caller or a process exit. A scheduled tick looks again every 15 seconds, so a fault that lasts repeats the damage on each look.

| Entry | Cut after | Result | Kind |
| --- | --- | --- | --- |
| tick, schedule due | dispatch | The same tick is due at the next look and is dispatched again. An advisory run asks the chair twice. A worktree run leaves a first dispatch that no machine can claim. | runs twice (advisory), recorded twice (worktree) |
| tick, timeout | failure note | The run stays in flight. Each look adds another failure note. | recorded twice or more |
| tick, timeout | follow-up dispatch | As above, and each look dispatches another follow-up. | runs twice or more |
| tick, waiting intake | dispatch | Same as a due tick. | runs twice |
| intake | dispatch | The run carries the matter, but the registry has neither the delivery, the matter nor the run. A repeated delivery is taken as new and sets off a second run. With no repeat, the matter is gone from the pool, and for a worktree order no machine ever runs it. | runs twice, or lost |
| run_now | dispatch | The person gets an error. Asking again dispatches a second run. The first can never be completed (409). | runs twice |
| complete | note | The run stays in flight. A repeated report adds a second note, and a commit it names is counted twice by the action fold. With no repeat, the order is blocked until the timeout adds a `failed` note to a run that the log says ended. Its matters stay pending and a later run carries them again. | recorded twice, wrong outcome |
| complete | follow-up dispatch | As above, and a repeated report dispatches a second follow-up. | runs twice |
| complete, silent | (no event) | Only the save can fail. A repeat works. With no repeat, the run fails at the timeout. | lost completion |
| claim | (no event) | A failed save claims nothing. A save that is stored with its reply lost leaves the run claimed by a machine that never learnt of it. No later claim returns it, and it fails at the timeout. Senate's runner gives a claim 10 seconds. | lost run |

`dismiss` and an intake that only queues make one registry write and cannot be cut.

## Options

| Option | Result |
| --- | --- |
| **A. Stage in the registry, then append** (recommended) | One registry write decides the whole change. The appends repeat safely because their ids are stored. Works on every store. Costs a second registry write for a change that writes events. |
| B. Rebuild the state from the log | Not enough. The log has no silent completions, no matter generations, no claims and no next tick. An append with an unknown result can land after the rebuild, so ids must be fixed anyway. It needs a scan per order and new events to fill the gaps. |
| C. One transaction for the event and the registry | Possible in the memory store and SQLite, where both share a lock or a database. `append_bound` does this for keys that are only ever inserted, and the order's state is overwritten. It needs a new `LogStore` method that takes up to two events and a put, and a new writer message, because appends must pass the committee writer. Custom stores cannot be required to have it, so the two-write path stays as well. A lost reply still needs a retry by id. |
| D. Derive the run's id from the registry state | No extra write: a repeat computes the same id. Rejected. Ids match forever, so a counter that an older version drops and restarts would match old runs and silently dispatch nothing. The change also stays split, and the registry would have to read back the stored event and adopt it. |

A is the simplest because it relies on two things every store already does and the conformance suite already tests: one registry write is atomic, and an append with a known id stores nothing. One mechanism covers dispatch, completion, follow-up, timeout and lost replies. Recovery replays stored events. It reads the log only to look one event up by its id, in the two cases under [Settling](#settling).

## Design

```text
gate
settle   what an earlier change left staged, as the server
decide   Writes nothing. Compute the next state and its events, with new ids, into runtime.staged.
admit    the caller's bearer, checked last (`auth::admit`). Refused: nothing is stored.
save 1   The change is decided.
settle   Append each staged event, as the server. The id is the same on every attempt.
save 2   Move the staged run to `active`, clear `staged`.
answer
```

```rust
struct Staged {
    /// In append order: a completion note, a dispatch, or both.
    events: Vec<NewEvent>,
    /// The run that the staged dispatch starts. `run_seq` and `started_at`
    /// come from the stored dispatch.
    run: Option<ActiveRun>,
}
```

- **The old fields never claim what the log may not hold.** `active` is set at save 2. For a completion, save 1 already clears `active`, drops the handled matters and sets `last_outcome`. For intake, save 1 holds the matter and the delivery. For a tick, save 1 holds the next tick.
- **Settle first.** Every path that takes the gate settles a staged entry before it reads anything else: tick, intake, run_now, complete, dismiss and claim.
- **Errors.** An error before save 1 means nothing happened. An error after it means the change is decided and not yet confirmed. The same call repeated gives the answers under [API and callers](#api-and-callers).

### Whose credentials

`commit_server` passes the caller's bearer to the writer (`Proof::current()` in `commit_scoped`, `hub.rs:2561`), and the writer answers a lapsed bearer with the same `HubError::Rejected` as any other refusal. Today that is the caller's last check, made when its dispatch is appended. With save 1 ahead of the append it has to move, and a replay must not carry anyone's bearer. `src/engine/auth.rs` has both pieces.

- **`auth::admit` before save 1.** It checks the current bearer against the roster of now and does nothing when there is none: a tick, a local identity, or an intake, whose order token `authorize` checked on entry as it does today. A refused caller leaves no staged entry and no event.
- **`auth::consequence` around every settle.** It runs the appends in a scope without a bearer, which is what it is for: "a server-owned consequence of an already admitted, durable operation". Save 1 is that operation. A caller whose bearer lapses after save 1, or a later caller with a lapsed bearer, cannot get a decided event refused. The later caller's own change is still refused at its own `admit`.

Paths that write only the registry (`claim`, `dismiss`, a silent `complete`, an intake that only queues) have no last check today. I read this in the code and did not reproduce it. With `admit` before save 1 they get the same check as the rest.

### Settling

Under the gate and as the server, for each staged event in order.

1. **A completion note** is appended. It has a thread, which an archived committee still accepts, and it does not depend on the order's state.
2. **A dispatch** is appended if the order may still start it: the order is `Active`, or the run is a person's Run-Now and the order is not `Revoked`. These are the conditions each trigger has today. A changed revision does not matter. The run goes out as decided and carries the revision it was decided under, as a run dispatched a moment before an amendment does today.
3. **A dispatch whose order may no longer start it** is not appended. The engine asks the committee's writer one question (`ServerHub::is_archived` will do) and then looks the event up with `LogStore::get_by_id`.
4. **Result of an append.**
   - Stored, or already stored: done.
   - `HubError::Rejected`: the writer refused it this time, for example because the committee was archived since. That says nothing about an earlier attempt, which the writer checks for only in the store, after its own rules. Look the event up by id.
   - Any other error: unknown. The entry stays staged and the next holder of the gate, at the latest the next tick, tries again.
5. **After a lookup.**
   - Found: the event counts as appended. A dispatch becomes the run in flight even though its order is now paused or revoked or its committee archived. That is how a run dispatched a moment before the change is treated today, and the timeout still ends it.
   - Not found: the event is dropped. A dropped dispatch starts no run. Its matters and deliveries were stored at save 1 and stay pending, so a repeated delivery is still a duplicate and a later run carries the matters. A dropped scheduled dispatch puts `next_tick` back to the tick it was for, which its trigger names. The tick is then still due when the order is resumed or the committee unarchived, and runs once, as a tick missed during a pause does today (`a_tick_missed_while_paused_runs_once_on_resume`).

The lookup is exact. It follows a round trip through the committee's writer made under the gate: the refused append, or the question in step 3. The writer handles its mailbox in order, so an earlier attempt left by a caller that went away or timed out has been handled by then, and no one else can append the event without the gate. This relies on a committee having one writer at a time, which the engine lease provides.

**No deciding into a refusal.** An active order on an archived committee would otherwise decide, be refused and drop the same dispatch every 15 seconds, with two registry writes each time. So a decision that would dispatch asks first whether the committee is archived and, if it is, refuses as the writer does today: a tick logs a warning and stores nothing, and Run-Now and intake return the writer's error. Step 4 then only meets a refusal when the committee was archived between the decision and the append, or before a replay.

**Age alone drops nothing.** Nobody can pause or revoke an order while the server is down, so a dispatch staged before a long stop goes out when the server starts if its order is still active. A stop already produces one late tick today, and the next due tick joins the run in flight.

**An order the fold does not know.** `tick_one` returns at once today when `order()` is `None`. Orders never leave the fold (a revoked one stays, as `Revoked`), and the tick takes its names from the fold, so this is only a guard. It moves after settling: an unknown order may not start a run, so notes are appended and a dispatch is kept if the log has it and dropped if not. `claim` does the same before it skips such an entry.

### After a restart

Checked in the code and with a test that passes today on both stores, `a_restart_looks_at_the_orders_without_being_asked`.

- `start_writers` (`hub.rs:1693`) starts a writer at launch for every committee that has events. Conference streams are left out.
- Each writer marks its committee for the order scheduler in `pre_start` when its log is not empty (`committee.rs:2584`).
- The scheduler starts right after and takes every marked committee in its first pass. A staged entry is settled there, with no call to prompt it.
- A writer that stops later is started again only on demand. That does not delay anything here: a committee with orders stays in the scheduler's set and is looked at every 15 seconds.

## Storage

- One new optional field, `Runtime.staged`, omitted when empty. No new key, no schema change, no migration.
- **Old data.** Entries without the field read as before. A run in flight during the upgrade stays in `active` and completes normally. Damage from before the upgrade is not repaired: an orphan dispatch stays in the log, and a run whose note was written and whose state was not saved still fails at its timeout.
- **0.6.2 and earlier reading new data.** `Runtime` ignores unknown fields when it reads and writes back only the fields it knows. A settled entry is the same for both versions. An entry that is still staged, which needs a crash or a failing log just before the downgrade, looks to the old version like the state before the dispatch, so it behaves as it does today: it may dispatch again or skip that tick, and a staged note is never written. Its first save removes the field.
- **Downgrade, then upgrade.** If the old version saved the entry, the field is gone and nothing is replayed. If it never touched the entry, the field is intact and still exact, and the new version settles it. Starting the new version once before a downgrade settles everything.
- If the optional answer to `complete` below is taken, it adds a second optional field with the same behaviour.

## API and callers

No request, response or error code changes for the fix itself.

| Call repeated after an error | Answer |
| --- | --- |
| `run_now` | 409 "has a run in flight (seq N)", which names the run it started, or a new run if nothing was decided. Same as a second Run-Now today. |
| `intake` | 200 with `duplicate: true` if the delivery was stored, else 201. `run_seq` is absent on a duplicate, as today. |
| `complete` | 409 "not in flight" once the run has ended, as today. Optional: remember the last ended run and its answer, and return 200 with the same body. |
| `claim` | Unchanged. See decision 3. |

**Senate** (read at `b60b4a84`, pinned to `sins =0.6.1`) needs no code change. Its runner already treats 404 and 409 from `complete` as "done" (`reap_order_runs`), `settle_advisory_run` ignores 409, and Run-Now errors go to the person. It gets the fix by moving its pin. It only needs a change if claims become repeatable.

## Limits

These stay at-least-once or at-most-once.

1. **Carrying out a run.** The log holds one dispatch. Delivering it to the chair's agent, and a runner's session, belong to the consumer. A claimed run is handed out once.
2. **Matters.** A matter that changed during its run, was not handled, or was carried by a failed run is carried again.
3. **Deliveries.** The last 2,000 delivery ids per order are remembered. An older one repeated is taken as new.
4. **Timeout.** A report that arrives after the 6 hour timeout loses to it. A silent completion that was never stored is unknown to the server.
5. **An error is not "nothing happened".** After save 1 the run is dispatched within a tick even if the caller saw an error, unless its order was stopped or its committee archived before the dispatch reached the log.
6. **Downgrade with a staged entry**, and damage from before the upgrade, as above.
7. **Schedule.** A missed stretch counts as one tick, as today.
8. **One writer per committee.** The lookup by id is exact only while one server holds the log.

## Acceptance tests

Written, ignored, each failing on 0.6.2 on both stores. `claim` waits for decision 3.

| Test | On 0.6.2 |
| --- | --- |
| `a_run_cut_off_after_its_dispatch_is_not_dispatched_again` (restart) | 2 dispatches |
| `a_dispatch_with_a_lost_reply_is_not_dispatched_again` | 2 dispatches |
| `a_dispatch_whose_caller_went_away_is_not_dispatched_again` | 2 dispatches |
| `a_dispatch_stored_before_its_committee_was_archived_stays_in_flight` | 1 dispatch, no run in flight |
| `a_dispatch_stored_before_its_order_was_stopped_stays_in_flight` (pause, revoke) | 1 dispatch, no run in flight |
| `a_due_tick_is_dispatched_once` | 2 dispatches |
| `a_delivery_repeated_after_an_error_sets_off_one_run` | 2 dispatches |
| `a_completion_cut_off_after_its_note_is_recorded_once` | 2 notes |
| `a_run_that_the_log_says_ended_is_not_timed_out` | `finding`, then `failed` |
| `a_claim_with_a_lost_reply_can_be_made_again` | the run is never handed out |

The archived test also shows that the writer refuses an order's dispatch on an archived committee: the second Run-Now adds nothing to the log. It would fail under the first revision of this design, which dropped the staged dispatch on that refusal.

To add with the implementation.

| Test | Can it fail on 0.6.2? |
| --- | --- |
| Fault matrix: each operation (tick due, tick timeout, waiting intake, intake, run_now, complete with a note, silent, and with a follow-up), each store write in turn, failed or with its reply lost, followed by a repeat, a restart, or a restart and a tick. One dispatch per decision, at most one completion per run, the run in flight is a dispatched and unfinished one, every acknowledged delivery is pending or was carried. | Yes |
| A completion with a matter waiting, cut and repeated: one follow-up. | Yes |
| After a cut and a restart with no call at all, the registry's run in flight is the one the log dispatched. | Yes |
| A staged dispatch that never reached the log, then the committee is archived: the stage is cleared, no run starts, the matter and the delivery stay, a repeated delivery is a duplicate. | No. It needs a staged entry. |
| The same with the order paused or revoked. A Run-Now staged on a paused order still goes out. A staged completion note of a stopped order is still written. A scheduled dispatch dropped for a pause runs once on resume. | No. It needs a staged entry. |
| An active order with a due tick on an archived committee stores nothing while it waits. | No. It stores nothing today either. A guard against the new decide-and-drop loop. |
| A caller with a lapsed bearer arrives at a staged entry: the staged event is appended and the caller is refused. | No. It needs a replay. |
| A bearer that lapses before save 1 leaves no staged entry and no event. | For `run_now`, no: the writer refuses it today. For `claim`, `dismiss` and a silent `complete` it should, by my reading of the code, which I did not reproduce. |
| A 0.6.2 entry with a run in flight completes. A staged entry parses under 0.6.2 in the version comparison. | No. Guards for unchanged and new state. |

The bearer tests need a verifier that can revoke, as `tests/embedded.rs` has, and an order call made under a bearer (`host::ops::identify` inside `host::auth::request`).

## Implementation

1. `orders.rs`: add `Staged`, split `dispatch` and `finish` into a decision that writes nothing and `settle`, call `auth::admit` before save 1, and settle at every gated entry inside `auth::consequence`. About 300 changed lines.
2. Enable the nine tests and add the rest of the list. About 400 lines in `tests/`.
3. Optional and separate: the repeatable `complete` answer, and repeatable claims (`api`, `ops`, and Senate's runner).
4. Changelog and a note on downgrade in `docs/compatibility.md`.

## Decisions for Wendell

1. Go ahead with option A?
2. Should a repeated `complete` return 200 with the first answer (one more optional registry field), or stay 409?
3. A claim whose reply is lost: leave it, so the run fails at 6 hours, or let a machine list the runs it holds (`ClaimOrderRunRequest.holding`) so the server hands back one it does not list? The second needs a change in Senate's runner to take effect. I recommend it as a follow-up after the fix.
4. Accept that an entry staged at the moment of a downgrade behaves as 0.6.2 does today, and that earlier damage is not repaired?
