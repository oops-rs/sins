# Standing-order runs: one dispatch and one completion per run

Status: design for review. Nothing in `src/` has changed. Baseline `main@704c614` (0.6.2).

## Conclusion

A standing order writes a run to the committee log and then stores the order's state in the registry, as two writes. A failure, a lost reply or a caller that goes away between them makes the next tick, delivery or Run-Now repeat the run under a new id. Eight tests in [`tests/secretary/order_runs.rs`](../../tests/secretary/order_runs.rs) show this on the memory and SQLite stores.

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

A is the simplest because it relies on two things every store already does and the conformance suite already tests: one registry write is atomic, and an append with a known id stores nothing. One mechanism covers dispatch, completion, follow-up, timeout and lost replies. Recovery replays stored events and never reads or interprets the log.

## Design

```text
decide   no I/O. Compute the next state and its events, with new ids, into runtime.staged.
save 1   The change is decided.
settle   Append each staged event. The id is the same on every attempt.
save 2   Move the staged run to `active`, clear `staged`.
```

```rust
struct Staged {
    /// In append order: a completion note, a dispatch, or both.
    events: Vec<NewEvent>,
    /// The run that the staged dispatch starts. `run_seq` is set when it is appended.
    run: Option<ActiveRun>,
}
```

- **The old fields never claim what the log may not hold.** `active` is set at save 2. For a completion, save 1 already clears `active`, drops the handled matters and sets `last_outcome`. For intake, save 1 holds the matter and the delivery. For a tick, save 1 holds the next tick.
- **Settle first.** Every path that takes the gate settles a staged entry before it reads anything else: tick, intake, run_now, complete, dismiss and claim. A tick runs within 15 seconds and at startup, because each committee's writer marks its committee when it starts.
- **A refusal is final.** If the writer refuses an event before writing it (`HubError::Rejected`, for example on an archived committee), the event is dropped and a staged run does not start. Any other error leaves the entry staged.
- **Errors.** An error before save 1 means nothing happened. An error after it means the change is decided and not yet confirmed. The same call repeated gives the answers below.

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
5. **An error is not "nothing happened".** After save 1 the run is dispatched within a tick even if the caller saw an error.
6. **Downgrade with a staged entry**, and damage from before the upgrade, as above.
7. **Schedule.** A missed stretch counts as one tick, as today.

## Acceptance tests

Written, ignored, each failing on 0.6.2 on both stores. `claim` waits for decision 3.

| Test | On 0.6.2 |
| --- | --- |
| `a_run_cut_off_after_its_dispatch_is_not_dispatched_again` (restart) | 2 dispatches |
| `a_dispatch_with_a_lost_reply_is_not_dispatched_again` | 2 dispatches |
| `a_dispatch_whose_caller_went_away_is_not_dispatched_again` | 2 dispatches |
| `a_due_tick_is_dispatched_once` | 2 dispatches |
| `a_delivery_repeated_after_an_error_sets_off_one_run` | 2 dispatches |
| `a_completion_cut_off_after_its_note_is_recorded_once` | 2 notes |
| `a_run_that_the_log_says_ended_is_not_timed_out` | `finding`, then `failed` |
| `a_claim_with_a_lost_reply_can_be_made_again` | the run is never handed out |

To add with the implementation. The first three fail on 0.6.2.

- A fault matrix: each operation (tick due, tick timeout, waiting intake, intake, run_now, complete with a note, silent, and with a follow-up), each store write in turn, failed or with its reply lost, followed by a repeat, a restart, or a restart and a tick. It asserts one dispatch per decision, at most one completion per run, that the run in flight is a dispatched and unfinished one, and that every acknowledged delivery is pending or was carried.
- A completion with a matter waiting, cut and repeated: one follow-up.
- After a cut and a restart with no call at all, the registry's run in flight is the one the log dispatched.
- Guards that cannot fail on 0.6.2, since they cover new or unchanged state: a 0.6.2 entry with a run in flight completes, a staged entry parses under 0.6.2 in the version comparison, and a refused dispatch clears its stage.

## Implementation

1. `orders.rs`: add `Staged`, split `dispatch` and `finish` into a decision without I/O and `settle`, and settle at every gated entry. About 250 changed lines.
2. Enable the seven tests and add the matrix. About 300 lines in `tests/`.
3. Optional and separate: the repeatable `complete` answer, and repeatable claims (`api`, `ops`, and Senate's runner).
4. Changelog and a note on downgrade in `docs/compatibility.md`.

## Decisions for Wendell

1. Go ahead with option A?
2. Should a repeated `complete` return 200 with the first answer (one more optional registry field), or stay 409?
3. A claim whose reply is lost: leave it, so the run fails at 6 hours, or let a machine list the runs it holds (`ClaimOrderRunRequest.holding`) so the server hands back one it does not list? The second needs a change in Senate's runner to take effect. I recommend it as a follow-up after the fix.
4. Accept that an entry staged at the moment of a downgrade behaves as 0.6.2 does today, and that earlier damage is not repaired?
