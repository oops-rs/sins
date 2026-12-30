# Standing-order runs: one dispatch and one completion per run

Status: released in 0.7.0, in `src/engine/hub/orders.rs`. Baseline `main@704c614` (0.6.2). See [Decisions](#decisions).

## Conclusion

A standing order wrote a run to the committee log and then stored the order's state in the registry, as two writes. A failure, a lost reply or a caller that went away between them made the next tick, delivery or Run-Now repeat the run under a new id, or add a second completion note.

The order's registry entry now has one optional field, `staged`. It holds the events that a change of the state decided, each with its final id. The engine stores the entry, appends those events, and stores the entry again without the field. Whoever next holds the order's gate appends them again with the same ids, and the log stores a known id once. The change is in `src/engine/hub/orders.rs` alone. There is no new event, no change to the log format, no new store method, no API change and no change in Senate.

The log then holds one dispatch per decided run and at most one completion note per run. Carrying a run out stays at-least-once in the places listed under [Limits](#limits).

## What happened before

Checked in the code of 0.6.2 and by the tests.

- `dispatch` appended the event and only then set `Runtime.active` in memory. The caller stored the state later. `finish` appended the completion note, could dispatch a follow-up, and the caller stored the state after that.
- Every dispatch drew a new event id, so a repeat was a second event. `LogStore::append` treats a known `(committee, id)` as a duplicate and stores nothing, which protected nothing there.
- A reply can be lost after the event is stored. The call to the committee's writer also gives up after 30 s while the append may still land. The engine took both for "not written".
- A caller that went away during the append left the event in the log and nothing in the registry.
- A silent clear completion writes no event, so the log alone cannot tell a run in flight from one that ended silently.
- The server gives a run up after 6 hours (`RUN_TIMEOUT`). The 2 hours are Senate's own limit for a run's session.

`no_cut_repeats_or_loses_a_run` cuts each operation at each of its writes. On the released 0.6.2 its first nine operations report 72 faults on each store: a second dispatch that nothing holds (tick, waiting matter, delivery, Run-Now, follow-up), a run with two or more completion notes (report, timeout), and a run in flight that the log says ended.

## Options

| Option | Result |
| --- | --- |
| **A. Stage in the registry, then append** (taken) | One registry write decides the whole change. The appends repeat safely because their ids are stored. Works on every store. Costs a second registry write for a change that writes events. |
| B. Rebuild the state from the log | Not enough. The log has no silent completions, no matter generations, no claims and no next tick. An append with an unknown result can land after the rebuild, so ids must be fixed anyway. |
| C. One transaction for the event and the registry | Needs a new `LogStore` method and a new writer message. Custom stores cannot be required to have it, so the two-write path would stay as well. A lost reply still needs a retry by id. |
| D. Derive the run's id from the registry state | Ids match forever, so a counter that an older version drops and restarts would match old runs and silently dispatch nothing. |

## Design

```text
gate
settle   what an earlier change left staged, as the server
decide   Writes nothing. Compute the next state and its events, with their ids, into runtime.staged.
admit    the caller's bearer, checked last (`auth::admit`). Refused: nothing is stored.
save 1   The change is decided.
settle   Append each staged event, as the server. The id is the same on every attempt.
save 2   The dispatched run becomes `active`, `staged` is cleared.
answer
```

```rust
struct Staged {
    /// The completion note of the run that ended.
    note: Option<NewEvent>,
    /// The dispatch of the run that starts.
    dispatch: Option<NewEvent>,
    /// The matters that run carries, with the generation each had.
    matters: Vec<(String, u64)>,
}
```

- **The old fields never claim what the log may not hold.** `active` is set at save 2, from the stored dispatch: its seq, and its time as the run's start. For a completion, save 1 already clears `active`, drops the handled matters and sets `last_outcome`. For a delivery, save 1 holds the matter and the delivery. For a tick, save 1 holds the next tick.
- **Settle first.** Every path that takes the gate settles a staged entry before it reads anything else: tick, intake, Run-Now, complete, dismiss, and claim for every order it looks at.
- **Errors.** An error before save 1 means nothing happened. An error after it means the change is decided and not yet confirmed. The same call repeated gives the answers under [API and callers](#api-and-callers).

### The run of a tick, and a wrong clock

Added after 0.7.1.

- **The id of a scheduled run is derived** from its committee, its order and its tick (`tick_run`). Before it decides the run of a due tick, the engine looks that id up. If the log holds the run, the tick is done and nothing is dispatched. So a clock that goes back after a run makes no tick run twice. Anybody can work the id out and store another event under it first. The engine then derives the next one from the id that is taken. This is not option D: the id comes from the tick and not from a counter that can start again. Other runs still draw a new id.
- **A next tick that a clock ahead of time stored** is computed again once the calendar has an earlier one, beyond five minutes. The old value is kept in `Runtime.counted`. If it was the later clock that was wrong, the old value is taken back.
- **A run whose start is still to come** by the present clock keeps the earliest look at it in `ActiveRun.seen_at`, and its six hours count from there.

### A run that waits for a machine

Added after 0.7.1. A worktree run goes out twice: the dispatch is stored, and later a machine claims it.

- **A revoked order's run is not handed out.** The next look at the order ends it as failed, and says why. A run that a machine has claimed goes on, as the machine already has the work.
- **A run is handed out as it was approved.** If the order was approved again in between, `claim` answers with the title, the prompt and the approval of the revision that the run was dispatched for. If that revision was revoked, the run is not handed out, and ends at its timeout.
- **A paused order's run waits.** While the order is paused, `claim` passes its run over and goes on to the next order's. After a resume, or a new approval, the run is handed out as before, unless a [Run-Now took its place](#run-now-over-a-held-run). Its six hours go on during the pause, and then it ends as failed. Up to 0.8.1 it was handed out during the pause.
- **A person's Run-Now is handed out on a paused order too**, whether it was started before the pause or during it. Who set a run off is in its dispatch in the log, so no field was added. If the dispatch cannot be read, the run waits.
- **The state that counts is the order's when `claim` looks at it**, not that of the revision the run is of. A pause that lands while a claim is being stored comes after that claim. A run that a machine has claimed goes on.
- **A run that waits is still the run in flight.** Run-Now answers 409 and names it, except when a pause holds it back.
- **A timeout says what was missing.** The reason is "timed out: no machine claimed the run" for a worktree run that nobody claimed, whether its order is paused or active, and "timed out: no completion was reported" for every other run. A claim whose reply was lost counts as a claim. The reason is text for people. Nothing in SINS or Senate reads it.

#### Run-Now over a held run

Added in 0.9.0. A person's Run-Now ends the run that a pause holds back, and starts the person's own.

- **Which run is held** is one rule, `OrderEngine::held`, which `claim` and Run-Now share: the order is paused, the run is a worktree run that no machine has claimed, and its dispatch names no person who started it. Everything else still gets 409: a claimed run, a person's own Run-Now (also one from before the pause, so repeating a call whose reply was lost starts no second run), a run of an active order that only waits for its machine, and an advisory run.
- **If the dispatch cannot be read**, `claim` passes the run over. Run-Now fails with that error and changes nothing. If the log was read and holds no dispatch at that seq, nothing names a person, so the pause holds the run back and Run-Now replaces it.
- **Both are one change.** The completion note of the held run and the dispatch of the new one are staged together, as for a follow-up. A call that is refused (unknown matter, too many matters, archived committee, revoked order, lapsed bearer) stores nothing, and the held run stays.
- **The held run ends as failed**, reported by the person, with the reason "the order was paused, and a person's Run-Now took the place of this run". A new outcome would be unreadable for older versions. `last_outcome` keeps its earlier value, as the order did not fail, so a clear run after it is not reported as recovered because of the replacement.
- **Its matters stay pending.** The new run carries them by the usual rules: the oldest ones up to the batch limit, or those the person names.
- **Its tick is done.** The log holds the tick's run, so the tick does not run again after the resume.
- **A stop in between.** If the order is revoked or the committee archived after the change was stored and before the new dispatch reached the log, that dispatch is [dropped](#settling) as any other. The held run has ended all the same, and its matters stay pending.

### Whose credentials

- **`auth::admit` before save 1.** It checks the caller's bearer against the roster of now and does nothing when there is none: a tick, a local identity, or a delivery, whose order token is checked on entry. A refused caller leaves no staged entry and no event. This is also the last check of the paths that only write the registry (`claim`, `dismiss`, a silent `complete`), which had none: a bearer withdrawn after it was admitted could still claim a run, dismiss a matter or end a run silently. The tests `a_lapsed_bearer_*` show this on 0.6.2.
- **`auth::consequence` around every append and lookup of a staged event.** They are the server's own writes of a change that was admitted and stored. A caller whose bearer lapses after save 1, or a later caller with a lapsed bearer, cannot get a decided event refused. The later caller's own change is still refused at its own `admit`.

### Settling

Under the gate and as the server.

1. **A completion note** is appended. It has a thread, which an archived committee still accepts, and it does not depend on the order's state.
2. **A dispatch** is appended if the order may still start it: the order is active, or the run is a person's Run-Now and the order is paused. A changed revision does not matter. The run goes out as decided.
3. **A dispatch whose order may no longer start it** is not appended. The engine asks the committee's writer one question (`ServerHub::is_archived`) and then looks the event up with `LogStore::get_by_id`.
4. **Result of an append.**
   - Stored, or already stored: done.
   - `HubError::Rejected`: refused, for example because the committee was archived since. The writer looks for the id before it applies its rules, so an event that the log holds is never refused. Until 0.9.2 it was the other way round, and the engine looked the event up by id after a refusal.
   - Any other error: unknown. The entry stays staged, and the next holder of the gate, at the latest the next tick, tries again.
5. **An event the log holds, and one it does not take.**
   - Held: the event counts as appended. A dispatch becomes the run in flight even though its order is now paused or revoked or its committee archived, as a run dispatched a moment before the change is. The timeout still ends it, or the [revocation](#a-run-that-waits-for-a-machine).
   - Not held, and refused or not appended: the event is dropped, with a warning. A dropped dispatch starts no run. Its matters and deliveries were stored at save 1 and stay pending. A dropped scheduled dispatch puts `next_tick` back to the tick it was for, so the tick runs once when the order is resumed or the committee opened again. A Run-Now whose own dispatch is dropped answers with the refusal. A delivery is acknowledged without a run.

**The lookup in step 3 is exact** because it follows a round trip through the committee's writer made under the gate. The writer handles its queue in order, so an attempt that a caller left there has been handled by then, and nobody else can append the event without the gate. `a_run_its_caller_left_in_the_queue_is_looked_up_after_the_writer_handled_it` fails without the question in step 3. See limit 8 for what this relies on.

**No deciding into a refusal.** An active order on an archived committee would otherwise decide, be refused and drop the same dispatch every 15 seconds, with two registry writes each time. So a change that would start a run asks first whether the committee is archived. If it is, Run-Now and a delivery that would start a run are refused in the writer's words and store nothing, as before. A due tick stays due and a waiting matter waits, each with a warning. A completion ends its run and starts no follow-up.

**Age alone drops nothing.** A dispatch staged before a long stop goes out when the server starts if its order may still start it.

**An order the fold does not know** may start nothing: after settling, the tick returns as before.

### After a restart

`start_writers` starts a writer at launch for every committee that has events, each writer marks its committee for the order scheduler when its log is not empty, and the scheduler takes every marked committee in its first pass. A staged entry is settled there, with no call to prompt it (`a_restart_finishes_a_cut_run_without_being_asked`).

## Cost

Registry writes of the order's state, counted by `what_each_change_writes`.

| Change | 0.6.2 | Now |
| --- | --- | --- |
| A look with nothing to do, or at a run in flight | 0 | 0 |
| Dispatch (tick, delivery, Run-Now) | 1 | 2 |
| Completion with a note, with or without a follow-up | 1 | 2 |
| Run-Now over a held run (since 0.9.0) | none | 2 |
| Completion without a note, a delivery that waits, claim, dismiss | 1 | 1 |

A change that could start a run also asks the committee's writer whether it is archived, which reads nothing from the store. Since the id of a scheduled run follows from its tick, a due tick costs one read by id (`LogStore::get_by_id`), and one more for each event that took such an id. A tick that is due on an archived committee asks every 15 seconds and writes nothing.

## Storage

- One new optional field, `Runtime.staged`, omitted when empty. No new key, no schema change, no migration. An entry with nothing staged has exactly the fields 0.6.2 stores (`a_settled_entry_is_what_0_6_2_stores`).
- After 0.7.1: two more optional fields, `ActiveRun.seen_at` and `Runtime.counted`, omitted when empty and only stored after a clock was wrong. 0.7.1 and earlier ignore them and drop them with their next write.
- **Old data.** Entries without the field read as before. A run in flight during the upgrade stays in `active` and completes normally. Damage from before the upgrade is not repaired: an orphan dispatch stays in the log, and a run whose note was written and whose state was not stored still fails at its timeout.
- **0.6.2 and earlier reading new data.** They ignore the field and write back only the fields they know. An entry that is still staged, which needs a crash or a failing log just before the downgrade, looks to them like the state before the dispatch: they may dispatch again or skip that tick, and a staged note is never written. Their first write of the entry removes the field.
- **Downgrade, then upgrade.** If the old version stored the entry, the field is gone and nothing is replayed. If it only read the entry, the field is intact and this version settles it. Starting this version once before a downgrade settles everything.

`verification/compat/order_runs.sh` runs these three cases with the published 0.6.2 and the checkout taking turns on one SQLite file. Given 0.7.0, it has each finish what the other left staged.

## API and callers

No request, response or error code changed.

| Call repeated after an error | Answer |
| --- | --- |
| `run_now` | 409 "has a run in flight (seq N)", which names the run it started, or a new run if nothing was decided. The same over a [held run](#run-now-over-a-held-run): the held run is replaced once. |
| `intake` | 200 with `duplicate: true` if the delivery was stored, else 201. |
| `complete` | 409 "not in flight" once the run has ended. |
| `claim` | Unchanged. See decision 3. A revoked order's run is not handed out, and a paused order's [waits](#a-run-that-waits-for-a-machine). |

**Senate** (code read, its tests not run) needs no code change. Its runner already treats 404 and 409 from `complete` as done, and Run-Now errors go to the person.

## Limits

These stay at-least-once or at-most-once.

1. **Carrying out a run.** The log holds one dispatch. Delivering it to the chair's agent, and a runner's session, belong to the consumer. A claimed run is handed out once, and a claim whose reply is lost is not handed out again (decision 3).
2. **Matters.** A matter that changed during its run, was not handled, or was carried by a failed run is carried again.
3. **Deliveries.** The last 2,000 delivery ids per order are remembered. An older one repeated is taken as new.
4. **Timeout.** A report that arrives after the 6 hour timeout loses to it. A silent completion that was never stored is unknown to the server.
5. **An error is not "nothing happened".** After save 1 the run is dispatched within a tick even if the caller saw an error, unless its order was stopped or its committee archived before the dispatch reached the log.
6. **Downgrade with a staged entry**, and damage from before the upgrade, as above.
7. **Schedule.** A missed stretch counts as one tick. A run that 0.7.1 or earlier dispatched for a tick has another id, so a clock that goes back over that tick right after an upgrade runs it once more.
8. **An append that outlives its writer.** The lookup in step 3 is exact while one server holds the log and no append lands after the writer that sent it has gone. Checked for the two built-in stores:
   - A writer handles one message at a time. `stop` takes effect between messages (ractor 0.16.6, `ActorPortSet::listen_in_priority`), the supervisor waits for each writer when it stops, and nothing in SINS calls `kill`.
   - A writer is cut off during an append only if the store's own future panics, or if the supervisor itself fails, and then no writer answers in that server, so no lookup follows.
   - The in-memory store appends within one poll. SQLite finishes a write whose caller went away, and refuses a queued write once its engine lease is released, which a new server waits for.

   A store that panics in `append` and still finishes the write later can land a dispatch after the lookup. `a_dispatch_that_lands_after_its_writer_died_is_held` (ignored) does that with a test store: the dispatch is then in the log and nothing holds it, as on 0.6.2. It also needs the order to be stopped or the committee archived in between. No change in the engine makes a lookup exact against such a store.

## Tests

In [`tests/secretary/order_runs.rs`](../../tests/secretary/order_runs.rs), each on the memory store and on SQLite, and on the second also when the first fails. "0.6.2" is the same test file built against the published crate.

| Test | 0.6.2 | Now |
| --- | --- | --- |
| `no_cut_repeats_or_loses_a_run`: ten operations (due tick, timeout, timeout with a waiting matter, waiting matter, delivery, Run-Now, Run-Now over a held run, report, silent report, report with a follow-up), each cut at each write, failed or with its reply lost, then repeated, restarted and repeated, or restarted | fails, 72 faults per store in the first nine | passes |
| `a_run_cut_off_after_its_dispatch_is_not_dispatched_again`, `a_dispatch_with_a_lost_reply_…`, `a_dispatch_whose_caller_went_away_…`, `a_due_tick_is_dispatched_once`, `a_delivery_repeated_after_an_error_sets_off_one_run` | fail: 2 dispatches | pass |
| `a_dispatch_stored_before_its_committee_was_archived_stays_in_flight`, `…_its_order_was_stopped_…` (pause, revoke) | fail: nothing holds the run | pass |
| `a_completion_cut_off_after_its_note_is_recorded_once`, `a_run_that_the_log_says_ended_is_not_timed_out` | fail: 2 notes | pass |
| `a_restart_finishes_a_cut_run_without_being_asked` | fails | passes |
| `a_lapsed_bearer_claims_no_run`, `…_dismisses_no_matter`, `…_ends_no_run` | fail: the call succeeds | pass |
| `a_report_on_an_archived_committee_ends_its_run` | fails: 400 after the note is written | passes |
| `a_run_that_never_reached_an_archived_committee_is_dropped`, `…_the_log_of_a_stopped_order_is_dropped`, `a_decided_run_now_goes_out_on_a_paused_order_only`, `a_decided_completion_note_is_written_for_a_stopped_order`, `a_decided_run_is_dispatched_whatever_the_next_caller_may_do`, `a_run_its_caller_left_in_the_queue_…` | fail, for want of a staged entry: they test the new state, not an old fault | pass |
| `what_each_change_writes` | fails: it pins the new cost | passes |
| `a_refused_run_now_leaves_the_held_run`, `a_decided_replacement_ends_the_held_run_whatever_becomes_of_the_other` (since 0.9.0) | fail: Run-Now over a held run answers 409 | pass |
| `a_tick_dropped_for_a_pause_runs_once_on_resume`, `a_tick_due_on_an_archived_committee_waits_and_stores_nothing`, `a_lapsed_bearer_starts_no_run`, `a_tick_missed_while_paused_runs_once_on_resume`, `a_restart_looks_at_the_orders_without_being_asked`, `a_second_report_of_a_run_is_a_conflict`, `a_settled_entry_is_what_0_6_2_stores` | pass | pass: guards for what must stay |
| `a_claim_with_a_lost_reply_can_be_made_again` (ignored, decision 3) | fails | fails |
| `a_dispatch_that_lands_after_its_writer_died_is_held` (ignored, limit 8) | fails | fails |

In all, 31 tests run and 9 are ignored: the two above and the seven steps of the version script. On 0.6.2, 24 of the 31 fail and the 7 guards pass.

The rules for a run that waits for a machine are tested in [`tests/schedules.rs`](../../tests/schedules.rs), on both stores.

Each rule was broken once in the code, the tests were run, and the code was restored.

| Rule broken | Tests that fail |
| --- | --- |
| The events are appended before the state is first stored | 18 |
| An event whose order may no longer start it is not looked up by id, or the writer applies its rules before it looks | 3: the dispatch stored before an archive, before a pause or a revocation, and the one its caller left in the queue |
| Staged events are appended with the caller's bearer | 1: `a_decided_run_is_dispatched_whatever_the_next_caller_may_do` |
| The writer is not asked before the lookup | 1: `a_run_its_caller_left_in_the_queue_…` |
| No `admit` before the first write | 5: the four `a_lapsed_bearer_*` and the one above them |
| No check for an archived committee before deciding | 2: the due tick and the report on an archived committee |
| A stopped order's dispatch is appended anyway | 2: `a_decided_run_now_goes_out_on_a_paused_order_only`, `a_run_that_never_reached_the_log_of_a_stopped_order_is_dropped` |
| The end of a held run and the run in its place are stored one after the other | 2: `no_cut_repeats_or_loses_a_run`, `what_each_change_writes` |
| A replaced run counts as the order's last outcome | 2: `no_cut_repeats_or_loses_a_run`, `a_persons_run_takes_the_place_of_a_held_one` |
| Run-Now takes a run whose dispatch cannot be read for a held one | 1: `a_run_whose_dispatch_cannot_be_read_is_not_replaced` |

## Decisions

Taken on 2026-12-24.

1. Option A is implemented.
2. A repeated `complete` stays 409. No field was added for its first answer.
3. A claim whose reply is lost is not fixed here: the run fails at 6 hours. Letting a machine name the runs it holds, so the server hands back one it does not name, is separate work and needs a change in Senate's runner. `a_claim_with_a_lost_reply_can_be_made_again` stays ignored until then.
4. An entry staged at the moment of a downgrade behaves as 0.6.2 does, and damage from before the upgrade is not repaired.

Taken on 2026-12-27.

5. Pausing an order also holds back its run that no machine has claimed yet, unless a person started that run.
6. A person's Run-Now takes the place of a run that is held back this way. It answered 409 until that run ended.
7. A worktree run that times out without a claim says that no machine claimed it.

## Where the implementation differs from the design as reviewed

- `Staged` names its note and its dispatch and holds the carried matters, where the design had a list of events and a whole run. No run is stored with a seq it does not have yet.
- A completion on an archived committee ends its run and starts no follow-up. The design named only tick, Run-Now and delivery there. On 0.6.2 such a completion wrote its note and then failed.
- A tick on an archived committee stores what else it decided, such as a timeout. Only the due tick and the waiting matter wait.
- After a timeout, the waiting matters are run by the rule for waiting matters in the same look. If a tick is due in that look too, the run is that tick's and is marked `schedule`, not `follow_up`. It carries the same matters.
- `claim` settles every order that has something staged before it chooses a run, and skips one it cannot settle.
- A run's start, and `last_run_at`, are the stored dispatch's time, so a dispatch that is settled later does not start its six hours later.
