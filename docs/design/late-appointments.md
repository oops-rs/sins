# Late appointments: the last change of what a secretary covers stands

Status: added after 0.7.1. "0.7.0" below is the published crate it was compared with. 0.7.1 did not change this code, so what is said of 0.7.0 holds for 0.7.1 too. See [Decisions](#decisions) and [What differs from the proposal](#what-differs-from-the-proposal).

## Conclusion

The Speaker changes which committees a secretary covers. The server asks each committee's writer and waits 30 s for it. On 0.7.0 the call then gave up, but the request did not: the store could still be writing it, or it waited in the writer's queue. A later change read the log, found nothing there and settled as complete. Then the earlier request landed.

- **Authority that was withdrawn came back.** The secretary was appointed after the Speaker's withdrawal was confirmed as complete. The appointment had no end, a repeat of the withdrawal did nothing, and a restart did not repair it.
- **The opposite.** An end landed after a newer change that appointed the secretary again. The newer change was stored as complete and the secretary was not in office.
- **Chairs do not have the fault.** Every change of a chair goes through the writer.

Now, whatever is late, lost, repeated or restarted, the logs end up as the last change the server accepted says, and a change is complete only when that is certain:

1. The server remembers in memory which committees were asked and have not answered.
2. A later change that leaves such a committee out asks it to end the appointment, whatever its log says, and is pending until it answers.
3. A later change that names one asks its writer again before it is decided. While the writer is silent the change is refused with 503 and nothing of it is stored.
4. An appointment that the last change does not name is listed as pending removal, and a repeat of that change ends it.
5. All removals of a change are asked for at once, and then all additions. Silent committees cost one timeout, however many there are.

There is no new event, no change to the log or to stored records, and no change of a public type.

## What 0.7.0 does

1. `set_secretary_scope` checks the caller, and access to every committee the change *names*. That check asks the committee's writer. A change that names a silent committee is answered 503 and stores nothing. A committee that is *left out* is not asked, which is why withdrawals were the exposed case.
2. Under `scope_gate`, the hub reads every committee's log. It reads the store and not the writer, so it cannot see what is queued or on its way.
3. The change is stored and applied in a task of its own that keeps the gate.
4. A committee that is left out is asked for an end only if its log shows an appointment. A named one is settled if its log shows one by the same Speaker.
5. The committees are asked one after another, and each gets 30 s.
6. The logs are read again. If nothing is outstanding, the change is stored as complete. Nothing looked at a complete change again.

A writer that nobody waits for goes on. It does not stop an append because the caller left, and it handles what is in its queue when it gets to it. It decides from the log as it is then and does not know that a later change replaced the request.

| | Sequence | 0.7.0 |
| --- | --- | --- |
| 1 | Appoint on `ios`: no answer. Withdraw everything. The appointment lands. | In office for good. The listing shows `ios` and nothing pending. |
| 2 | The same, moved to `web` instead. | On `ios` and `web`, also at the same time. |
| 3 | As 1, and the first caller had gone away. | As 1. |
| 4 | As 1, and the server stops before the appointment is written. | On its way to the store: as 1. In the queue: it is gone, correct. |
| 5 | A pending appointment is resumed at start and gets no answer. Then the Speaker withdraws it. | As 1. |
| 6 | Withdraw from `ios`: no answer. A change that was already let in, and waits for the gate, names `ios` again. The end lands. | Not in office, stored as complete. |
| 7 | As 6, and the server stops. | On its way: as 6. In the queue: correct. |
| 8 | As 1, the appointment lands while the withdrawal is being made, and the end fails. | The withdrawal says it is complete and nothing is covered. Both are false. |
| 9 | Two changes at once name `ios`. The first one's appointment is late and both are answered by it. The seat on `ios` is removed. A repeat of the second. | The secretary is in office on `ios` again without a new decision. |

`expected` does not help in rows 1 to 5: the state shown to the Speaker is still the state in the log when the change arrives. In rows 6, 7 and 9 it does, because the second change is then refused as stale.

It needs a write that takes over 30 s, so a stalled disk or a slow custom store, and a second decision in that time or shortly after.

## Options

| | Correct for a queued request | Correct for one on its way | After a stop | Cost |
| --- | --- | --- | --- | --- |
| **A. Remember who has not answered. Ask it for an end if it is left out, refuse the change if it is named** (built) | Yes | Yes: the new request is behind it | Yes, from the log | Nothing when writers answer |
| B. The same, but accept a change that names a silent committee, as pending | Yes | Yes | Yes | It cannot say what it kept, see below |
| C. A, with the silent committees stored in the change's record | Yes | Yes | No gain: the queue is gone too | One more registry write for every change |
| D. An order number in each event. The fold ignores an appointment older than the last end | Yes | Yes, also for a store that writes after an error | Yes | A new meaning of old events. An older version ignores the number, so no safe downgrade. An end has to be written where nothing ended |
| E. The writer reads the last change just before it commits and refuses a request that was replaced | Yes | **No** | **No** | Needs A as well |
| F. The writer drops a request whose caller has left | Withdrawals are dropped too | **No** | **No** | Needs A as well |
| G. The writer commits, reads the last change and undoes what was replaced | Yes | Yes | **No**: a stop in between loses the undo | A second path that decides appointments |
| H. Wait without a limit | Yes | Yes | Yes | One silent committee blocks every change of every secretary |
| I. Refuse every change while any committee is silent, also one that is left out | Yes | Yes | Yes | One stuck writer blocks a withdrawal everywhere |

**Why the writer cannot decide alone.** The case that hurts most is an append that is already in the store when the second change is confirmed. The writer made its last decision before the Speaker did. Something has to come after that append in the same log, and only the later change can send it.

**Why not B.** This was the first design, and a prototype passed rows 1 to 8. A change stores which appointments it found (`ScopeRecord::kept`), because one of those that ends before the change is complete must not be made again. While an end is unanswered, nobody can say whether the appointment is still there. B treated it as gone. If the end then failed, the change kept an appointment that it had not listed as kept. When the seat was removed later, which ends the appointment, a repeat or a start appointed the secretary again. B also counted such a committee as an addition, so with appointed authority switched off it refused a change that only withdrew.

**Why a refusal.** A change that names a silent committee always got one, before it is let in. The only change that got past it was one let in just before the writer fell silent. It is now asked again under the gate and gets the same answer.

**Why in memory.** What is unanswered is a property of this process's queues. A new server has none, and reads what was written.

## Design

`scope_gate` was a mutex over nothing. It is now a mutex over the silent committees of each secretary, so nobody can use the set without the gate.

```rust
pub(super) type Unanswered = BTreeMap<SenatorName, BTreeSet<CommitteeId>>;
```

**Why any answer settles it.** Every request of a change is sent while the gate is held, and a writer handles its messages one at a time and in order. An answer to any later message means that everything sent before it was handled. It was written, or it never will be, and the log says which.

1. **Noted before it is asked.** So a timeout or a lost writer leaves the committee in the set.
2. **Any answer takes it out.** A refusal and a failed write are answers too. A timeout, a writer that died and a writer that drops the request because it cannot read its log are not. Some of these would be safe to take out. Keeping them costs one more request and is never wrong.
3. **Named committees in the set are asked first**, before the change is compared with `expected`, decided or stored. The question is one that changes nothing. Without an answer the call ends with 503. So what a change keeps, whether it adds anything and what it is compared with are read from settled logs.
4. **Committees in the set that are left out are outstanding**, whatever the log says. They are asked for an end. If there is nothing to end, the writer writes nothing.
5. **They are read again** before the change is judged complete.
6. **A complete change still has removals outstanding, but no additions.** The first part lists and ends what an earlier version left behind. The second part is as before.

The rest follows from code that was there. A removal without an answer is a failed removal, so no addition is written yet. It is in `SecretaryScope::pending` with `removal: true`, and the reply gives the reason. A change with something pending is not stored as complete, so a repeat or a start resumes it.

### What a completed change does not name

Rule 6 may only end what no decision asked for. The only way to be appointed is a change of the scope:

- `set_secretary_scope` and the start send the request, and nobody else does. The writer refuses the record in any other append, and so does the check for calls from outside.
- Every change is stored before the first committee is asked. So an appointment made by a later change always finds that change as the last one, and it is named there.
- An appointment that the last change does not name was therefore asked for by an earlier one and landed after it was replaced.

A repeat needs the ID, the same Speaker and the same committees. The start does not end such an appointment by itself: it still looks only at changes that are not complete.

### When the caller leaves

| The caller leaves | What is left |
| --- | --- |
| while its change waits for the gate or for the answer to the question | Nothing is stored. The question changes nothing, and the committee stays in the set. |
| after the answer and before the save | Nothing is stored. The committee is out of the set, rightly: its writer has answered. |
| from the save on | The change runs in its own task and is finished. |

### A writer that died

Its queue is gone and the supervisor starts a new one, which reads the log. The committee stays in the set, because its last request was not answered. The next change asks the new writer, and its answer settles the committee. This is right for a store that has finished or given up a write by the time its writer is gone. See limit 1.

### The listing

`list_secretary_scopes` takes the gate and asks no writer. A committee that was left out and has not answered is pending there, also when its writer has answered in the meantime and the log is right: only the next request finds out. The listing says so once too often, never once too few.

### Locks

The order is unchanged: `scope_gate`, and within it the writers, each of which takes `personal_gate` for reading. No code asks for `scope_gate` while it holds another gate. Two waits are new, each up to 30 s under the gate: a change that leaves out silent committees waits for them, as it did for those whose logs showed the secretary, and a change that names one and was already let in waits for the first that stays silent.

The writers of one phase are now asked at the same time. One after another, the first wait would be 30 s for each silent committee, and the listing and the changes of every other secretary would wait with it. 0.7.0 answered such a withdrawal at once, only wrongly. All are noted as unanswered before the first is asked, and the additions still wait until every removal has succeeded. What one writer does has no effect on another: each decides from its own log.

### Cost

When every writer answers, the reads, writes and requests are the same as on 0.7.0 (`a_change_reads_each_other_committee_once`). For each committee in the set, a later change costs one request to its writer and one read of the new part of its log. In memory there is one entry per silent committee. Counted from the code, no timing was measured.

## Interleavings

A1 is the earlier change, A2 the later one. "Late" means that A1's request on `ios` was not answered. "On its way or queued" makes no difference unless it says so.

| Case | Order at the writer of `ios` | Result |
| --- | --- | --- |
| A1 appoints, late. A2 leaves `ios` out | appoint, end | Ended. A2 is pending until the writer has answered it |
| The same, and the appointment is refused or not stored | (nothing), end | Nothing is written. A2 is complete |
| The same, and the end fails | appoint, (failed) | In force, and A2 says so: pending. A repeat ends it |
| A1 late, either way. A2 names `ios`, still silent | A1 | A2 is refused with 503. A1 stands |
| The same, and the writer answers | A1, question | A2 is decided on what A1 left: it keeps the appointment or makes a new one |
| A1 late. A2 leaves `ios` out, late. A3 names it | A1, end, question | A3 is refused until all three are handled |
| A1 late, then repeated | A1, question, A1 | Once: the writer knows the ID |
| A1's caller leaves | as if it stayed | The change runs in a task of its own |
| Any of these, then a stop or a crash | what was written | A change that is not complete is resumed from the log |
| The start resumes A1 and gets no answer. A2 leaves `ios` out | appoint, end | Ended: the start uses the same set |
| Another secretary's change | its own place in the queue | Not affected. The set is kept by secretary |
| The secretary's seat is removed in between | its place in the queue | Ended there. If A2 is decided after it, it makes a new appointment. If before, A2 kept it and does not make it again |
| Appointed authority goes off in between | its place in the queue | The writer refuses appointments from then on. Ends are always possible |

## Compatibility and downgrade

- **Stored data**: nothing changes, neither in the log nor in the registry. Nothing to migrate.
- **An appointment that came back before the upgrade** is listed as pending removal after it. Repeat the last change with its ID, its committees and by the same Speaker, or send a new change. Upgrading and starting end nothing by themselves.
- **An end that landed behind a new appointment before the upgrade** is not shown. The last change was complete and names a committee where the secretary is not in office. A seat that was removed on purpose looks the same, so this cannot be repaired by the server. Compare the last list you confirmed with `SecretaryScope::committees`.
- **Downgrade**: no condition. 0.7.0 resumes a pending change as this version does. The old behaviour is then back.
- **API**: no type changes. `SecretaryScope::pending` can list a committee where the log does not show the secretary, with `removal: true`: it may still get the appointment. It can list a removal for a change that was complete. A withdrawal that used to answer at once can take 30 s and answer with something pending. A change that was let in before a writer fell silent can answer 503.

## Limits

1. **What the store has to promise.** After `LogStore::append` returned an error, the event is stored already or never will be. The same holds once the writer that sent it is gone. A client of a remote database that gives up after its own time limit, and whose write still lands, breaks this, and then an appointment can follow a complete withdrawal. No later request can be behind such a write. Both built-in stores keep the promise: the in-memory store appends within one step, and SQLite reports an error only after its transaction has ended, and is not opened again before a write it began is finished (see limit 8 of [order-runs.md](order-runs.md)). With another store such an appointment is listed as pending removal. The committee's writer learns of it with the next event it writes or at a restart, so only then does a repeat end it (`an_appointment_its_writer_has_not_seen_stays_pending`). Until then the change stays pending, and the reply gives no reason.
2. **A server that is dropped instead of shut down**, on a memory store or a custom store that a second server then uses. The first server's writers may still finish a write. SQLite's lock prevents this. Shut the first server down and wait. Read from the code, not tried.
3. **Authority until the answer.** While a committee is pending for removal, the secretary may hold the office there. A late appointment can be written and then ended, and in between the secretary can act.
4. **Nobody completes a pending change by itself.** It takes a repeat or a start. If a secretary is moved away from a silent committee, the new committee is without it until then, even if the silent one answers a second later. Nothing changed here.
5. **A change that names a silent committee does nothing at all**, also not the withdrawals in it. This was so. To withdraw at once, send a change that leaves the silent committee out.
6. **Everybody waits for a silent committee.** The listing and the changes of other secretaries wait behind the gate, up to 30 s for the removals of a change and up to 30 s for its additions. Additions are not asked for after a removal without an answer, so a silent committee costs 30 s once. Each repeat takes that long again, and at start each pending change does.
7. **All parts of a change are written at the same time.** On a store that takes a second for each write, a change over more than 30 committees leaves some of them pending, where one after another each had its own 30 s. A repeat completes it.

## Tests

In [`tests/secretary/late.rs`](../../tests/secretary/late.rs), [`late_walk.rs`](../../tests/secretary/late_walk.rs) and [`late_model.rs`](../../tests/secretary/late_model.rs). Most run on the memory store and on SQLite, and for a request on its way and a queued one. The clock is paused, so it jumps the 30 s when nothing else is left to do. That is what the `test-util` feature of tokio is for, in the dev-dependencies only. `Cargo.lock` does not change.

```sh
cargo test --locked --features assembly --test secretary late::
WALKS=4000 cargo test --locked --features assembly --test secretary walk -- --nocapture
MODEL_RUNS=4000 cargo test --locked --features assembly --test secretary logs_agree -- --nocapture
MODEL_RUNS=600 cargo test --locked --features assembly --test secretary logs_on_sqlite -- --ignored --nocapture
```

"0.7.0" is the same tests with `src` of `main@4719b60`.

| Test | 0.7.0 | Now |
| --- | --- | --- |
| `an_appointment_that_lands_late_does_not_outlive_its_withdrawal` (row 1) | fails | passes |
| `an_appointment_that_lands_late_does_not_outlive_a_move` (row 2) | fails: on both at once | passes |
| `an_appointment_whose_caller_left_does_not_outlive_its_withdrawal` (row 3) | fails | passes |
| `a_stop_between_two_changes_leaves_the_last_one` (row 4) | fails for one on its way | passes |
| `an_appointment_resumed_at_start_does_not_outlive_its_withdrawal` (row 5) | fails | passes |
| `a_removal_that_lands_late_does_not_undo_a_new_appointment`, `a_new_appointment_after_a_late_removal_survives_a_stop` (rows 6 and 7) | fail: the second change is accepted | pass: 503, then a repeat makes it, and it stays |
| `an_end_that_fails_behind_a_late_appointment_stays_pending` (row 8) | fails | passes |
| `a_retry_does_not_revive_one_that_an_earlier_change_made_late` (row 9) | fails | passes |
| `a_withdrawal_is_pending_until_the_writer_answered` | fails: nothing pending | passes |
| `a_change_whose_caller_left_before_the_answer_is_not_made` | fails: accepted | passes |
| `a_silent_committee_holds_up_no_other_secretary` | fails: as row 1 | passes |
| `silent_committees_are_waited_for_together` | fails | passes |
| `an_appointment_its_writer_has_not_seen_stays_pending` (limit 1) | fails: nothing pending | passes |
| `an_appointment_that_the_last_change_does_not_name_ends_with_its_repeat` | fails: nothing pending | passes |
| `the_last_of_three_changes_stands_whichever_write_is_late`: all 64 sequences of three changes over two committees, the first or second write held and let go after the second or third change. In memory | fails 32 of the 152 in which a write was held | passes |
| `the_last_change_stands_after_any_walk`: random changes, one or two at once, with held or failed writes, lost replies, seat removals and restarts. 300 walks, more with `WALKS`. In memory | 171 of 4000 fail | 0 of 4000 |
| `the_logs_agree_with_a_model_of_the_last_accepted_change`: random runs with up to three callers at once, see below. 300 runs, more with `MODEL_RUNS`. In memory | 38 of 300 fail | 0 of 4000 |
| `a_change_that_names_a_silent_committee_is_refused_and_not_stored` | passes | passes |
| `a_retry_…` and `startup_does_not_revive_one_kept_behind_a_late_end`, `a_withdrawal_with_the_switch_off_is_not_refused_after_a_late_end`: the faults of option B | pass | pass |
| `a_new_writer_answers_for_one_that_died`, `a_writer_that_has_answered_is_not_waited_for_again`, `a_completed_change_adds_nothing_more` | pass | pass |
| `a_chair_appointed_late_does_not_replace_a_later_one`, `a_chair_a_secretary_appointed_late_is_listed_after_its_removal` | pass | pass |

**Each rule broken once**, with all of `tests/secretary.rs`:

| Broken | Tests that fail |
| --- | --- |
| Not noted before it is asked | 16 |
| An answer does not take it out | 24 |
| Named committees are not asked before the change is decided | 8 |
| Their silence is taken for an answer | 6 |
| Their answer does not take them out | 1: `a_writer_that_has_answered_is_not_waited_for_again` |
| Those left out are not outstanding | 12 |
| They are not read again | 1: `an_end_that_fails_behind_a_late_appointment_stays_pending` |
| One set for all secretaries | 1: `a_silent_committee_holds_up_no_other_secretary` |
| A complete change has no removals outstanding | 2: `an_appointment_that_the_last_change_does_not_name_ends_with_its_repeat`, `an_appointment_its_writer_has_not_seen_stays_pending` |
| A complete change still adds | 1: `a_completed_change_adds_nothing_more` |
| Additions do not wait for removals | 1: `an_interrupted_change_resumes_without_reviving_what_ended` |

**The model** has two secretaries, three committees and, beyond what the walk does, writers that die, logs that cannot be read, slow or failing saves of the change itself, `expected`, repeats of older changes, chairs, archived committees, the switch, callers that leave and a new Speaker after a restart. The store notes when a change is stored and how long each log was then. From the logs alone, read with a fold of its own, the test checks that

- nothing is written about a committee after a reply or a listing called it settled, and it was as the change says at that moment;
- no committee that the last change names gets an end, and none gets the appointment of an earlier change;
- an appointment that ended with its seat is not made again;
- no withdrawal is refused with 400, and each chair a secretary appointed falls within its term;
- the last repeat completes, and a new change works at once afterwards.

A seed always gives the same run. On SQLite it does not, because threads finish in any order, so that test is ignored by default. 0 of 600 runs failed there.

**Not shown by a test**: a downgrade in turn with the published version. It follows from the stored data being the same. A new Speaker, archived committees and a caller that leaves come up only in the random runs.

## Decisions

1. **Option A**, with a refusal for a change that names a silent committee.
2. **A complete change lists and ends what it does not name.** It only takes authority away, and only when somebody repeats the change.
3. **A pending change is completed by a repeat or a start**, as before. Not taken: a background task like the one for closings.
4. **`test-util` for tokio in the dev-dependencies.** Without it the tests need 30 s of real time for each silent writer.

## What differs from the proposal

- **A change that names a silent committee is refused.** The proposal accepted it as pending (option B). Two of its tests expected that. They now expect the 503 and prove the rest as before: after the late end, a repeat of the change appoints the secretary, and neither the late write, another repeat nor a restart undoes it.
- **The set does not say what was asked.** The proposal kept a flag for an end on its way. With the question there is nothing to guess.
- **The requirement on the store** covers an error reported by a writer that lives, not only a writer that died.
