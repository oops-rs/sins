# Owed closing records: an end that is stored gets its records written

Status: released in 0.7.0. "0.6.2" below is the published crate. See [Decisions](#decisions) and [What differs from the proposal](#what-differs-from-the-proposal).

## Conclusion

Adjourning a conference and dissolving a joint mandate both store "ended" in the registry and then append records to committee logs. On 0.6.2, when the appends are cut short, nothing finishes them.

- **Adjournment.** The room's record keeps the events it owes, with their IDs, so nothing is written twice. But only four calls write them, a restart does not, and a room that owes them reads exactly like a finished one. One committee that refuses its record stops every record after it, on every attempt.
- **Dissolution.** The notes are written only by the call that first stores the end. A failed note is a warning in the server's log and the call answers 200. The outcome the person typed is not stored, so a note that was not written is lost.

Now:

1. The record of the end holds what it still owes. For a mandate that adds the outcome and the member committees still owed.
2. One step, run as the server, appends what a record owes. The closing call runs it after its first save. One background task runs it at start, when a record is marked, and every 15 s while a result is unknown. With nothing owed the task sleeps and reads and writes nothing. No other call writes an end's records.
3. A record is marked for the task before the save that makes it owe something, and that save keeps the gate until it is stored. So a lost reply or a caller that goes away needs no restart.
4. A refused record is looked up by ID. If the log holds it, it is written. If not, it is set aside in the record with the reason, shown in answers, and not tried again by the server. The person who repeats `adjourn` or `dissolve` has it tried once more.
5. Two optional fields in answers, `owed` and `unrecorded`, say what is missing and where.

No new event, no change to the log format, no new store method.

## What 0.6.2 does

Read in its code and shown by [`tests/closings.rs`](../../tests/closings.rs), built against the published crate, on both stores. The counts are from that run.

### Adjournment

An adjournment asked for by the convener makes 7 writes in the test room: the room's record, the decision record, its memory point, the room's report, one report per seat committee (two), and the record again with nothing owed. An adjournment by the last approval makes 9: the sign-off and its note come first.

| Cut | What is left | Kind |
| --- | --- | --- |
| Before the end is stored | Nothing happened. A repeat starts over. | none |
| End stored, a record not written: lost reply, failed append, caller or process gone | The room is adjourned in the registry. The missing records stay missing until one of four calls. | owed, not visible |
| Every record written, last save failed | Nothing is missing. The room still lists 4 records as owed. | owed in name only |
| A committee refuses its record, for example because it is archived | The call answers 400. No later record is written. Every repeat stops at the same record. | owed for good, not visible |
| A record is stored, its committee is archived, and the last save had failed | The repeat is refused for a record the log already holds. Same as above. | owed in name only, for good |
| Last approval, cut before the end is stored | The room stays in session with every seat approved. | not closed, visible as in session |

- **Repeats: none.** The events are stored with the end, so an append made twice is stored once. `a_repeated_close_writes_each_record_once` cuts both kinds of close at each write and repeats the call.
- **What finishes it.** `adjourn` by anyone who takes part, `signoff` and `rsvp` by the holder of a seat, `start` by the convener. Not `get`, `list`, `post` (409), `settle_invites`, `escalate`, a keyed creation repeated, the order scheduler or a restart.
- **What it shows.** Detail and list show `state: adjourned`, `adjourned_at` and the report, as for a finished room. `decision_record` is absent, as it is for a room that asked for none.
- **After a restart with no caller**, 28 of the 32 cuts leave a fault on each store: 20 with records missing, 4 with records marked as owed that are written, 4 with a room every seat approved that is still in session. On a server that keeps running the same 28 do.
- **A caller that goes away** while a write is on its way takes the rest of the end with it. Nothing has to fail. 14 of the 16 writes leave a fault: all but the last write of each kind of close.
- **A save can be undone.** A room's record is stored by the caller's own task under `conference_gate`. A caller that goes away lets go of the gate while SQLite finishes the write. The next caller reads the room as it was, and the write that lands last undoes the other. In `a_save_whose_caller_left_does_not_undo_a_later_one` a sign-off answered 200 is gone from the room. The test store holds the write back on both backings. The in-memory store itself stores within one poll.

### Dissolution

Three writes for two member committees: the mandate, then one note per committee.

| Cut | What is left | Kind |
| --- | --- | --- |
| Mandate not stored | Nothing happened. | none |
| Mandate stored, reply lost, or caller or process gone before a note | No note for the committees not reached. A repeat answers 200 and writes nothing. | lost |
| A note's append fails or times out | The call answers 200. The failure is a warning in the server's log. | lost, caller told all is well |
| A member committee is archived | Refused, same as above. The other committees get their note. | lost |
| A note stored, its reply lost | The note is there. | none |

- **Repeats: none.** A note's ID comes from the time of the end, the name and the committee.
- **The outcome** is only in the notes. The record does not hold it, so nothing can write a missing note later.
- Of the 12 cuts, 8 lose a note on each store, whether the person repeats the call or the server restarts. In 6 of the 8 the call answered 200.
- **On a server that keeps running**, with nobody calling again, 4 of the 6 cuts lose a note.
- **A caller that goes away** stops the notes where they are: they are written in the caller's own task. 2 of the 3 writes lose a note. The mandate itself is stored by a task of its own and lands.
- **Expiry** writes nothing. The status is computed when read. A person who dissolves an expired mandate gets the notes, dated when they did (`an_expired_mandate_gets_no_note_until_it_is_dissolved`).
- **A name is used once.** Opening a mandate under a dissolved name is refused and the record stays as it was (`a_dissolved_name_is_not_used_again`).

## Options

| Option | Result |
| --- | --- |
| **A. The record holds what is owed. One step settles it, from the call and from one task** (taken) | Covers a restart, a caller that left and a refusal. Works on every store. One more registry write per dissolution. |
| B. Let more calls finish it | A read would have to write. A dissolution has no later call. Nothing happens after a restart until somebody calls. |
| C. One transaction for the end and its records | Needs a new store method. The records go to several logs through each committee's writer, which applies the rules and feeds the streams. |
| D. Work out at start what is missing from the logs | A room's event IDs are random, so they must be stored anyway. A mandate's outcome is in no log. Costs reads at every start. |
| E. Do it in the order scheduler | It works by committee. A mandate has none. |
| F. One stored shape for both | A mandate would store a full copy of its note per committee and show events in its public info. Only the step and the task are shared. |

## Design

### What the records hold

- **Room** (private record). `publications`, as on 0.6.2: the events still owed, with their IDs. New: `refused`, the events a committee refused, each with the reason.
- **Mandate** (`JointCommittee`, public). New: `summary`, the outcome, kept for good. `owed`, the member committees whose log may not hold the note. `unrecorded`, the committees that refused it, each with the reason. The note's text and ID are derived from the record as on 0.6.2.

All are omitted when empty.

### A close

```text
gate     conference_gate or joint_gate
decide   the end, the report or outcome, and what is owed
admit    the caller's bearer, checked last (`auth::admit`). Refused: nothing is stored.
mark     the record, for the task. In memory only.
save 1   The end is decided. The write keeps the gate until it is stored.
turn     Take `closings` if nobody holds it. This does not wait.
         The gate is released.
settle   as the server, after waiting for `closings` if it was held
answer
```

### Marking

A record is marked before any save after which it owes something, under the gate.

- `save_conference` marks a room whose record, as it is about to be stored, has `publications`, or is in session with every seat approved. That one place covers an adjournment, the last approval, and the `rsvp` or `start` that completes one.
- `save_joint` marks a mandate that has `owed`.

The task loads a record under its gate, and the save keeps the gate until it is stored. So the task cannot read a marked record before the save it was marked for, and a caller's part ends there:

| What happens after the mark | Who finishes it |
| --- | --- |
| Save 1 is stored and its reply is lost | The task, at once. The caller got an error. |
| The caller goes away during save 1 | The write finishes in its own task. Then the task. |
| The caller goes away while settling | The task, when the caller's hold on `closings` is dropped. |
| Save 1 is not stored | Nobody. The task reads the record once and finds nothing owed. |
| The process ends | The mark is gone. The next start finds the record. |

**The task and a call on the same record.** Both settle under `closings`, so one of them appends. The call that decided the end is the one, while it is there: it takes `closings` before it lets go of its gate, and the task looks at a marked record under the gate before it asks for `closings`. The task then waits, loads the record again, finds nothing owed and is done. That is one or two registry reads for the task on a close where nothing fails. A call that had to wait answers from the record it loaded. If the first left a result unknown, the second tries that record once more.

### The gate stays with the write

Marking early relies on it, and so does every "load, change, save" under a gate once the gates are released sooner and the task writes too.

- **Rooms.** `conference_gate` is an `Arc`, each conference call that saves takes an owned guard, and `save_conference` stores through `finish` with a clone of that guard, as `OrderEngine::save` does. `admit` stays before the spawn, because the new task has none of the caller's task-locals. The calls that only read take the gate as before. The other operations keep their steps and their order, and each still holds the gate over its own appends.
- **Mandates need it too.** `change_joints` already stored in a task of its own, but `joint_gate` was let go when the caller left, and `ServerHub::joint` reads the registry without waiting for that write. The task could then load a mandate as not dissolved, drop its mark, and the dissolution that lands a moment later would owe notes until the next start. `joint_gate` is an `Arc` and `save_joint` takes the guard into its write. `open` inserts in one step, so it did not change. `route` holds the gate while it stores a message and its copy, but lets go of it when its caller leaves or gives up, and the copy may still be on its way. So the writer that stores the copy reads the mandate again under `personal_gate`, and a dissolution takes that lock before it sets its time. It waits for a copy that is being stored, for as long as the store takes, and one that comes later is refused.
- Rejected: a second lock that every save holds and every load takes. Fewer lines for rooms, but two locks where the orders have one.

### Settle

One function per kind, `settle_room` and `settle_mandate`, with the same steps. Both use one helper, `settle_owed`, that appends an event and says stored, refused or unknown.

1. Take the `closings` lock, unless the caller brought it. One record is settled at a time.
2. Under the gate, load the record and copy what it owes. Release the gate. A room in session that every seat approved is closed first, in the convener's name and for the seats it has now. This is the only place that closes such a room: the last approval stores the position and its note and then settles, like the task. So do an `rsvp` and a `start` that leave every remaining seat approved.
3. Append each owed record with no gate held, as the server (`auth::consequence`). The committees are written to at the same time, each committee's records in their order.
   - Stored, or already stored: done. A decision record is followed by its memory point, and counts as written only with it. The point has an ID derived from the room, so a second attempt stores nothing new. A point that is refused sets the decision record aside as refused.
   - `HubError::Rejected`: the writer applies its rules before it looks for the ID, so this says nothing about an earlier attempt. Look the event up with `LogStore::get_by_id`. Found, and the server's own: done. Found, and another event (a client chose that ID, see limit 7): refused. Not found: refused. The lookup fails: unknown. "The server's own" means the same sender, kind and conference.
   - Any other error: unknown. The rest for that committee waits for the next pass, so a room's opening stays before its report. Other committees go on.
4. Under the gate, load the record again, drop what is done, move what was refused, and save if anything changed.
5. If anything is unknown, keep the record marked for the task.

**The lookup is exact** because only the holder of `closings` appends these IDs, and the refused append was a round trip through that committee's writer. The writer handles its queue in order, so an attempt an earlier caller left there has been handled. This relies on what limit 8 of [order-runs.md](order-runs.md) relies on.

**A closed store** answers an append with `Rejected` too (`"SQLite engine stopped"`). The lookup then fails, so the record stays owed.

### The task

- It uses the `WorkSet` of `src/engine/maintenance.rs`, one set for rooms and one for mandates, with one consumer. It starts and stops with the order scheduler.
- **At start** it reads the registry prefixes `conference:` and `joint:` once each and marks every record that owes something.
- **Then** it waits until something is marked and looks at each marked record under its gate. One that owes something is settled. It keeps those with an unknown result, sleeps 15 s and looks again. A new mark ends the sleep, and the records it kept are tried again with the new one.
- **With nothing owed** it is parked. No timer, no read, no write.
- A running server needs no restart: see [Marking](#marking).
- `Runtime::settle_closings` reads what every room and mandate owes and settles it in the caller's task, as `tick_standing_orders` does for orders. A host calls it when it cannot wait 15 s. The tests call it where a store has just been repaired.

It is not the order scheduler's loop, which works by committee.

### Refusals

A refused record is final for the server. It moves to `refused` or `unrecorded` with the writer's reason and a warning is logged. The task never tries it again, so an archived committee costs nothing.

It is not dropped: the answer and every later read show it. A person who repeats `adjourn` or `dissolve` puts the refused records back as owed and they are tried once more, for example after the committee was unarchived. A room with nothing owed and nothing refused answers that repeat with 409 as before.

### Whose credentials

- `auth::admit` before save 1, in both closes. Adjournment had it, inside `save_conference`. Dissolution had none: its caller is a local identity, which carries no bearer, and the check is there for when that changes.
- `auth::consequence` around every append and lookup of an owed record, from the call and from the task. A caller whose bearer lapses after save 1 cannot get a decided record refused. On 0.6.2 a dissolution appended with the caller's credentials.
- A repeat by a person is admitted again before it puts refused records back.

### What a person sees

| Type | New field | Meaning |
| --- | --- | --- |
| `ConferenceSummary` | `owed: Vec<CommitteeId>` | Committees a record is still owed to. |
| `ConferenceSummary` | `unrecorded: Vec<{committee, reason}>` | Committees that refused a record. |
| `JointCommittee` | `summary`, `owed`, `unrecorded` | As stored. |

All are optional and omitted when empty. No request and no path changes. `ConferenceSummary` and `JointCommittee` are not `#[non_exhaustive]`, so code that builds one with a struct literal has to name the new fields.

| Call | Answer |
| --- | --- |
| `adjourn` | 200 when no result is unknown, with `unrecorded` if a committee refused. On 0.6.2 a refusal is 400 for good. An unknown result is an error as before, and the server goes on. |
| `adjourn` repeated while records are owed or refused | Tries them, the refused ones too. 200 or an error as above. |
| `adjourn` repeated on a room that owes nothing | 409 "already adjourned", as on 0.6.2. |
| The last approval | 200 when the room is closed and no result is unknown. An unknown result is an error, and the server goes on. |
| `signoff`, `rsvp`, `start` on an adjourned room | 409, whether or not it owes records. On 0.6.2 they wrote what was owed. |
| `dissolve` | 200 as before, now with `summary`, and with `owed` and `unrecorded` when a note is missing. |
| `dissolve` repeated | 200. The first outcome stands. Owed and refused notes are tried again. |

### Storage

- **New fields**: `refused` in a room's record, and `summary`, `owed` and `unrecorded` in a mandate's. No new key, no schema change, no migration. The log holds the same events under the same IDs.
- **Rooms that owe records from before the upgrade are finished at the first start.** `publications` has been stored since 0.4.0, and 0.6.2 finishes a room from its record alone. A room stuck on a refusal is finished too, with the refused record set aside. So is a room that every seat approved and that is still in session.
- **Mandates dissolved before the upgrade are not repaired.** Their record has no outcome and no list of what is owed. A note that was not written then is lost. See decision 5.
- **0.6.2 reading new data.** It ignores the new fields. It finishes a room as it always did, when somebody calls. It never writes an owed note.
- **0.6.2 storing new data.** A repeated `dissolve` stores the mandate without the new fields: the notes still owed are then lost, as on 0.6.2. A room that owes nothing is not stored again, so its `refused` stays. A room that 0.6.2 finishes loses `refused`.
- **Downgrade, then upgrade.** What 0.6.2 did not store again is settled at the next start. Starting the new version once before a downgrade settles everything that can be.

`verification/compat/closings.sh` runs these cases with the published 0.6.2 and the checkout taking turns on one SQLite file. See [Tests](#tests).

### Locks

Order: `closings`, then a gate. No gate is held while waiting for `closings`, and none during an append of a closing.

- **0.6.2** holds `conference_gate` over all the appends of an adjournment, one after another, each of which can wait 30 s for a writer (`CALL_TIMEOUT`). Every conference call that takes the gate waits behind it.
- **Now** a closing holds its gate for one registry read and for one registry write at a time. A slow committee delays other closings and no other call. Limit 6 says by how much.
- A call asks for `closings` without waiting while it holds its gate, and waits for it only after it let the gate go. The task holds no gate while it waits for `closings`.
- A save keeps its gate in the task that writes it. That task takes no lock, so it cannot wait for the one it holds.
- The mandate's save takes `joint_gate` and the personal-grant gate as before. Its second save empties the cache of open mandates once more, which costs one registry read at the next message between committees.

### Cost

| | 0.6.2 | Now |
| --- | --- | --- |
| Registry writes, adjournment | 2 | 2 |
| Registry writes, dissolution | 1 | 2 |
| Registry reads of the record, adjournment | 1 | 3 by the call, 1 or 2 by the task |
| Registry reads of the record, dissolution | 1 | 3 by the call, 1 or 2 by the task |
| Start | 0 | 2 registry reads by prefix |
| Idle | 0 | 0 |
| While a result is unknown | 0 | per record that owes, three registry reads and its owed appends every 15 s |

The reads are by key. The writes of an adjournment, 7 in the test room and 9 with the last approval, are the same as on 0.6.2 (`a_call_and_the_task_write_each_record_once`).

## Senate

Code read, its tests not run. It pins `sins = "=0.6.2"`.

- It calls `adjourn` and `dissolve` once and shows an error to the person. It has no retry of its own to conflict with the server's.
- It reads `ConferenceSummary` and `JointInfo` from JSON and builds neither with a struct literal, so the new fields do not break its build. A build on 0.6.2 reads answers with the new fields.
- No change is needed. To show `owed` and `unrecorded` it would add a line to its mandate listing and its conference view when it moves to the new version.

## Limits

1. **Delivery.** The log holds each record once. Delivering it to an agent belongs to the consumer.
2. **Old dissolutions** keep their lost notes, as above.
3. **Downgrade** with something owed behaves as 0.6.2.
4. **An unknown result is retried without end** while the store fails, every 15 s. A refusal is not.
5. **A store that finishes an append after its writer died** can land a record after the lookup. The record is then in the log and also listed as refused. Not possible with the two built-in stores, as in order-runs limit 8.
6. **Closings are settled one at a time**, under `closings`.
   - One pass over one record holds `closings` for at most about 30 s, however many of its writers do not answer, because the committees are written to at the same time. Measured: an adjournment with three silent writers answers 503 after one timeout (`writers_that_never_answer_cost_one_timeout`). Add the wait for the gate, which the other conference calls still hold over their own appends.
   - An `adjourn` for another room has stored its end by then. It waits for the pass in progress and for the calls queued before it, so about 30 s, and then for its own pass, which takes another 30 s only if one of its own writers is silent. Computed, not measured. On 0.6.2 the same call fails after 30 s while it holds the gate against every other conference call.
   - Written to one after another, a pass would take 30 s for each silent committee: 2 minutes for the four logs of the test room. That is why they are written to at the same time.
   - If this is still too long, the smallest step is to let a call wait a few seconds for `closings` and then answer as it does for an unknown result. Its record is marked, so the task finishes it.
7. **A derived note ID that another event already uses** is reported as unrecorded. The note is not written under another ID.
8. **The sign-off note of a cut last approval** is not written again. The room is closed without it.
9. **Only `adjourn` asks for a room's records.** `signoff`, `rsvp` and `start` on an adjourned room answer 409 and write nothing. The server writes what is owed without them.
10. **A new mark ends the task's 15 s wait.** While a store fails and closings keep coming, the records with an unknown result are tried at each of them, not only every 15 s.

## Tests

In [`tests/closings.rs`](../../tests/closings.rs), each on the memory store and on SQLite, and on the second also when the first fails.

```sh
cargo test --locked --features host --test closings
cargo test --locked --features host --test closings -- --ignored the_task_tries writers_that_never
verification/compat/closings.sh <scratch directory>
verification/compat/closings.sh <scratch directory> released
```

The second line runs the two tests that wait for a timer, about a minute together. The last line builds the same file against the published 0.6.2. "0.6.2" below is that run, with 300 ms for a server to finish on its own (`CLOSINGS_GRACE_MS`).

A fault of 0.6.2 that a person can meet:

| Test | 0.6.2 | Now |
| --- | --- | --- |
| `no_cut_leaves_an_adjournment_unfinished`: both kinds of close, cut at each write, stored or not, then a restart and no call | fails, 28 of 32 cuts per store | passes |
| `no_cut_leaves_an_adjournment_unfinished_while_the_server_runs`: the same cuts, no restart and no call | fails, 28 of 32 | passes |
| `a_caller_that_leaves_does_not_leave_an_adjournment_unfinished`: nothing fails, the caller goes away at each write | fails, 14 of 16 writes | passes |
| `an_adjournment_whose_answer_was_lost_is_finished_without_a_call`: the end is stored, its answer is lost, nothing else fails | fails | passes |
| `a_save_whose_caller_left_does_not_undo_a_later_one` | fails: an answered sign-off is gone | passes |
| `an_owed_adjournment_shows_in_the_room` | fails | passes |
| `a_refused_record_does_not_hold_up_the_others` | fails: 400, and `web` has no report | passes |
| `a_refused_record_is_tried_again_only_when_a_person_repeats_the_adjournment` | fails: 400 | passes |
| `a_record_stored_before_its_committee_was_archived_counts_as_written` | fails: 400, 4 still owed | passes |
| `writers_that_do_not_answer_are_asked_together_and_hold_up_no_other_call` | fails: asked one after another under the gate | passes |
| `no_cut_leaves_a_dissolution_without_its_notes`: cut at each write, then a repeat or a restart | fails, 8 of 12 cuts per store | passes |
| `no_cut_leaves_a_dissolution_without_its_notes_while_the_server_runs` | fails, 4 of 6 | passes |
| `a_caller_that_leaves_does_not_leave_a_dissolution_without_its_notes` | fails, 2 of 3 writes | passes |
| `a_dissolution_whose_answer_was_lost_is_finished_without_a_call` | fails | passes |
| `a_note_that_failed_is_written_later` | fails | passes |
| `an_owed_dissolution_keeps_its_outcome_and_shows_in_the_list` | fails | passes |
| `a_note_refused_by_an_archived_committee_is_reported` | fails | passes |

Tests of the new mechanism. 0.6.2 fails them because it has no task and writes one committee after another, not because of something a person meets:

| Test | 0.6.2 | Now |
| --- | --- | --- |
| `an_idle_server_reads_and_writes_nothing_for_closings`: after the two reads at its start | fails: no read at start | passes |
| `a_mark_whose_save_was_not_stored_costs_one_read` | fails: no task | passes |
| `a_call_and_the_task_write_each_record_once`: write counts of 7, 9 and 4, and no ID handed to a log twice | fails: no task | passes |
| `only_a_repeated_adjournment_asks_the_server_to_write` | fails: `signoff`, `rsvp` and `start` write | passes |
| `a_record_left_with_a_writer_is_written_once_though_its_committee_is_archived_next` | fails: the test waits for four records beside the one held | passes |
| `the_task_tries_an_unknown_result_again_by_itself` (ignored, 15 s per store) | fails: no task | passes |
| `writers_that_never_answer_cost_one_timeout` (ignored, 30 s per store) | fails: nothing finishes the room afterwards | passes |

Guards, which pass on both:

| Test | |
| --- | --- |
| `a_repeated_close_writes_each_record_once` | each record once after any cut and a repeat |
| `a_bearer_withdrawn_before_the_end_is_stored_stores_nothing` | 401, nothing stored |
| `a_bearer_withdrawn_after_the_end_is_stored_does_not_stop_the_records` | |
| `a_dissolved_name_is_not_used_again` | |
| `an_expired_mandate_gets_no_note_until_it_is_dissolved` | decision 4 |
| `a_mandate_dissolved_before_the_upgrade_is_left_as_it_is` | decision 5 |

**Waiting.** A test that waits for the server gives it 5 s and polls, so a pass takes as long as the server does. Where a store has just been repaired the test calls `Runtime::settle_closings`, since the task would wait 15 s. The tests with no trigger at all are the ones about a caller that leaves, a lost answer and a restart. The default set takes about 2.3 s.

**The two versions on one file.** `verification/compat/closings.sh` runs the ignored steps of the module `versions`, in turn by the published 0.6.2 and the checkout:

| Case | Result |
| --- | --- |
| 0.6.2 stores an adjournment and stops before any record. This version starts. | The room is finished with nobody calling. |
| 0.6.2 stores the last approval and stops. This version starts. | The room is closed and finished. |
| 0.6.2 dissolves a mandate and loses a note. This version starts. | Nothing is written and nothing is listed as owed. |
| This version sets a refused record aside. 0.6.2 reads the room and is asked to adjourn it again. | 409, the record is not stored again. After the upgrade the refusal is still listed. |
| This version leaves one record refused and one owed. 0.6.2 is asked to adjourn again. | 0.6.2 writes the owed record and stores the room without `refused`. After the upgrade the refusal is no longer listed. |
| This version leaves an adjournment owed. 0.6.2 is asked to adjourn again. | 0.6.2 writes the records. This version finds nothing owed. |
| This version leaves a note owed. 0.6.2 only reads the mandate. This version starts. | The note is written. |
| The same, and 0.6.2 is asked to dissolve again. | 0.6.2 stores the mandate without the new fields. The note is lost. |

**Each rule broken once.** With the rule taken out of the code, these tests fail. Each was put back afterwards.

| Rule broken | Tests that fail |
| --- | --- |
| A room is marked after its save, not before | `an_adjournment_whose_answer_was_lost_…`, `a_caller_that_leaves_…_adjournment_unfinished`, `a_mark_whose_save_was_not_stored_…`, `only_a_repeated_adjournment_…` |
| A mandate is marked after its save | `a_dissolution_whose_answer_was_lost_…`, `a_caller_that_leaves_…_dissolution_…` |
| A room's save lets go of the gate | `a_save_whose_caller_left_…`, `a_caller_that_leaves_…_adjournment_unfinished` |
| A mandate's save lets go of the gate | `a_caller_that_leaves_…_dissolution_…` |
| No lookup by ID after a refusal | `a_record_stored_before_its_committee_was_archived_…` |
| The records are appended with the caller's credentials | `a_bearer_withdrawn_after_the_end_is_stored_…` |
| The gate is held during the appends | `writers_that_do_not_answer_are_asked_together_…` |
| No `closings` lock | `a_call_and_the_task_write_each_record_once`, both `a_caller_that_leaves_…`, `a_record_left_with_a_writer_…`, `a_record_stored_before_its_committee_was_archived_…` |

**Not shown by a test.** That the lookup cannot miss a record an earlier caller left with a writer. It follows from the writer handling its queue in order, and from an archive asking the writer before it changes anything: no public call puts an archive between the two attempts. `a_record_left_with_a_writer_…` shows the outcome, one record and nothing refused, and passes without the lookup.

## Steps

| Step | Where |
| --- | --- |
| 0. The gate stays with the write | `hub.rs`, `hub/conference.rs`, `conference/review.rs`, `hub/joint.rs`, `ops/mandates.rs` |
| 1. The helper (append, look up, classify), the work sets and the task | a new `hub/closings.rs`, `hub/server.rs`, `host.rs` |
| 2. Rooms: settle in place of `publish_adjournment`, `refused`, the two summary fields | `hub/conference.rs`, `conference/review.rs`, `messaging/conference.rs` |
| 3. Mandates: the fields, the order of a dissolution, settle | `ops/mandates.rs`, `governance/joint.rs`, `hub/joint.rs` |
| 4. Tests | `tests/closings.rs`, `verification/compat/closings.sh` |
| 5. Changelog and `docs/compatibility.md` | |

## Decisions

1. **Option A.**
2. **A refused record** is final for the server. It is tried again when a person repeats `adjourn` or `dissolve`. Not taken: trying again when the committee is unarchived, which needs the task to watch archives.
3. **The visible fields**: `owed` and `unrecorded` in the two answers, and `summary` in a mandate's.
4. **No note when a mandate expires.** Nobody gave an outcome, so nothing is lost, and it needs a timer for the next expiry. The stored shape allows it later.
5. **Mandates dissolved before the upgrade are left as they are.**
6. **A room every seat approved that is still in session** is closed by the task.

## What differs from the proposal

- **The call that decided an end takes `closings` before it lets go of its gate**, if nobody holds it, and the task looks at a marked record under the gate before it asks for `closings`. The proposal had both simply wait for `closings`. The task is woken by the mark, before the save, and would then often be first: the call would wait for the task's pass and answer from what the task did, which is up to 30 s longer when a writer is silent. Asking without waiting keeps the lock order.
- **`signoff`, `rsvp` and `start` no longer finish an adjourned room.** The proposal left them as they were. With the task they are a second path to the same records, and each held the gate over the appends. They answer 409 on an adjourned room, as they do when nothing is owed.
- **The last approval, an `rsvp` or `start` that completes one, and the task close a room in one place**, the settle step. The proposal kept the close in the sign-off and gave the task the rule of a repeated sign-off.
- **`Runtime::settle_closings` is public.** The proposal asked for a way to make the task look now and did not say that a host gets it.
- **A decision record counts as written only with its memory point.** The proposal said "followed by". The stored shape of `publications` is the one of 0.6.2, which lists the decision record and not the point.
- **A stored event under an owed ID counts only if it is the server's own.** The proposal named the case in limit 7 for mandates. The check is the same for rooms.

## Not designed here

Seen while reading, each the same order of a save and then an append:

- A sign-off stores the position and then writes its note. A cut leaves the position without a note until the same sign-off is repeated.
- `rsvp` and `start` write their notes under new IDs. Read in the code, not reproduced: a repeat would write the seat note again and never write the "in session" note.

Known and separate: a repeated conference post is written twice, `put_agenda` has no command ID, a secretary added late, and a claim whose reply is lost.
