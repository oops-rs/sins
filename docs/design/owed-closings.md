# Owed closing records: an end that is stored gets its records written

Status: design, not implemented. Baseline `main@224c61b`, where the code of conferences and joint mandates is that of 0.6.2. See [Decisions needed](#decisions-needed).

## Conclusion

Adjourning a conference and dissolving a joint mandate both store "ended" in the registry and then append records to committee logs. When the appends are cut short, nothing finishes them.

- **Adjournment.** The room's record keeps the events it owes, with their IDs, so nothing is written twice. But only four calls write them, a restart does not, and a room that owes them reads exactly like a finished one. One committee that refuses its record stops every record after it, on every attempt.
- **Dissolution.** The notes are written only by the call that first stores the end. A failed note is a warning in the server's log and the call answers 200. The outcome the person typed is not stored, so a note that was not written is lost.

Proposed:

1. The record of the end holds what it still owes. For a mandate that adds the outcome and the member committees still owed.
2. One step, run as the server, appends what a record owes. The closing call runs it after its first save. One background task runs it at start, when a record is marked, and every 15 s while a result is unknown. With nothing owed the task sleeps and reads and writes nothing.
3. A record is marked for the task before the save that makes it owe something, and that save keeps the gate until it is stored. So a lost reply or a caller that goes away needs no restart.
4. A refused record is looked up by ID. If the log holds it, it is written. If not, it is set aside in the record with the reason, shown in answers, and not tried again by the server.
5. Two optional fields in answers, `owed` and `unrecorded`, say what is missing and where.

No new event, no change to the log format, no new store method.

## What happens today

Checked in the code and by [`tests/closings.rs`](../../tests/closings.rs) on both stores.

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
- **What finishes it.** `adjourn` by anyone who takes part, `signoff` and `rsvp` by the holder of a seat, `start` by the convener. Not `get`, `list`, `post` (409), `settle_invites`, `escalate`, a keyed creation repeated, the order scheduler or a restart (`probe_which_calls_finish_an_adjournment`).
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
- **Expiry** writes nothing. The status is computed when read. A person who dissolves an expired mandate gets the notes, dated when they did (`probe_an_expired_mandate_gets_no_note_until_it_is_dissolved`).
- **A name is used once.** Opening a mandate under a dissolved name is refused and the record stays as it was (`a_dissolved_name_is_not_used_again`).

## Options

| Option | Result |
| --- | --- |
| **A. The record holds what is owed. One step settles it, from the call and from one task** (proposed) | Covers a restart, a caller that left and a refusal. Works on every store. One more registry write per dissolution. |
| B. Let more calls finish it | A read would have to write. A dissolution has no later call. Nothing happens after a restart until somebody calls. |
| C. One transaction for the end and its records | Needs a new store method. The records go to several logs through each committee's writer, which applies the rules and feeds the streams. |
| D. Work out at start what is missing from the logs | A room's event IDs are random, so they must be stored anyway. A mandate's outcome is in no log. Costs reads at every start. |
| E. Do it in the order scheduler | It works by committee. A mandate has none. |
| F. One stored shape for both | A mandate would store a full copy of its note per committee and show events in its public info. Only the step and the task are shared. |

## Design

### What the records hold

- **Room** (private record). `publications`, as today: the events still owed, with their IDs. New: `refused`, the events a committee refused, each with the reason.
- **Mandate** (`JointCommittee`, public). New: `summary`, the outcome, kept for good. `owed`, the member committees whose log may not hold the note. `unrecorded`, the committees that refused it, each with the reason. The note's text and ID are derived from the record as today.

All are omitted when empty.

### A close

```text
gate     conference_gate or joint_gate
decide   the end, the report or outcome, and what is owed
admit    the caller's bearer, checked last (`auth::admit`). Refused: nothing is stored.
mark     the record, for the task. In memory only.
save 1   The end is decided. The write keeps the gate until it is stored.
         The gate is released.
settle   as the server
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

**The task and a call on the same record.** Both settle under `closings`, so one of them appends. The other waits, loads the record, finds nothing owed and is done after one registry read. A call that waited answers from the record it loaded. If the first left a result unknown, the second tries that record once more.

### The gate stays with the write

Marking early relies on it, and so does every "load, change, save" under a gate once the gates are released sooner and the task writes too.

- **Rooms.** `conference_gate` becomes an `Arc`, each conference call takes an owned guard, and `save_conference` stores through `finish` with a clone of that guard, as `OrderEngine::save` does. `admit` stays before the spawn, because the new task has none of the caller's task-locals. This changes the gate's type, the 8 calls that take it and go on to save, the 11 calls of `save_conference` and the 8 helpers that pass the guard down. The 4 calls that only read take it as they do now. No operation's steps or order change, and each still holds the gate over its own appends as today.
- **Mandates need it too.** `change_joints` already stores in a task of its own, but `joint_gate` is let go when the caller leaves, and `ServerHub::joint` reads the registry without waiting for that write. The task could then load a mandate as not dissolved, drop its mark, and the dissolution that lands a moment later would owe notes until the next start. `joint_gate` becomes an `Arc` and `save_joint` takes the guard into its write. That is the field, `save_joint`, and `dissolve`. `open` inserts in one step and `route` only reads, so neither changes.
- Rejected: a second lock that every save holds and every load takes. Fewer lines for rooms, but two locks where the orders have one.

### Settle

One function per kind, with the same steps. Both use one helper that appends an event and says stored, refused or unknown.

1. Take the `closings` lock. One record is settled at a time.
2. Under the gate, load the record and copy what it owes. Release the gate. A room in session that every seat approved is closed first, by the rule a repeated sign-off applies today.
3. Append each owed record with no gate held, as the server (`auth::consequence`). The committees are written to at the same time, each committee's records in their order.
   - Stored, or already stored: done. A decision record is followed by its memory point.
   - `HubError::Rejected`: the writer applies its rules before it looks for the ID, so this says nothing about an earlier attempt. Look the event up with `LogStore::get_by_id`. Found, and the server's own: done. Not found: refused. The lookup fails: unknown.
   - Any other error: unknown. The rest for that committee waits for the next pass, so a room's opening stays before its report. Other committees go on.
4. Under the gate, load the record again, drop what is done, move what was refused, and save if anything changed.
5. If anything is unknown, keep the record marked for the task.

**The lookup is exact** because only the holder of `closings` appends these IDs, and the refused append was a round trip through that committee's writer. The writer handles its queue in order, so an attempt an earlier caller left there has been handled. This relies on what limit 8 of [order-runs.md](order-runs.md) relies on.

**A closed store** answers an append with `Rejected` too (`"SQLite engine stopped"`). The lookup then fails, so the record stays owed.

### The task

- It uses the `WorkSet` of `src/engine/maintenance.rs`, one set for rooms and one for mandates, with one consumer. It starts and stops with the order scheduler.
- **At start** it reads the registry prefixes `conference:` and `joint:` once each and marks every record that owes something.
- **Then** it waits until something is marked, settles each marked record, keeps those with an unknown result, sleeps 15 s and looks again. A new mark ends the sleep.
- **With nothing owed** it is parked. No timer, no read, no write.
- A running server needs no restart: see [Marking](#marking).

It is not the order scheduler's loop, which works by committee.

### Refusals

A refused record is final for the server. It moves to `refused` or `unrecorded` with the writer's reason and a warning is logged. The task never tries it again, so an archived committee costs nothing.

It is not dropped: the answer and every later read show it. A person who repeats `adjourn` or `dissolve` puts the refused records back as owed and they are tried once more, for example after the committee was unarchived. See decision 2.

### Whose credentials

- `auth::admit` before save 1, in both closes. Adjournment has it today, inside `save_conference`. Dissolution has none: its caller is a local identity today, which carries no bearer, and the check is there for when that changes.
- `auth::consequence` around every append and lookup of an owed record, from the call and from the task. A caller whose bearer lapses after save 1 cannot get a decided record refused. Dissolution appends with the caller's credentials today.
- A repeat by a person is admitted again before it puts refused records back.

### What a person sees

| Type | New field | Meaning |
| --- | --- | --- |
| `ConferenceSummary` | `owed: Vec<CommitteeId>` | Committees a record is still owed to. |
| `ConferenceSummary` | `unrecorded: Vec<{committee, reason}>` | Committees that refused a record. |
| `JointCommittee` | `summary`, `owed`, `unrecorded` | As stored. |

All are optional and omitted when empty. No request and no path changes.

| Call | Answer |
| --- | --- |
| `adjourn` | 200 when no result is unknown, with `unrecorded` if a committee refused. Today a refusal is 400 for good. An unknown result is an error as today, and the server goes on. |
| `adjourn` repeated after the server finished | 409 "already adjourned", as today after a lost last reply. |
| `dissolve` | 200 as today, now with `owed` and `unrecorded`. |
| `dissolve` repeated | 200. The first outcome stands. Refused notes are tried again. |

### Storage

- **New fields**: `refused` in a room's record, and `summary`, `owed` and `unrecorded` in a mandate's. No new key, no schema change, no migration. The log holds the same events under the same IDs.
- **Rooms that owe records from before the upgrade are finished at the first start.** `publications` has been stored since 0.4.0, and a repeat finishes a room from its record alone today. A room stuck on a refusal is finished too, with the refused record set aside.
- **Mandates dissolved before the upgrade are not repaired.** Their record has no outcome and no list of what is owed. A note that was not written then is lost. See decision 5.
- **0.6.2 reading new data.** It ignores the new fields (`probe_a_room_with_unknown_fields_still_loads`, `probe_a_mandate_with_unknown_fields_loads_and_loses_them_when_stored`). It finishes a room as it does today. It never writes an owed note.
- **0.6.2 storing new data.** A repeated `dissolve` stores the mandate without the new fields: the notes still owed are then lost, as on 0.6.2. A room that owes nothing is not stored again, so its `refused` stays. A room that 0.6.2 finishes loses `refused`.
- **Downgrade, then upgrade.** What 0.6.2 did not store again is settled at the next start. Starting the new version once before a downgrade settles everything that can be.

### Locks

Order: `closings`, then a gate. No gate is held while waiting for `closings`, and none during an append of a closing.

- **Today** an adjournment holds `conference_gate` over all its appends, each of which can wait 30 s for a writer (`CALL_TIMEOUT`). Every conference call, reads included, waits behind it. Read in the code, not measured.
- **Proposed** a closing holds its gate for one registry read and for one registry write at a time. A slow committee delays other closings and no other call. Limit 6 says by how much.
- The mandate's save takes `joint_gate` and the personal-grant gate as today. Its second save empties the cache of open mandates once more, which costs one registry read at the next message between committees.

### Cost

| | 0.6.2 | Proposed |
| --- | --- | --- |
| Registry writes, adjournment | 2 | 2 |
| Registry writes, dissolution | 1 | 2 |
| Start | 0 | 2 registry reads |
| Idle | 0 | 0 |
| While a result is unknown | 0 | per owed record, one registry read and one append every 15 s |

## Senate

Code read, its tests not run. It pins `sins = "=0.6.2"`.

- It calls `adjourn` and `dissolve` once and shows an error to the person. It has no retry of its own to conflict with the server's.
- It reads `ConferenceSummary` and `JointInfo` from JSON. A build on 0.6.2 reads answers with the new fields (the two probes parse such answers with the 0.6.2 types).
- No change is needed. To show `owed` and `unrecorded` it would add a line to its mandate listing and its conference view when it moves to the new version.

## Limits

1. **Delivery.** The log holds each record once. Delivering it to an agent belongs to the consumer.
2. **Old dissolutions** keep their lost notes, as above.
3. **Downgrade** with something owed behaves as 0.6.2.
4. **An unknown result is retried without end** while the store fails, every 15 s. A refusal is not.
5. **A store that finishes an append after its writer died** can land a record after the lookup. The record is then in the log and also listed as refused. Not possible with the two built-in stores, as in order-runs limit 8.
6. **Closings are settled one at a time**, under `closings`. Computed from `CALL_TIMEOUT`, not measured.
   - One pass over one record holds `closings` for at most about 30 s, however many of its writers do not answer, because the committees are written to at the same time. Add the wait for the gate, which the other conference calls still hold over their own appends as today.
   - An `adjourn` for another room has stored its end by then. It waits for the pass in progress and for the calls queued before it, so about 30 s, and then for its own pass, which takes another 30 s only if one of its own writers is silent. Today the same call fails after 30 s while it holds the gate against every other conference call.
   - Written to one after another, a pass would take 30 s for each silent committee: 2 minutes for the four logs of the test room. That is why they are written to at the same time.
   - If this is still too long, the smallest step is to let a call wait a few seconds for `closings` and then answer as it does for an unknown result. Its record is marked, so the task finishes it.
7. **A derived note ID that another event already uses** is reported as unrecorded. The note is not written under another ID.
8. **The sign-off note of a cut last approval** is not written again. The room is closed without it.

## Tests

In [`tests/closings.rs`](../../tests/closings.rs), each on the memory store and on SQLite, and on the second also when the first fails. "0.6.2" is this checkout: since 0.6.2 only `src/engine/hub/orders.rs` changed in `src/`. The published crate was not run. "Proposed" is what the design calls for, not a result.

```sh
cargo test --locked --features host --test closings
cargo test --locked --features host --test closings -- --ignored
```

| Test | 0.6.2 | Proposed |
| --- | --- | --- |
| `no_cut_leaves_an_adjournment_unfinished` (ignored): both kinds of close, cut at each write, stored or not, then a restart and no call | fails, 28 of 32 cuts per store | passes |
| `no_cut_leaves_an_adjournment_unfinished_while_the_server_runs` (ignored): the same cuts, no restart and no call. Includes the end that is stored with its reply lost | fails, 28 of 32 | passes |
| `a_caller_that_leaves_does_not_leave_an_adjournment_unfinished` (ignored): nothing fails, the caller goes away at each write, no restart | fails, 14 of 16 writes | passes |
| `a_save_whose_caller_left_does_not_undo_a_later_one` (ignored) | fails: an answered sign-off is gone | passes |
| `an_owed_adjournment_shows_in_the_room` (ignored) | fails | passes |
| `a_refused_record_does_not_hold_up_the_others` (ignored) | fails: 400, and `web` has no report | passes |
| `a_record_stored_before_its_committee_was_archived_counts_as_written` (ignored) | fails: 400, 4 still owed | passes |
| `no_cut_leaves_a_dissolution_without_its_notes` (ignored): cut at each write, then a repeat or a restart | fails, 8 of 12 cuts per store | passes |
| `no_cut_leaves_a_dissolution_without_its_notes_while_the_server_runs` (ignored): no restart and no call | fails, 4 of 6 | passes |
| `a_caller_that_leaves_does_not_leave_a_dissolution_without_its_notes` (ignored): the caller goes away at each write, no restart | fails, 2 of 3 writes | passes |
| `a_note_that_failed_is_written_later` (ignored) | fails | passes |
| `an_owed_dissolution_keeps_its_outcome_and_shows_in_the_list` (ignored) | fails | passes |
| `a_note_refused_by_an_archived_committee_is_reported` (ignored) | fails | passes |
| `a_repeated_close_writes_each_record_once`, `a_dissolved_name_is_not_used_again` | pass | pass: guards |
| `probe_a_room_with_unknown_fields_still_loads`, `probe_a_mandate_with_unknown_fields_loads_and_loses_them_when_stored` | pass | pass, as tests of an old reader |
| `probe_which_calls_finish_an_adjournment` | passes | removed: the server finishes it |
| `probe_an_expired_mandate_gets_no_note_until_it_is_dissolved` | passes | passes unless decision 4 changes it |

The tests that wait for the server give it 400 ms. A result that is unknown is tried again after 15 s, so the implementation needs a way to make the task look now, as `tick_standing_orders` is for orders, and calls it where the tests wait.

To add with the implementation:

- Nothing owed: the task makes no read and no write after its start.
- A mark whose save was not stored costs one registry read and nothing else.
- A call and the task on the same record: each record is appended by one of them.
- A mandate whose save is on its way when its caller leaves is settled without a restart.
- Several writers that do not answer: one pass ends within one timeout.
- A bearer withdrawn after save 1 does not stop the records. One withdrawn before it stores nothing.
- A record a caller left in a writer's queue is found by the lookup.
- A committee whose writer does not answer delays no `get` and no `list`.
- A refused record is tried once more by a repeat and never by the task.
- The published 0.6.2 and the checkout taking turns on one SQLite file, as `verification/compat/order_runs.sh` does.
- Each rule broken once, as in order-runs.

## Steps and size

Rough, in changed lines.

| Step | Where | Lines |
| --- | --- | --- |
| 0. The gate stays with the write. No behaviour changes but the one `a_save_whose_caller_left_does_not_undo_a_later_one` shows | `hub.rs`, `hub/conference.rs`, `conference/review.rs`, `hub/joint.rs`, `ops/mandates.rs` | 70 |
| 1. The helper (append, look up, classify), the work sets and the task | `maintenance.rs`, a new `hub/closings.rs`, `hub/server.rs` | 150 |
| 2. Rooms: settle in place of `publish_adjournment`, `refused`, the two summary fields | `hub/conference.rs`, `conference/review.rs`, `messaging/conference.rs` | 130 |
| 3. Mandates: the fields, the order of a dissolution, settle | `ops/mandates.rs`, `governance/joint.rs`, `hub/joint.rs` | 100 |
| 4. Tests | `tests/closings.rs`, `verification/compat` | 300 |
| 5. Changelog and `docs/compatibility.md` | | 30 |

Step 0 comes first and can be merged alone. Steps 2 and 3 do not depend on each other.

## Decisions needed

1. **Take option A?**
2. **A refused record.** Proposed: final for the server, tried again when a person repeats the call. Smaller: final, with only the committee and the reason kept. Larger: tried again when the committee is unarchived, which needs the task to watch archives.
3. **The visible fields.** Proposed: `owed` and `unrecorded` in the two answers and `summary` in a mandate's. Without them a refusal is only a warning in the server's log.
4. **A note when a mandate expires.** Proposed: not in this change. Nobody gave an outcome, so nothing is lost today, and it needs a timer for the next expiry. The stored shape allows it later.
5. **Mandates dissolved before the upgrade.** Proposed: leave them. The server could look up each derived note ID once and write a note without the outcome where none is found. It would say "outcome not recorded", months late.
6. **A room every seat approved that is still in session.** Proposed: the task closes it, as a repeated sign-off does today. Otherwise it stays in session until somebody calls.

## Not designed here

Seen while reading, each the same order of a save and then an append:

- A sign-off stores the position and then writes its note. A cut leaves the position without a note until the same sign-off is repeated.
- `rsvp` and `start` write their notes under new IDs. Read in the code, not reproduced: a repeat would write the seat note again and never write the "in session" note.

Known and separate: a repeated conference post is written twice, `put_agenda` has no command ID, a secretary added late, and a claim whose reply is lost.
