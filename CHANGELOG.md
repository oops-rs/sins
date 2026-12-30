# Changelog

## 0.10.0 (2026-12-30)

A command chain. With it, work goes down and requests and questions go up one level at a time: from an agent to its chair, to the Speaker, and only from there to a person. It is off until a host switches it on, and it is the same for a Senate that a person, an agent or a service leads. This version also removes configured triggers, batch plans, seat grants and the authorizations that appointments replaced in 0.6.0. A repeated command gets its first receipt in many cases in which it was refused.

No migration is needed, and the threads of an older log keep their state. Before you update, read [Upgrading](#upgrading-to-0100): some of it has to be done with the earlier version. 0.9.2 was not published, and its fixes are in this version.

### Removed

- Configured triggers: the schedules and webhooks in `[triggers]`. A [standing order](docs/design/order-runs.md) does both. It runs on a cron schedule, on items that another system delivers, or on both, and a person approved it. The server does not start while `[triggers]` still names a schedule or a webhook, so none stops without a word. Messages that triggers wrote stay as they are, and a request of theirs that waits for the chair goes on waiting. This removes `sins::trigger`, `ServerConfig::triggers`, `OrderSchedule::parsed`, and `has_hooks`, `webhook` and `manage_trigger` of the host's `Context`. A store no longer compares webhook deliveries: a host that appends them itself gives a repeated delivery the same event ID.
- Batch plans, with which a person approved a list of runs by one agent for another in advance. A [chair under an appointment](docs/architecture.md#appointed-chairs) gives such work to the agents of its person without asking. For one exact step a person can approve an action proposal, and for regular work a standing order. An old log stays readable and its threads keep their state: a run that a plan released goes on, and one that waits for a person goes on waiting. Three things change for a log that has them:
  - A run can no longer report with `meta.batch_receipt`. Let running batches finish before you update, or have the agent answer in the thread.
  - A dispatch that was released but not delivered yet cannot be checked against its plan any more. A receiver should ask the person instead of delivering it.
  - A dispatch that was stored just before a stop, without a verdict, is judged like any other request.

  This removes `sins::batch_plan` with all its items, and `ReadBatchContext`. What actions use as well has a new name and the same JSON: `BatchReceiptPhase` is `ActionReceiptPhase`, `BatchDelivery` is `ActionDelivery`, `BatchProgress` is `ActionProgress` and `BatchStage` is `ActionStage`, without `AwaitingVerification` and `Refused`. `ReconcileReason` has no `ActivityWithoutGrant` any more. `is_agent_request_in_thread` is in `sins::triage`.
- The authorizations that appointments replaced in 0.6.0: personal grants, budgets for child requests on a person's approval, and execution proxies. None has been issued since then, but what an earlier version had issued still counted. Now no work starts on it: `ReadDelegation` gives no permit, and `delegation::grant_id` still tells a receiver to ask for one. Threads that were authorized this way keep their state, and a repeated approval gets its receipt. Before you update, let such work finish. Afterwards it needs a new request. If you may go back to the earlier version, revoke there what should not return. See [what to use instead](docs/architecture.md#what-appointments-replace) and [going back](docs/compatibility.md#older-authorizations). A grant for intelligent tasks still counts.

  This removes `list_grants` and `revoke_grant` in `host::ops::secretary_work`, `secretary_work::SecretaryGrant`, `Admin::set_secretaries_with_proxies` of the `fixture` feature, `ThreadOperation::Delegate` and `RevokeDelegation`, `Delegation`, `DelegationBudget`, `DelegationUsage`, `DelegationPermit::expires_at`, `ExecutionProxyGrant`, everything named `execution_proxies` or `active_execution_proxy` on `SetSecretaries`, `RosterConfig`, `Roster` and `Office`, and `RosterError::ExecutionProxyNotSecretary`. `DelegationPermit::allows` no longer takes the time. The server ignores `execution_proxies` from an older client. `Admin::set_principals` no longer fails because a committee could not record the end of a budget.
- Seat grants, with which a person let somebody else, and also that person's agents, send requests to one of their agents without asking each time. Such a request now waits for the person who owns the agent, also one from another person's agent that a grant covered. A log keeps the grants, and the threads they released keep their state. Before you update, list the grants in force with `ListSeatGrants`: some have no end. Three things follow for a log that has them:
  - A person approves each such request, or a standing order for regular work. For a grant to your own agents, appoint a [chair](docs/architecture.md#appointed-chairs) instead: it gives them work without asking.
  - A request that was released but not delivered yet cannot be checked against its grant any more. A receiver should ask the person instead of delivering it.
  - An earlier version that opens the log again goes on from every grant that was not revoked. See [going back](docs/compatibility.md#seat-grants).

  This removes `sins::seat_grant` with all its items, also at the root of the crate, `ListSeatGrants`, `Admin::seat_grants`, `host::ops::common::seat_grants`, `TriagePayload::seat_grants` and `Roster::human_people`. `deterministic_root_triage` takes the event, the roster and the locale, and `deterministic_relay_request_triage` the chat, the recipients, the roster and the locale.
- `SpeakerDocket` and `close_docket_items`. `ReadDocket` returns the same docket, and `ReadPending` lists what waits for anybody.
- Nobody can write the metadata keys of what was removed, not even the host: `batch_plan`, `batch_plan_revoke`, `batch_dispatch`, `batch_receipt`, `delegation`, `delegation_budget`, `delegation_pending`, `delegation_revoked`, `delegation_usage`, `seat_grant`, `seat_grant_revoke` and `trigger`. Their constants in `sins::meta` are gone. A call answers 403. An older version that opens the log later would take such a key for a grant. Events that have one stay as they are, and a repeat of the command that stored it gets its receipt.

### Added

- An agent can put a decision to the chair of its committee, to the Speaker or to another agent: a `status` with `StatusPayload::waiting_on`. The thread then waits on them (`ThreadSummary::waiting`, `WaitsOn::Decision`) and is on the docket of that office (`DocketItem::waiting`) until it has spoken there. `commission_signal` does not report it to the person who gave the task as blocked. The Speaker can do so under its own name, and so can the person who runs it: the server marks that with `meta::FOR_OFFICE`. What answers a question goes to whoever asked it. Whoever has to decide can pass it on, the chair to the Speaker and the Speaker to a person, also in a thread that they asked themselves. `Escalation::passed_on` keeps whose question that was. See [a question to an office](docs/architecture.md#a-question-to-an-office).
- The command chain, switched on with `Admin::set_command_chain` and off by default. Work goes down and requests go up one level at a time: from an agent to its appointed chair, to the Speaker, and only from there to a person. `Me::command_chain` says whether it is on. While it is:
  - An agent or a service that is Speaker starts its own chair, or an agent while no chair is appointed, by a plain request (`ExecutionAuthMode::Speaker`). `ReadDelegation` gives a permit for it.
  - A request that nobody above its sender gave goes to the appointed chair (`HandoffBasis::Chain`) or to the Speaker's desk, never to a person. `Redirected` keeps whom the sender wrote to. `ThreadSummary::handoff` marks it, and `forwarded_request_state` does not say that it waits for a person's authorization. If the chair changes before one accepted it, the next one can. While there is none it is on the desk (`HandoffLapse::NoChair`).
  - Only the Speaker's office can make a thread wait for a person who has not spoken in it. Whatever else an agent writes to somebody further up goes to the one right above it: a question, a note, an answer, or whom a `status` names in `escalated_to`, `waiting_on` and `next_owner`. A `suspended` status that names nobody waits there too. An agent cannot assign a thread to a person.
  - The watchdog tells the one right above whoever did not act. That includes the chair, for whatever was put to it. When nobody is at the Speaker's desk, what waits there stays, and the person who runs the Speaker is told once.
  - A Senate that a service leads works without any person. The service and its agents can send each request that starts at once or that a chair or the Speaker decides on. Before, they could send only what followed a dispatch route.
  - A person's token does not decide for the person any more: every agent of theirs holds it. Voting on a proposal, authorizing or refusing a request, what the desk writes as the person's own act, an agenda, resuming or running a standing order, issuing an intake token and registering a new child Senate answer 403 with the code `in_person`, unless the host says that the person makes this call themselves.
  - A proposal goes up one level at a time too. The chair and the Speaker pass it on by a revision of their own, and whoever wrote the last one is told of the vote.

  See [who starts work](docs/architecture.md#who-starts-work), [whom a message can name](docs/architecture.md#whom-a-message-can-name), [what a person decides in person](docs/architecture.md#what-a-person-decides-in-person) and [when an office does not act](docs/architecture.md#when-an-office-does-not-act).
- `ReadPending` lists what waits on a committee, for whom, why and since when. `PendingReason` tells what somebody has to decide, accept or answer from what is only new to them. The list also has what no other call showed: a question inside a thread to an office or a person, until it is dealt with. The dockets are views of it. See [what waits](docs/architecture.md#what-waits-for-whom-and-why).
- A host can say that a person makes a call themselves, with `Person::in_person` or, for an embedded client, `Admin::in_person`. The log keeps it: `Event::in_person`, `ProposalRecord::in_person`, `ProposalSummary::in_person`. `InPerson` tells whether the host checked that the person was present.
- `Admin::set_in_person_actions` lists the actions that a person has to approve in person, such as `publish`, also without the command chain. The kernel refuses to approve one by a token alone, and to record that one started whose approval was not in person. `Me::in_person_actions` shows the list.
- `Admin::appoint_chair` appoints a chair for a Speaker that is a service, and `Charter::convene_administered` opens a charter with an `Admin`. Both work with the `memory` feature alone. See [an organization without people](README.md#an-organization-without-people).
- `ChairFold::chair_at` and `appointment_at` say who chaired at an earlier event, and `ThreadObligations` has two new fields: `delivered_by` for who delivered the work that awaits acceptance, and `assigned_since` for when the thread last went to somebody else.

### Changed

- Who may write which metadata key is one table in the server, no longer a dozen lists. The rules are the same. The text of the 403 is now in the same words for every key: it names the key and who writes it. `sins::meta` has a constant for each key. New are `BRIEF_TOP_REVISION`, `BRIEF_TOP_THROUGH`, `CANDIDATE_REFS`, `CONFERENCE_PUSH_TARGETS`, `MANDATE_REVOKED`, `SEAT_REQUEST`, `SECRETARY_DELIVERY`, `SECRETARY_SUMMON`, `SERVICE_RESULT`, `SERVICE_RUN`, `SERVICE_TASK`, `THREAD_OPERATION`, `VERIFIED_ORIGIN` and `WATCHDOG`.
- A root and what the rules say of it are stored together: no other event of the committee comes between them. An agent that reacted at once could get its word in before the thread waited for the person. The events are the same. `Admin::triage_deterministic_root` writes nothing while no Speaker is named: a verdict is the Speaker's word.
- A command and its receipt are stored in one write. They were two, and the server now looks for the receipt first. In a benchmark on SQLite one caller stores 9% more events a second (13,500, was 12,400), and 50 callers at once about as many as before (13,800, was 14,000). The server starts as fast as before.

### Fixed

- A command repeated with the same ID gets its first receipt, whatever has changed since: what an alias or `@secretary` stands for, who chairs or covers the committee, who has a seat, the state of the thread, a joint mandate or an archived committee. It is not judged a second time. Many such repeats answered 400, 403 or 409, also when the first call had stored its message and only the answer was lost. A repeat stores nothing new, except what the first call could not deliver to another committee or record in a thread. That still goes to those it was meant for then, under a joint mandate only while the mandate allows it. Nobody else is called either: send a new message to reach a new secretary. Two things are still refused. The caller has to be allowed to act as the sender and to see the committees concerned, as for any call. And a changed command under an ID that is taken answers 409. `SubmitBoundTask` and `DelegateTask` are judged each time, as before. See [repeats](docs/architecture.md#repeats). This also covers what earlier versions stored. Events without a record of the command, which a host wrote by itself or which are older than 0.1.0, are compared by their content as before.
- Forwarding a thread whose text calls `@secretary` no longer answers 409 after the forward was delivered. The receipt in the thread was missing too. Repeat the call with the same ID to complete such a forward. If the forward also authorizes execution, it is now refused before anything is stored: an approval is for one seat. Send that senator a new request instead. An authorized forward that an older version stored for both keeps both recipients when it is repeated.
- An approval no longer reaches the secretary because the text calls `@secretary`. A request that the Speaker's office sent to another committee with an approval, or that a joint mandate delivered, was stored there as approved for the secretary too. The approved copy now goes only to the seat it names, and the secretary is called where the text was written. An approval that follows later in the thread is refused with 400 if the request went to several: forward it again with the approval. What a mandate delivers calls nobody else, questions and notes included, and can be repeated with the same ID. A repeat answered 409 if the text called the secretary.
- A conference or a joint mandate that ended is completed at once when all its records are stored and only the last save failed. It took up to 15 seconds.
- A question or request in a thread that names nobody asks whoever has the thread by then. After the thread was assigned to another agent, it asked the earlier ones again too, and the watchdog reported them as silent. `RecipientFacts::relieved` is now also set for an agent that had answered before the thread was assigned to somebody else.

### Breaking changes

These come on top of what is listed above as removed.

- These structs have new fields, and a struct literal has to name them: `StatusPayload` has `waiting_on`, `Escalation` has `passed_on`, `DocketItem` has `waiting`, `ProposalRecord`, `ProposalSummary` and `api::ProposalDetail` have `in_person`, `api::Me` has `command_chain` and `in_person_actions`, and `ThreadObligations` has `delivered_by` and `assigned_since`. All of them can be absent from the JSON.
- A `LogStore` of your own has to implement `append_bound`, which had a default that refused. The server stores every command with it. The case `an_event_and_what_it_binds_are_one_write` in `tests/conformance.rs` checks it.
- `WaitsOn` has a new variant, `Decision`. A thread can wait for the chair, the Speaker or an agent to decide, and it is not a person's then.
- `ActionReceipt::phase` is an `ActionReceiptPhase`, and `action_progress` takes an `ActionDelivery` and returns an `ActionProgress`.
- Three enums that already need a wildcard arm have new values: `ExecutionAuthMode::Speaker`, `HandoffBasis::Chain` and `HandoffLapse::NoChair`. A client of 0.9 cannot read the second.

### Changed answers since 0.9.1

Whether the command chain is on or off:

- A command repeated with the same ID: its first receipt, was 400, 403 or 409 if something had changed since the first call.
- A message with a metadata key of a removed feature: 403. The thread operations `delegate` and `revoke_delegation`: 400, also when the same command is repeated.
- Another command under the ID of one that could not be stored: it is stored, was 409. An ID that an earlier version left taken this way stays taken.
- `ReadDelegation` for work that an older authorization started: no permit.
- Changing somebody's secretaries with `execution_proxies`: the field is ignored. A new or wider right answered 403.
- A forward that authorizes execution and whose text calls `@secretary`: 400 and nothing is stored. It was stored, and answered 409.
- A `status` with `waiting_on`: 400 if that is a person, a service, a team, the agent itself or a name that this Senate does not have. The field was ignored.
- A question or request in a thread that names nobody: it goes to whoever has the thread by then, no longer also to those who had it before.
- A 403 about a metadata key: other words. Look at the status and the code, not at the text.
- The server does not start while `[triggers]` has a schedule or a webhook.
- `Admin::triage_deterministic_root`: `None` while no Speaker is named.

What changes once a host switches the chain on is listed above, under Added.

### Upgrading to 0.10.0

1. With the earlier version, before the update:
   - Let work finish that runs under a batch plan, a personal grant, a budget for child requests or an execution proxy. What has not started by then needs a new request.
   - List the seat grants in force with `ListSeatGrants`. Decide who approves such requests from now on: a person each time, a standing order, or an appointed chair for the agents of one person.
   - If you may go back to the earlier version, revoke there what should not return. See [older authorizations](docs/compatibility.md#older-authorizations), [batch plans](docs/compatibility.md#batch-plans) and [seat grants](docs/compatibility.md#seat-grants).
   - Replace the schedules and webhooks of `[triggers]` with standing orders, or let the host send the messages itself, and take them out of the configuration.
2. Remove what your code uses of the removed features, name the new fields where you build one of the structs above, and handle `WaitsOn::Decision`.
3. No SQLite migration is needed. The chain is off after the upgrade, and the list of actions that need a person is empty.
4. Before you switch the chain on:
   - Update every client and every machine. An older client cannot read what the chain writes, and SINS does not see client versions, so the host has to turn older ones away.
   - Let the host say which calls a person makes themselves, with `Person::in_person` or `Admin::in_person`. Without that, nobody can approve anything with their token while the chain is on. Never say it for a call that comes from an agent.
   - Show each person what waits for them with `ReadPending`. A docket is for an office, not for a person.
   - Switch appointed authority on and appoint the chairs. The Speaker decides for a committee without one.
5. Rolling back: switch the chain off first, and let what waits for the chair or the Speaker be finished or closed. An earlier version shows such a thread as suspended and does not say for whom. See [compatibility](docs/compatibility.md#the-command-chain).

## 0.9.1 (2026-12-29)

Fixes for the secretary of the Speaker's office. No event format changes since 0.9.0, and no migration is needed. No public item changes.

- The office's secretary can repeat a note or answer with the same ID after its thread has called it. In a discussion with another committee every repeat of a reply signed as the office answered 409, so a copy that had not reached the other committee could not be completed. In any thread a repeat answered 409 if the thread had called the secretary since the first write, or the reply was signed and the office had got another secretary. The signature no longer makes a repeat a different message: it returns the first receipt, signed as it was stored.
- The office's secretary can forward a thread that has called it. The forward was delivered, but the call and every repeat answered 409.

## 0.9.0 (2026-12-27)

Calls that succeeded without the effect they reported now either have it or are refused. The directory and `WhoAmI` stay available when a committee does not answer.

No event format changes since 0.8.1, and no migration is needed. No public item changes. Some calls that used to succeed are now refused: see [Changed answers](#changed-answers-since-081). Before you update, check two things in your client:

- It adds no metadata key other than `seen` to a question, note or answer in a [discussion between two committees](docs/architecture.md#discussions-between-two-committees).
- It opens a committee before it convenes a conference with a seat there.

### Security

- Convening a conference no longer reveals a private committee through a seat. A seat on a private committee that the person may not access answers 400 `unknown seat committee`, like a seat on a committee that does not exist. It answered 403. Somebody who may access the committee still gets the 403 that says why.
- A service limited by `Principal::committees` can no longer open a committee outside its limit by writing its first message, itself or through an agent it runs. It answers 403, as for a person. A service without a limit is unchanged.

### Fixed

- A worktree run that waits for a machine is not handed out while its order is paused. It goes out after the order is resumed, and other orders' runs do not wait for it. A run that a person started with Run-Now still goes out. The six hours after which a run is given up go on during the pause.
- Run-Now on a paused order takes the place of a run that the pause holds back. It answered 409 as long as that run waited. The held run ends as failed with a note that says why, its matters stay pending and can go into the new run, and the order does not count as failed. Run-Now still answers 409 while any other run is in flight: one that a machine has claimed, that a person started, that is not a worktree run, or whose order is active. See [the design](docs/design/order-runs.md#run-now-over-a-held-run).
- A worktree run that ends after six hours without a claim says "timed out: no machine claimed the run", no longer "timed out: no completion was reported".
- A conference seat on a committee that does not exist is refused. It was accepted, and an invite to a person there opened the committee. Rooms that earlier versions stored with such a seat go on as before, and a keyed retry still finds them.
- `WhoAmI` and the directory no longer fail when one committee's writer does not answer. `WhoAmI` does not wait for it. The directory waits at most 30 s for all such committees together, and shows them from the log and from the streams and heartbeats the server knows: see [architecture](docs/architecture.md#storage-and-replay). If the server does not know who may read a committee, or whether it is archived, and its writer does not answer, both calls still answer 503.
- A reply in a direct discussion with another committee's chair is no longer kept from the other side without a word. A participant's question, note or answer was stored on its own committee only, with an ordinary receipt, when it carried a metadata key other than `seen`, when its `seen` was no event of the thread, or when a secretary wrote it on behalf of the participant. It is now refused and nothing is stored. Send it again without the key, or as the participant itself. What a machine writes there about its own delivery or a waiting approval stays on its committee as before. See [the rule](docs/architecture.md#discussions-between-two-committees).
- A reply in such a discussion that is refused because the other committee has become private no longer completes an interrupted delivery of the first message there.
- A question or note to another committee's chair that calls `@secretary` is delivered. It was stored on the sender's committee only and answered 409. A thread that an earlier version left this way stays local, unless the sender repeats the first message with the same ID. A reply that calls `@secretary` can be repeated with the same ID. It answered 409, also when its copy was still missing.

### Faster

- `WhoAmI` and the directory no longer ask the committees one after another. In a benchmark with 1000 committees `WhoAmI` took well under a millisecond instead of about 30, and the directory less than half the time.

### Added

- An office of a child Senate that a task was handed on to later in its thread can put a question to a person. It may write a `status` that is `suspended` with `escalated_to`, and take that back with `withdraw`. Before, only an office that the root names could, and the question never reached the person's inbox. It reports nothing else on the thread, and what others delivered there still awaits acceptance when it takes its question back. See [a question to a person](docs/architecture.md#a-question-to-a-person).

### Changed answers since 0.8.1

- Convening with a seat on a committee that does not exist: 400, was accepted. Open the committee first, for example by writing to it.
- Convening with a seat on a private committee the person may not access: 400, was 403.
- The first message of a limited service, or of its agent, to a committee outside the limit: 403, was accepted.
- Run-Now on a paused order whose run is held back by the pause: accepted, was 409.
- A question, note or answer of a participant in a discussion between two committees, with a metadata key other than `seen` or a `seen` that is no event of the thread: 400, was stored on one side only. The message names the key. A client that adds a key such as `awaiting_acceptance_by` to answers by itself has to leave it out there. Exceptions are `delivery_check`, `hosted_approval`, `approval_wait`, `batch_plan_revoke` and `handed_to`: a message with one of them is handled as before, and not copied to the other committee.
- The same written by a secretary on behalf of a participant: 403, was stored on one side only. A retry of a message that is already stored still gets its first answer.
- A question or note to another committee's chair that calls `@secretary`, and the retry of a reply there that does: accepted, was 409.
- A `status` of a child's office that was asked later in the thread: accepted for a question to a person and its withdrawal, was 403. It gets 409 while somebody else's question is in force, when the thread is archived or was suspended without naming a person, when it has nothing to take back, and for a new question on a private committee.
- The directory answers 200 where it answered 503 because a committee's writer did not answer. The entry of that committee lists only its chair and the agents heard from since the server started. An agent without an open stream reads `disconnected` there, and none reads `idle`. If more than 256 writers do not answer, the committees after them are shown this way too.

## 0.8.1 (2026-12-26)

Fixes for questions that come from a child Senate. No public item changes since 0.8.0, and no migration is needed. The stored origin of such a question names the child's office in a new field, `child`, which 0.8.0 and earlier ignore: see [compatibility](docs/compatibility.md#origins-from-a-child-senate). Everything else is stored as before.

- Sending on a question that a child Senate's office asked no longer answers 409 `forward id already names a different event` after the forward was stored. The receipt in the thread was missing too. Repeat the call with the same ID to complete such a forward from an earlier version. A new ID sends the question a second time.
- An answer to such a question, when the Speaker's office sent it on, goes back to the child that asked. One that an earlier version stored and did not send back follows at the next start, under the rules for every late answer: not if the question was answered or archived since, or if one of the two committees is private.
- A child's question that names where it came from is no longer refused with 403 because a private committee here has the name of the one below.

## 0.8.0 (2026-12-26)

Security and reliability fixes. The changes were reviewed for who may do what, what happens when a store or a committee does not answer, and what a retry or a restart leaves behind.

No event format changes since 0.7.1, and no migration is needed. The registry holds some new entries and fields, see [compatibility](docs/compatibility.md). Several calls that used to succeed are now refused, and some answers have another status or code: see [Changed answers](#changed-answers) and [Upgrading](#upgrading-to-080). No public item was removed and no signature changed.

### Security

- Only the owner of an agent can grant a batch plan that runs on it. Anyone in a committee could write a plan that named somebody else's agent as the execution seat, and requests under it reached that agent as approved without its owner being asked. Writing such a plan now answers 403. One that an earlier version stored releases nothing: a request under it waits for a person, like one without a plan. The calling seat may still be anybody's agent. A receiver that checks a released request again before it delivers it, with `ReadBatchContext` and `delivery_check`, refuses it, also when the agent got another owner after the plan was written. One that does not check again still delivers what was released before.
- What was revoked stays revoked. A batch plan came back when the person who revoked it left the roster, and a seat grant when the agent returned to the owner who made it.
- A batch plan with a field this version does not know grants nothing. The field was dropped and the plan granted without it, although it may be a limit. A new plan with one answers 400.
- A batch plan releases nothing to an agent that was removed from the committee, and `ReadBatchContext` no longer lists such agents.
- `SeatGrantsPage::delivery_grant` and `allows_delivery` no longer take a request that somebody else sends on a person's behalf, a simulated chat or a bot for the person's own, and release nothing when the verdict passed to them left the request to a person. A Speaker's relay counts as the person's own only with a real chat source, as on the server.
- A change of what a secretary covers is no longer undone by an earlier one that lands late. The server waits 30 s for a committee's writer. After that the request could still be written, also after a later change had been reported complete: a withdrawn secretary came back into office for good, or one that was just appointed again was not in office. The server now remembers which committees have not answered. A later change that leaves one out asks it to end the appointment, and stays in `pending` until it answers.
- The conference seat of a chair follows the office. After a chair change, the person of the former chair can no longer sign for the seat, hand it on or sit down again. An approval given in office stands. The reminder of an overdue sign-off goes to whoever can sign now.
- A revoked standing order stays revoked, and two approvals get two revisions, also when the earlier call timed out or its caller went away.
- No message is stored under a joint mandate after its end. A dissolution waits for messages that are being stored. A request that is still on its way when appointed authority is switched on is not stored either.
- A delegation that ended because the people changed stays ended, also when the log could not be read or written at that moment and the people changed back.
- A child Senate's office (`<child>::<committee>::speaker`) may write in a thread only if the child opened it or an event in it was addressed to that same office. Anything else answers 403, also where the thread does not exist. The stricter rule for a `status` does not change. A child registered under a new name can go on in its old threads while the old name is still registered with the same Speaker and the committee is the same.
- Resolving a name, writing to an intended seat, sending a thread on, naming an alias and naming the origin of a conference no longer reveal a private committee, its seats, aliases or agents to people outside it. The answer is the same as for a committee that does not exist. The suggestions for an unknown senator name people, and only the agents and aliases of the committee it was looked up on. The list of configured triggers leaves out the triggers of a private committee for everybody who may not access it, a secretary's notice shows the message it points to only while its reader may access that committee, and a private office no longer lends its secretary to other committees.
- An answer given while the committee it was asked on, or the asker's committee, is private is no longer relayed to the other one.
- An alias on a committee can be set only by a person who may access that committee. An agent can no longer take the alias of an external bot seated there, and default aliases skip such names.
- A second founder can no longer take over a private committee. A change of visibility is refused with 409 `state_changed` if the committee was opened or its visibility changed in the meantime.
- Pausing, resuming and revoking a standing order, changing an agenda, managing intake tokens, registering a bot and ending a run that another person claimed check who may do it after waiting for their turn, not before. A delivery with an intake token is refused if the token was revoked while it waited. Joining, connecting, sending a heartbeat, using an agent's cursor, declaring a duty and setting an alias check access to the committee again in the same way.
- A person limited by `Principal::committees` can no longer open a committee outside their limit, by writing its first message or by creating it as private. Both answer 403.
- A worktree run that waits for a machine is not handed out once its order is revoked. If the order was approved again in the meantime, the run goes out with the title and prompt it was approved with, not with the new ones.
- A private committee can no longer write to a child Senate by naming its office in `to`, in a new thread or an older one. It answers 403, as `meta.intended` did already. The answer that the Speaker's office gives there for an offline child is no longer addressed to that child, nor to another one that asked. A retry of a message stored before gets its first answer. One message still goes to a child: the server's note that an agent it had asked is gone. It holds no text by a member.
- `meta.intended` no longer gets around the rules for a duty, which are those of the committee the note is written on, or the rule that only a chair may send a request to itself. The agent's own alias, a `senator::*` that stands for it and a mention of the secretary with no other recipient no longer get around that rule either.

### Fixed

- A SQLite write whose caller had gone could land after a later, confirmed write of the same record and undo it. All calls of one SQLite store now take effect in the order in which they were made. Closing a store lets the calls made before it finish first.
- A request or question is triaged also when its caller goes away or the triage cannot be written at first. Unseating an agent closes the questions to it and releases its aliases also then, or when the server restarts in between. A repeat of the call completes it too.
- A seat grant follows the people of the Senate without a restart. After the grants of a committee had been read once, a grant to somebody added later was stored but not listed, released nothing and could not be revoked, and came into force at the next restart. A grant to somebody who is not in the roster now can be revoked too.
- `max_seats_per_owner` and the rule against duplicate duties hold when several agents join, connect, send a heartbeat, use a cursor or declare a duty at the same time. Bots registered at the same time no longer share an alias or exceed their person's limit.
- A conference seat that names another Senate is refused. It was taken for the local seat of the same name, and so was a mention.
- `Admin::set_principals` finishes in every committee even if its caller goes away, and reports an error if a committee could not record the change. Repeat it until it succeeds.
- A standing order or a configured trigger no longer stays silent until a far date after the server's clock was ahead for a while. A scheduled run that already took place early is not repeated. A run recorded as started in the future is given up six hours after the server first sees it.
- A memory digest that was stopped between two of its points is completed when it is submitted again, also one that an earlier version left half written. A point is no longer lost when another event already holds its ID.
- With `Kernel::builder`, a service policy that the store already holds no longer stops the kernel from starting once its deadline has passed. It grants nothing, and `MandateRegistry::expired`, which is new, lists it. `Senate::charter` still refuses such a policy: omit it there.
- A retry of a service run that already ran returns its recorded status after the deadline, and with no chair in place, to the service that made it.
- A task exchange receiver answers `-32001`, not `-32602`, when its own state refuses a correct request, and `-32005` when it stops while it handles one. `-32602` now always means that the document is wrong. Of two equal `task.submit` requests, the one refused because the committee was archived in between gets the ticket of the other.
- A committee can be archived once the lease of an agent that was killed has run out. An agent that is only slow still prevents it.
- Naming the sitting chair again writes nothing, so a service may call `join_as_chair` at every start.
- Closed streams on a quiet committee no longer pile up in memory.
- The directory of one committee no longer waits for the others, and no longer fails when another committee's writer does not answer.
- Opening a SQLite log no longer fails when another connection closes it at the same moment.
- The error about a service policy at startup names the policy, and a refused service run says why.

### Faster

- An open stream no longer reads the store each time it checks its reader, and a check of who somebody is no longer copies the roster. Appends to a committee with many streams, `me`, dockets, briefs and task lists make fewer store reads.
- A long SQLite search no longer holds up all other calls until it ends. Its results and their order are unchanged. The search itself takes longer, most of all while others use the store.
- All removals of a secretary's change are asked for at the same time, and then all additions. Committees that do not answer cost one timeout of 30 s, however many there are.
- `Admin::checkpoint` reads only the key it is asked for, and listing intelligent tasks checks authority once for each committee and kind.

### Added

- The error code `stopped` (`api::code::STOPPED`).
- `MandateRegistry::expired` lists the policies and budget windows whose deadline has passed.
- A host with service authority can keep checkpoints of its own under `host:<name>:<key>` with `Admin::save_checkpoint`. SINS never uses keys that start with `host:`. The names accepted before still work.

### Changed answers

- A Senate that has stopped, or whose SQLite store was closed, answers 503 `stopped`. It answered 503 `internal` or 400. `internal` with 503 now means that a retry may help.
- A batch dispatch from another agent than the plan's caller, or with a wrong recipient, repo, base commit, plan or plan thread, answers 400 and says what does not fit. It was stored and refused, which used up the only ID of that batch. The recipients that count are those it would be stored with. A batch or an action that is not on the plan still goes to a person.
- The revocation of a batch plan must name a plan of the thread it is written in, and a seat grant, a batch plan or a revocation of either may not name a seat of another committee in `meta.intended`. Anything else answers 400. It was answered with success and did nothing. If you revoked a plan in another thread before, revoke it again.
- A change of what a secretary covers that names a committee whose writer does not answer is refused with 503 and stores nothing. Send it again with the same ID. A withdrawal can take 30 s and answer with something in `pending`, if a committee has not answered an earlier change.
- `SecretaryScope::pending` also lists, with `removal: true`, an appointment that the last change does not name. A repeat of that change ends it.
- Resolving a name on a committee the person may not access, and writing to a seat there, answer as for an absent committee: 409 `elsewhere` or 400 instead of 404, and an agent's message goes to the Speaker's desk. A conference with such an origin answers 400 instead of 403.
- Claiming, submitting or failing an unknown intelligent task answers 409 instead of 404. A cancelled one that nobody claimed is removed, and `include_closed` no longer lists it. A text that one memory digest repeats is stored as one point.
- `deterministic_root_triage` needs the agents of the Senate that are not removed from the committee for a batch dispatch too. `ReadBatchContext` lists them in `agents`. The list of `Admin::committee_agents`, which is right for any other request, can be shorter and then refuses dispatches that the server releases. An empty list refuses every dispatch. A host with service authority can call `Admin::triage_deterministic_root`, which chooses the right list. `BatchPlan` no longer deserializes with unknown fields.
- `BatchPlanRevocation::verified`, `SeatGrantRevocation::verified` and `SeatGrantFold` take every revocation that the server stored. They no longer use the `people` passed to them.
- `ReadBatchContext` leaves the plan's execution seat out of `agents` when it no longer belongs to the plan's author.
- A repeated unseat can answer with an empty `removed_aliases` although the first call failed: the server has released the aliases by itself in the meantime.
- A note with `meta.duty` whose `meta.intended` names a seat of another committee answers 400.
- A message that calls the secretary, answered with 503 while the log of the office cannot be read, is not stored. Before, it was stored and only the notice to the secretary was missing. Send it again. Other messages do not depend on the office.
- The list of triggers leaves out those of a committee while the server cannot tell who may read it, and its log says so. If none is left, the list is an error.
- A worktree run whose order is revoked before a machine claims it ends as failed at once, not after six hours.

### Upgrading to 0.8.0

1. Look for code that matches 503 `internal` to notice a stopped Senate. It is now `stopped`.
2. Plans for somebody else's agent stop working. Let the owner of the agent grant them.
3. Compare the last list of committees you confirmed for each secretary with `SecretaryScope::committees`. Earlier versions could leave a complete change that names a committee where the secretary is not in office. The server cannot tell that from a seat that was removed on purpose, so nothing shows it.
4. If you wrote your own `LogStore`: once a later write has answered, an earlier one whose caller left or that failed must be stored already or never be stored. `an_abandoned_write_never_lands_after_a_later_one` in `tests/conformance.rs` checks the dropped ones. Its `epoch` must also stay the same while a server uses it. The server reads it at the start and no longer checks it again.

## 0.7.1 (2026-12-25)

Security fixes for conferences and routed messages. They matter where people or agents share a Senate and may not all see every committee. No API or stored format changes since 0.7.0.

- Security: a conference no longer writes into a private committee. Anyone who could convene a room could link a thread of a private committee and have the Speaker write a report there, or name a private committee as the origin of a room without a key and record a decision and its memory point in it. Creating such a room is now refused: 403 for a private origin, as with a key, and 400 for a linked committee that is private or does not exist, with the same answer for both.
- Security: a conference no longer writes into another conference. Anyone who knew the id of a room, which its invites show, could name it in a seat and have the Speaker write a note there, also when that room was adjourned, or learn how many questions and decisions it holds. Such a seat is now refused with 400, and rooms that have one send nothing there.
- Security: a person limited by `Principal::committees` can no longer convene a conference that names a seat, an origin or a linked thread outside their committees, nor have a message delivered directly to another committee through `meta.intended`. Both answer 403. What a room may write to is decided by its convener's limit, not by that of a participant who adjourns it. See [what a conference may reach](docs/architecture.md#what-a-conference-may-reach).
- Security: a post to a conference room is held to the provenance rules of an append. An agent could post a decision, or a message with a forged execution authorization, bridge origin, or governance or service key, and a service could post a request outside its Speaker policy. These now answer 403, as on a committee. A room also takes no seat grant, batch plan, receipt or thread operation, which have a meaning only on a committee.
- Conferences that already exist are checked before each record of their end is written, also when the server finishes the end by itself. The room still adjourns, the other committees get their records, and the missing ones are listed in `unrecorded`. Repeating `adjourn` tries them again. Records that earlier versions wrote to a private committee stay in its log.
- An open conference no longer sends a reminder to a committee that has become private, no longer tells the room how many questions and decisions such a committee has when a seat is delegated, and does neither, nor sends a late invite, outside the convener's committees. A delegation that does not say on whose behalf is no longer recorded in the name of a chair who took the seat's office later.
- A reminder of overdue seats skips a seat whose committee cannot be reached and still goes to the others. One seat with an absent or archived committee used to stop them all. The call answers 400 only when no overdue seat can be reminded.

## 0.7.0 (2026-12-24)

No log format changes since 0.6.2. The registry entries of a standing order, a conference and a joint mandate can hold new fields. See the downgrade limits for [standing orders](docs/compatibility.md#standing-order-runs) and for [closing records](docs/compatibility.md#closing-records).

- A standing order's run is no longer dispatched twice, and its end is no longer recorded twice. The server wrote a run to the committee's log and then stored the order's state. When the second write failed, its reply was lost, the caller went away or the server stopped in between, the next tick, delivery or Run-Now started the same run again under a new id, or a repeated report added a second completion note, and a run that had ended could later be recorded as timed out. The server now stores what it decided before it writes to the log, and finishes it at the next look at the order, at the latest when it starts. A dispatch that could not be written is dropped if its order was paused or revoked or its committee archived in the meantime. A tick dropped that way runs when the order is resumed. See [the design](https://github.com/oops-rs/sins/blob/v0.7.0/docs/design/order-runs.md).
- After an error from Run-Now, a delivery or a report of a run, the change may have been made all the same. Repeat the call: Run-Now answers 409 and names the run in flight, a delivery answers 200 as a duplicate, and a report answers 409 once the run has ended. Runs that were dispatched twice, or left without an end, before this version are not repaired.
- A bearer that stops being valid while its request waits can no longer claim a run, dismiss a pending matter or end a run that writes no note. These calls had no last check of the bearer.
- A report of a run on an archived committee ends the run. Before, it wrote the completion note and then failed if a matter was waiting for the next run. On an archived committee a due tick and waiting matters wait until it is opened again, and looking at them stores nothing.
- A dispatch and a completion with a note each store the order's state twice, where they stored it once. A look at an order with nothing to do still writes nothing.
- An adjourned conference and a dissolved joint mandate now get their records written. The server stored the end and then wrote the records to the committees' logs: the report, the decision record and its memory point, or one note per member committee. When a write failed, its reply was lost, the caller went away or the server stopped in between, the missing records stayed missing. For a conference they were written only if somebody called `adjourn`, `signoff`, `rsvp` or `start` again. For a mandate they were never written, and the outcome the person gave was lost with them. The stored end now says what it still owes. The call writes it, and if it cannot, the server does: at once when the caller left or the reply was lost, every 15 s while a log cannot be written, and when it starts. Each record is still written once. See [the design](https://github.com/oops-rs/sins/blob/v0.7.0/docs/design/owed-closings.md).
- A conference that owes records says so: `owed` lists the committees still waiting for one, in the answer to `adjourn`, in the detail and in the list. A joint mandate keeps its outcome in `summary` and lists the committees whose note is not written in `owed`. A host that cannot wait for the server's next try calls `Runtime::settle_closings`.
- A committee that refuses a record, for example because it is archived, no longer stops the records of the other committees. `adjourn` answered 400 on every attempt and wrote nothing after the refused record. It now answers 200, and `unrecorded` names the committee and the reason. For a mandate the refusal was only a warning in the server's log. The server does not try a refused record again. Repeat `adjourn` or `dissolve` to have it tried once more, for example after the committee was unarchived. A record that the log already holds is no longer taken for refused when its committee is archived afterwards.
- The last approval of a conference that the server could not turn into an adjournment is no longer left as it is. The room stayed in session with every seat approved until somebody called again. The server now closes it, also when it starts.
- A change to a conference or a mandate that its caller gave up on is finished before the next one starts. With SQLite such a change could be stored after a later, confirmed one and undo it: a sign-off that was answered could be gone. Like the changes listed under 0.6.2, each now keeps its lock until it is stored.
- An adjournment asks the committees for their records at the same time and no longer holds up other conference calls while it waits. One committee that does not answer costs one timeout of 30 s, where each cost one, one after another, with every other conference call waiting.
- `signoff`, `rsvp` and `start` on an adjourned conference answer 409 whether or not its records are written. They used to write what was owed. `adjourn` repeated still does, and answers 409 once nothing is owed or refused.
- A dissolution stores the mandate twice, where it stored it once, and its notes are written as the server, not with the caller's credentials. An adjournment makes the same writes as before. Each reads its record three times, and the server once or twice more. A server with nothing owed reads the conferences and the mandates once when it starts and then nothing.
- Conferences that 0.6.2 or earlier left with records owed, or approved by every seat and still in session, are finished at the first start. Mandates dissolved by an earlier version are not: their record does not hold the outcome, so a note that was not written stays lost.

### Breaking changes

- `ConferenceSummary` gains `owed` and `unrecorded`, and `JointCommittee` gains `summary`, `owed` and `unrecorded`. Neither type is `#[non_exhaustive]`, so code that builds one with a struct literal has to name them. Code that reads them, or gets them from JSON, is not affected: the fields are optional and left out when empty.
- `signoff`, `rsvp` and `start` on an adjourned conference always answer 409.
- An adjournment that a committee refuses a record of answers 200, where it answered 400. Read `unrecorded` to see the refusal.

New are the type `conference::Unrecorded` and, for hosts, `Runtime::settle_closings`.

### Upgrading to 0.7.0

1. Name the new fields where you build a `ConferenceSummary` or a `JointCommittee` with a struct literal.
2. After `adjourn` or `dissolve`, read `unrecorded` for the committees that refused a record, and `owed` for those the server is still writing to.
3. No SQLite migration is needed. The first start may write records that earlier versions left out of the logs, and adjourn conferences that every seat had approved.
4. Rolling back: first start 0.7.0 once with logs that can be written, and stop it, so that nothing is staged or owed. See the limits for [standing orders](docs/compatibility.md#standing-order-runs) and [closing records](docs/compatibility.md#closing-records).

## 0.6.2 (2026-12-23)

No API or stored format changes since 0.6.1.

On the first start, answers that earlier versions failed to pass back are passed back if they are still wanted. Several can arrive at once.

- A message between committees no longer reads every standing mandate ever stored. The server keeps those that have not ended in memory and reads them again after one is opened or dissolved. It still confirms the one it uses in the store. Stored data is unchanged.
- Naming another committee, as a message to it does, no longer asks every committee whether it is archived. Only the answer that there is no such committee still reads the whole list.
- Reading a committee's threads checks access only to the committees its threads link to, and a docket, one agent's threads and the watchdog no longer copy every finished thread. `ReadThreads` without a filter still returns every task thread, so its reply grows with them.
- Changing which committees a secretary covers reads each committee once, not four times. Startup reads them once for all the changes it resumes. Stored data is unchanged.
- A server keeps a finished task thread in about half the memory. Stored data and the API are unchanged.
- An event that the store kept, though it reported an error, now counts at once. Before, if something else was written first, the committee's writer ignored the event until a restart, also after a retry was confirmed. A request closed that way could still start, and one delivered that way could not be accepted. The caller still gets the error and repeats the call. Such an error no longer closes the committee's open streams. If the log cannot be read either, calls to that committee fail with 503 until it can.
- A change that its caller gave up on, for example because the connection closed, is now finished before the next one of its kind starts. With SQLite, such a change could still be stored after a later, confirmed one, so that a restart brought it back. This applies to the authority switch, aliases, secretaries and execution proxies, limited task grants and the state of standing orders.
- An answer to a question that the Speaker's desk forwarded is no longer lost if it could not be passed back at first. Repeating the answer passes it back, and so do the next answer in that thread and the next start. It is not passed back if, after it was given, the asker's thread was answered or archived, or either committee changed who may read it. While the asker's committee is archived, the answer waits. The first start with this version also passes back such answers from earlier versions.
- The documentation of `ThreadSummary::is_authorized` now says that it reports what was recorded, not whether work may start now.

## 0.6.1 (2026-12-23)

No API or stored format changes since 0.6.0.

- A registry lookup by prefix on SQLite reads only the entries that match. It used to read the whole registry, for example on each request between committees while appointed authority is on. Stored data is unchanged.
- On SQLite, a person whose name is not ASCII now sees the work of their secretaries, and its reminders are delivered. The lookup confused letters with bytes and found nothing. Work stored earlier appears after the upgrade, with any reminder still pending.

## 0.6.0 (2026-12-23)

- The Speaker can appoint a chair that may put its person's agents to work without an approval for each piece. The committee writer records the appointment with the work it allows, and refuses new starts once the appointment ends. This is off until a host turns it on with `Admin::set_appointed_authority`. Appoint with `engine::host::ops::roles::appoint_chair`. See [appointed chairs](docs/architecture.md#appointed-chairs) and the [upgrade and downgrade limits](docs/compatibility.md#appointed-chairs-and-secretaries).
- `AppointChair` carries an ID that makes a retry safe and, if wanted, the state the decision was made on. A late retry never appoints again. Work can name the appointment it was prepared under in `meta.expected_appointment`, and is refused under any other.
- `SetSecretaryScope` can carry `expected`, the state the decision was made on (`SecretaryScope::state`). A decision on an older state, here or in `AppointChair`, is refused with 409 and the new code `state_changed`.
- `AppointChair` and `SetSecretaryScope` have `unverified`, for a host that did not verify that the person was present. The appointment, or the removal of a secretary, then says so in the log. The end of a secretary's appointment also records who removed it.
- A Speaker that is an agent can appoint in its own session, which the host vouches for. The log says that a session decided.
- The Speaker can appoint secretaries for named committees with `engine::host::ops::roles::set_secretary_scope`. A secretary appoints their chairs and hands them requests. A chair may start on one once it accepts it with `AcceptHandoff`. See [appointed secretaries](docs/architecture.md#appointed-secretaries).
- Committees that share a secretary or a standing mandate can send each other requests without the Speaker's desk. The receiving chair decides. See [requests a chair decides on](docs/architecture.md#requests-a-chair-decides-on).
- An appointed secretary may do the routing, digest, brief and agreement tasks of the committees it is appointed for. A claim ends with the appointment it was made under. See [tasks a secretary may do](docs/architecture.md#tasks-a-secretary-may-do).
- `ReadHandoff` tells both committees whether such a request was delivered, accepted or has lapsed, and why. `ReadHandoffs` lists those a committee received or sent that still wait or were settled after a given time. See [requests a chair decides on](docs/architecture.md#requests-a-chair-decides-on).
- While it is on, `PutChair`, `join_as_chair` and `Admin::set_chair` cannot replace an appointed chair. They never give a chair authority.
- An execution mode this version does not know no longer fails to decode. It is kept as written and authorizes nothing.

### Breaking changes

- While appointed authority is on, a standing mandate (`JointMandate`) no longer authorizes requests. They go to the receiving committee's appointed chair, who must accept them, or to the Speaker's desk if it has none. Questions and notes are unchanged, and so is everything while it is off.
- The authorizations that appointments replace are no longer issued or widened, also while appointed authority is off. Until a host turns it on, a person approves each request. See [what appointments replace](docs/architecture.md#what-appointments-replace).
  - Removed: `issue_grant`, `issue_tenure_grant` and `dispatch` in `host::ops::secretary_work`, `PreviewDelegation`, `AuthorizationPreview`, `ThreadOperation::ConfirmAuthorization`, `DelegationPolicy`, `ServerConfig::delegation`, `delegation::DEFAULT_LIMIT` and `delegation::DEFAULT_TTL_SECS`. Approve with `ThreadOperation::Authorize`.
  - A person's approval carries no child budget.
  - An execution proxy approves, refuses and forwards nothing. Proxy rights and intelligent task grants can only be repeated, narrowed or removed.
  - What the log holds keeps its terms until it expires, is revoked or loses its Chair, and `list_grants`, `revoke_grant` and `RevokeDelegation` remain. An unused slot of a personal grant can no longer be used.
  - A configuration with a `[delegation]` section still loads. Its `max_children` still lowers the default service run limit, and a warning says that the rest has no effect.
- `DelegationPermit::expires_at` is now `Option<DateTime<Utc>>`. It is `None` for work under an appointment, which lasts until the appointment ends.
- `ExecutionAuthMode` gains `Appointed` and `Unknown`. `ThreadSummary::execution_auth` can hold an unknown mode, so ask `ThreadSummary::is_authorized` instead of testing whether it is present.
- `ExecutionAuthMode`, `ThreadSummary`, `DelegationPermit`, `ChairInfo` and `ChairPayload` are non-exhaustive. Build a `ChairPayload` with `ChairPayload::new`.
- `ChairInfo` gains `appointments` and `secretaries`, and `Me` gains `appointed_authority`.

### Upgrading to 0.6.0

1. Replace calls to the removed functions. A person approves with `ThreadOperation::Authorize`, or the Speaker appoints a chair or secretary once appointed authority is on. See [what appointments replace](docs/architecture.md#what-appointments-replace).
2. Handle an `expires_at` of `None` in `DelegationPermit`, add a wildcard arm when matching `ExecutionAuthMode`, build a `ChairPayload` with `ChairPayload::new`, and test authorization with `ThreadSummary::is_authorized`.
3. No SQLite migration is needed. Authorizations issued by earlier versions keep their terms until they end, but an unused slot of a personal grant can no longer be used.
4. Appointed authority is off after the upgrade, and no sitting chair gains authority. Upgrade every client before turning it on. SINS does not see client versions, so the host has to turn older ones away.
5. Rolling back: until appointed authority has been turned on, the log can go back to 0.5.0, where older authorizations still in force work again. Once it has been on, turn it off and let work under it finish or stop first. See [compatibility limits](docs/compatibility.md#appointed-chairs-and-secretaries).

## 0.5.0 (2026-12-22)

- A trusted host can create a conference under a caller-chosen key with `engine::host::ops::conference::create_by_key`. Repeat the call with the same key after a timeout, a lost reply or a restart to get the same room and complete its missing opening event and invites. See [keyed conferences](docs/architecture.md#keyed-conferences). `KeyedOutcome` and `InviteDelivery` are non-exhaustive, so match them with a wildcard arm.
- A person with no part in a keyed conference gets 404 from every call that names it, the same answer as for a conference that does not exist. Unkeyed conferences still answer 403.
- An interrupted conference creation no longer loses invites. Opening and invite events have fixed IDs, and an invite is marked sent only after it is in the log.
- Listing or reading conferences no longer writes. A trusted host can invite the late seats of any room, keyed or not and including rooms made by 0.4, with `engine::host::ops::conference::settle_invites`. This replaces the invites that 0.4 sent when a conference was read: a host that relied on polling must now call it. It reports delivery for each seat and repairs missing openings and invite marks. After a restart, settle every accessible non-adjourned room, including fully seated rooms. See [late seats](docs/architecture.md#late-seats).
- A seat that comes online late is also invited by a keyed retry or by the next RSVP, start or post, and shows as `absent` until then. Those writes also invite the late seats of a room already in session, which 0.4.0 left uninvited. In a convening room, late seats are invited by `settle_invites`, another seat's RSVP, a start or a keyed retry. A sign-off writes a missing opening event but sends no invite.
- One committee refusing an invite no longer stops the invites to the seats after it. A keyed creation reports that seat as `not_sent`. Unkeyed creation still answers 400 for the refusal, although the room exists and the other seats are invited.

No storage migration is required. Existing conferences load unchanged. Before inviting an absent seat in a 0.4 room, the server checks for an invite written before an interrupted seat update. An unmarked pending seat in a 0.4 room is never invited again. An older server drops the new fields when it rewrites a conference. A later keyed retry of that conference is refused with 409 and recovers nothing. `settle_invites` still invites its `absent` seats, but not a missing opening event or a `pending` seat whose invite was never sent.

### Personal Secretary grants

These were prepared as 0.4.1, which was not released.

- `issue_tenure_grant` issues a personal Secretary grant that ends with the Chair's current tenure. After any change of Chair no slot of that grant can be used, even if the same Chair returns. It requires an explicitly appointed Chair. The committee writer takes the personal gate, reads the log epoch and checks whether the caller is still waiting. If the caller has gone, it writes nothing. Cancellation or timeout after that check can still leave a committed grant or a bare ID reservation. Grants from `issue_grant` keep their 0.4.0 meaning and storage. See the [downgrade limits](docs/compatibility.md#personal-secretary-authorization).
- `list_grants` lets a trusted local host list the calling person's own registered, unexpired personal grants on current team sessions, including unused and exhausted ones and tenure-bound grants whose tenure has ended. It is a reading, not an authorization. Dispatch and the delegation permit still decide.
- The engine's generic registry write now rejects personal grant records. Only `issue_grant`, `issue_tenure_grant`, `revoke_grant` and dismissing the Secretary session change them. This was not reachable from production callers in 0.4.0.
- After an uncertain explicit chair appointment the committee writer now rebuilds from the log, as it already did for seat changes in 0.4.0. If the appointment committed but the store lost its reply, the caller still gets 500. Calls queued behind it can receive 503. Once rebuilt, the writer refuses permits from an ended tenure. Previously it could keep granting them and admit new roots under the old Chair until restart. Retry reads after a 503. Before issuing another dispatch, let pending calls finish and check the history for the original grant ID and slot. An implicit fallback Chair (first agent or creator) can still lag the log after an uncertain commit and cause refusals until restart. Tenure-bound grants require an explicit Chair.

### Verification and documentation

These change no library code.

- `verification/exchange` adds a loopback host, the shared host contract (`HOST.md`), the S6.3 recovery gate and one test for each compatibility ablation. Set `SINS_EXCHANGE_HOST_CMD` to run the loopback and ablation suites against another host.
- `verification/peer` adds an independent Python receiver built from the documents, for S6.4.
- `docs/rpc.md` now says how a request through an unexported destination is refused: SINS answers `-32001`, and another receiver may answer `-32002` for an already bound ID.
- CI's legacy loop runs `cargo test` on `verification/exchange`, so the new suites run once per published version.

### Upgrading to 0.5.0

1. Add a wildcard arm when matching `KeyedOutcome` or `InviteDelivery`. Both are `#[non_exhaustive]`.
2. A host that relied on reading a conference to invite late seats must now call `settle_invites`, retry a keyed creation, or rely on the next RSVP, start or post. After a restart, settle every room that is not adjourned. See [late seats](docs/architecture.md#late-seats).
3. Give conference keys an unguessable part. See [keyed conferences](docs/architecture.md#keyed-conferences).
4. Calls queued behind an uncertain chair appointment can now receive 503. Retry reads. Settle a dispatch by its grant ID and slot in the history before issuing another.
5. Rolling back: 0.4 refuses tenure-bound grants, and a 0.4 server that rewrites a keyed conference record drops its key, so later keyed retries get 409. Revoke every personal grant before rolling back to 0.3 or earlier. See [compatibility limits](docs/compatibility.md#personal-secretary-authorization).

## 0.4.0 (2026-12-19)

- A trusted local host can issue and revoke a personal Secretary grant and dispatch a bounded Chair request. A grant binds one appointed session to a specific committee and Chair. The existing child budget, expiry and live delivery checks still apply.
- Dispatch returns a durable receipt. Check a fresh permit before execution. The committee writer reuses authorization reads within a single admission.
- A Speaker's personal team membership no longer implicitly grants intelligent task access. Retain separately granted intelligent tasks or an independent Desk role where appropriate.

### Upgrading to 0.4.0

1. From 0.2, apply the [0.3 source changes](#migrating-from-020) as well. No intermediate installation or SQLite migration is required for the tested storage paths.
2. Handle the new `ExecutionAuthMode::PersonalSecretary` variant in exhaustive Rust matches. Use its provenance badge. Keep the actual session distinct from the authorizing person.
3. Upgrade typed readers first. Keep personal dispatch disabled until every consumer can handle the new mode, including pending work restored after restart. See [compatibility limits](docs/compatibility.md#personal-secretary-authorization).
4. A personal root carries its own budget. Hosts that only inspect follow-up notes for direct grants must also check the root and query its live permit before enabling Chair delegation.

## 0.3.0 (2026-12-19)

- Deterministic seat triage records structured grant matches. Service dispatch, execution, secretary proxy and triage paths share internal checks.
- Hosts can set a per-policy service run ceiling independently of human Chair delegation.
- Built-in stores batch mandate status reads. Custom stores inherit the exact-read fallback and may override `LogStore::registry_slots` for efficiency.

### Migrating from 0.2.0

**Rust source changes.** Update struct literals and exhaustive patterns. For ordinary `TriagePayload` literals add `seat_grants: None`. For trusted seat decisions use `sins::seat_grant_triage` with the matched grants. For `sins::engine::ServerConfig` literals add `service_run_limit: None` to keep the old limits. The constructor already does this.

**Mixed versions.** No SQLite migration is required. Retain both `meta.triage.seat_grants` and the original English or Chinese reason. Older readers depend on the reason and may drop the structured field on reserialization. Forward raw metadata unchanged. New readers use legacy text for agent delivery only when the field is absent. See [seat-grant evidence](https://github.com/oops-rs/sins/blob/v0.9.1/docs/architecture.md#seat-grant-evidence).

**Budget and rollback.** Without an override the ceiling remains `min(delegation.max_children, 8)`. Set `Charter::service_run_limit` once or supply the top-level runtime setting. Increasing the ceiling preserves bound terms and spent slots. Lowering it below a registered policy's `max_runs` prevents startup. Before rolling back, remove registrations that exceed the old ceiling or must remain disabled. Older hosts may ignore a restrictive new setting, including zero. See [service execution budgets](README.md#service-execution-budgets).

## 0.2.0 (2026-12-18)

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
