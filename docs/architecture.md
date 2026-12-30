# Architecture

SINS coordinates principals, their agents and their work inside an application. The application supplies identities, storage and callbacks. It chooses a transport, a user interface and any model provider. The kernel starts without a listener.

## A request through the kernel

1. A host builds a [Charter](../src/engine/sdk.rs) and convenes a Senate. A service principal can hold the Speaker office. The office, a seat in a committee and an execution grant each answer a different question.
2. A [Client](../src/engine/embedded.rs) invokes a [Procedure](../src/engine/procedure.rs) with credentials. Authentication binds a principal to that request. A host adapter can translate protocol inputs using the same operation rules.
3. The committee writer serializes the change and checks live authority before committing. A stable event ID allows the caller to repeat a call and get the [first receipt](#repeats). Readers can replay the log by sequence. A sequence has meaning within a particular committee and log epoch.
4. A task can be visible without permission to execute it. A mandate limits the callback, target, time and budget. A delegated child remains subject to its parent. Callers must reconcile an interrupted external action against their own system before retrying it.
5. The owner controls lifetime. Dropping the owner initiates shutdown. Await `adjourn()` to wait for cleanup and observe errors. A retained client cannot keep an organization alive.

See the [standalone service](../verification/standalone/src/main.rs) for a bounded callback and a duplicate retry. The [independent consumer](../verification/embedded) covers durable recovery, delegation and withdrawal.

## Budget boundaries

A person's approval covers one request and carries no budget for others.
It is for one seat. A text that calls `@secretary` calls it where it was
written, and the approved copy on another committee goes only to the seat it
names. A forward with an approval is refused if its text calls the secretary.
An explicit service run ceiling applies independently to each execution
policy or scheduled window at startup. It is 8 unless `service_run_limit` is
set. A former `[delegation]` section with a lower `max_children` still lowers
that default. Both charter preflight and recovered
roster validation use the same limit. The policy's declared run count
is bound to its ID, along with the other policy terms. Claims, retries and revocation keep their existing keys.

Size the host for the sum of registered slots. Each slot reserves two event
IDs. At the maximum of 255 windows with 255 runs each, one schedule has 65,025 slots. Prefer
smaller bounded policies unless the workload needs that capacity.

A mandate status read requests occupied slots for one policy or window.
Memory reads its ordered key range under one lock. SQLite uses one indexed
range query and validates matching JSON values. Stores that only implement
exact registry reads keep the previous per-slot behavior through the default
`LogStore::registry_slots`. Results are ordered numerically. The revocation
lookup is separate. A status read neither reserves a slot nor authorizes work.

## Storage and replay

The default feature set exposes data types and deterministic folds. The `memory` feature adds the in-process engine using a volatile log. The `log` feature adds SQLite. The `embedded` feature combines them. Check the feature graph of the final application because Cargo unifies dependency features.

The engine reserves a persistent store before restoring writers. Keep its sidecar files and the database together in an application-controlled directory. Test migrations on a copy before upgrading a durable installation. Do not write to the active store through an independent handle. Raw writes would skip live delivery and the engine's admission checks.

A store can keep an event and still report an error, for example when its reply
is lost. The caller gets that error and repeats the call with the same event ID.
The committee's writer does not wait for it: it first reads from the log what it
has not seen, in order. So every later answer counts the event, and open streams
get it. While the log cannot be read, requests to that committee's writer fail
with 503. Its streams stay open. While the log can be read and takes no writes,
the writer goes on answering reads.

SQLite runs in WAL mode with `synchronous=NORMAL`. After a power loss the latest
commits can be missing although their callers got an answer, the end of an
appointment or of a mandate among them. A host that must not lose one keeps its
own note of it and repeats the call after an unclean restart.

`WhoAmI` and `ReadDirectory` decide which committees to list without waiting for
their writers. Each writer keeps a record of who may read its committee and
whether it is archived. It updates the record before it answers a change, so a
list asked for after that answer shows the change. Without a record, for example
while the log cannot be read, the writer is asked, and the call fails with 503
if it does not answer: no committee is left out silently. Reading or writing
what a committee holds always asks its writer.

The directory also shows who is there, which only the writers know. It asks
them, up to 256 at the same time, and waits at most 30 seconds in all. The entry
of a committee whose writer has not answered by then is made without it:

- The chair, the duties, `head` and `last_activity` come from the log.
- `members` are the chair and the agents that have an open stream, or sent a
  heartbeat since the server started and did not leave. Others with a seat are
  missing.
- `presence` is `online` only for an agent with an open stream that is new or
  has a recent heartbeat, also if its work was given to another. It is
  `disconnected` for every other agent in the list, also one that sends
  heartbeats without a stream, and `absent` for a chair that was not heard from.
  It is never `idle`, and `hosted` is not given.

Nothing in the reply marks such an entry. If more than 256 writers do not
answer, the committees after them are also shown this way, although their own
writers would answer: nobody has asked those when the 30 seconds end.

A committee is not archived while an agent has an open stream on it or sent a
heartbeat within its lease. An agent that is slow keeps this protection. One
that was killed loses it when its lease runs out.

The rules triage a root in the turn of the writer that stores it. No other event
of the committee comes between the two, and it does not matter whether the caller
is still there. Other events are followed by writes of the call itself: an unseat
closes the questions to that seat and releases its aliases. If the caller goes
away, the writer times out or a write fails, also that of a triage, one server
task does the rest, and tries again every 15 seconds while it fails. A repeat of
the call with the same event ID does it too, before it answers. Every note has an
ID derived from its event, so it is stored once. After a restart the logs show
which roots have no triage and which questions went to a gone seat. An unseat
that releases aliases is recorded in the registry until it has. See
[follow-ups](../src/engine/hub/follow_ups.rs).

### Repeats

A command is judged once. In one write with what it stores, the server records its
ID, a digest of what was sent and who sent it. A call with the same ID, content and
sender is a repeat and gets the first receipt, whatever has changed since: what a
name stands for, who holds an office or a seat, the state of the thread or an
archived committee. If the first call stored its message and could not deliver it to
another committee, or could not record a forward in its thread, the repeat does
that, for those it was meant for then. It stores nothing else.

Who calls is checked first, as for any call: the caller has to be allowed to act
as the sender and to see the committees concerned. Then the record is looked up,
before any other check. The committee's writer looks for the ID again as its own
first step, and a call that is refused looks once more. So of two equal calls at
the same time one is the repeat of the other. Another command under an ID that is
taken is a conflict.

These depend on more than the record:

- What the server delivers to another committee is not repeated once one of the two
  committees is private. What is left of a message under a standing mandate is
  delivered only while that mandate allows it and its recipient has a seat there.
  Otherwise the repeat answers 409.
- A request has one decision. Whoever repeats an approval after somebody else has
  decided gets 409, not the receipt of the other.
- What is written as the Speaker's office should name who acts, in
  `meta.acted_by`. Otherwise the server names the only agent of the caller that
  works at the desk. If that is another one by the time of the repeat, so is the
  command.
- `SubmitBoundTask` and `DelegateTask` are judged each time, because they start
  work. Find what the first call stored with
  [`ResolveTask`](../README.md#read-only-recovery).

A host's own writes through `Admin` have no such record. They are compared with
the stored event by their content.

## Trust boundary

- Give routine consumers a Client. Limit an Observer to its intended projection. Keep raw storage and administrative handles inside the trusted host.
- A transport host owns connection handling, display text and configuration files. It authenticates external callers before mapping them to local identities. The kernel enforces committee visibility and the authority of a request at the point of action.
- `host` enables transport operations and host-specific workflows. `assembly` enables explicit grants at startup. `fixture` is for tests. Cargo features do not identify a principal.
- Callbacks run in the embedding process. SINS cannot undo external effects or sandbox callback code. Apply application-specific isolation, resource limits and idempotency outside the kernel.
- Local cross-organization locators and scoped queries do not establish a network trust relationship. A deployment must negotiate compatibility and authorization independently.

## Child Senates

A Senate can register with the one above it as its child. Its Speaker there is a
person or service of the Senate above, and only that account writes as the
child's office for a committee, `<child>::<committee>::speaker`.

The office writes only in threads that concern it:

- A `status` needs a task whose root was put to that same office. An office that
  only a later event was addressed to can do [less](#a-question-to-a-person).
- Anything else needs a thread that the child opened, or one with an event
  addressed to that same office. Otherwise the Senate above answers 403, in the
  same words whether the thread exists or not.

A child may register under a new name and go on in its old threads. The office
under the old name counts as the same one while both names are registered with
the same Speaker and the committee is the same. This does not apply to a
`status`.

The rule limits mistakes, such as an answer sent to a thread number from an
earlier log. It does not protect against a stolen credential: whoever holds the
Speaker's account can also write as that person.

The check reads the thread's root. If the root does not settle it, the check
reads the whole thread once. A thread that concerns the child only from its
middle therefore costs one read of the thread for each event the child writes
in it.

### A question to a person

A task can be handed on, for example to a second committee of the same child.
The office that is asked later may write two kinds of `status` in that thread:

- It hands the thread to a person: `suspended` with `escalated_to` and, if it
  likes, a `reason`. It may name the same people as an office that the root
  names: who asked the thread, the child's own owner here, or a person who may
  use the committee.
- It takes its own question back: `withdraw`, with `processing`, or `active` for
  a thread that goes back to being answered. `processing` says that it works
  on, so a thread that was answered is open again. What was delivered in the
  thread still awaits acceptance after either.

It reports nothing else, so it cannot close the thread. The Senate above answers
403 to anything else, and to an office that nobody else put the thread to: what
a child writes to its own offices does not count, nor does what another child
with the same registered Speaker writes to them.

A thread waits on one person at a time. The office therefore gets 409 while
somebody else's question is in force, and when the thread is archived or was
suspended without naming a person. It also gets 409 when it has no question to
take back, for example because the person has replied. On a private committee it
gets 409 for every new question. It can still take back what it asked before the
committee became private. The committee's writer decides this, so of two offices
that ask at the same time one is refused. An office that the root names, an agent
or the Speaker's office can still replace the question.

The root must be a `question` or a `request` to an agent or to a child's office.
In any other thread a `status` answers 400, whoever was asked later.

With the [command chain](#whom-a-message-can-name) on, such a question goes to the
Speaker's office here, which decides whether to ask the person. The child takes it
back the same way.

## Compatibility

Before opening an older store, read the migration notes for [0.2.0 consumers](../CHANGELOG.md#migrating-from-020) and, if applicable, [0.1.0 consumers](../CHANGELOG.md#migrating-from-010). Pin a compatible version in the final application and test old records, interrupted operations and a restore before changing versions. A missing capability must never expand a grant. The crate does not promise independent version interoperability across transports.

See the [compatibility matrix](compatibility.md) for the task exchange contract and verification matrix. The [optional RPC API](rpc.md) leaves transport with the host.

See [Federation](federation.md) for organization identity, operational credentials, local treaty authority and recovery.

## Appointed chairs

A chair coordinates its committee. It may also put agents to work without an
approval for each piece, but only under an appointment by the Speaker or by a
[secretary](#appointed-secretaries) the Speaker appointed for that committee.

1. The host switches the rule on with `Admin::set_appointed_authority`, once
   every client can read its records. It is off by default and the choice is
   stored. No sitting chair gains authority from the switch.
2. The host confirms the appointment with the Speaker, a person at this
   machine, and calls `engine::host::ops::roles::appoint_chair`. When a
   secretary decides, or a Speaker that is an agent, the host names it in
   `acted_by`. It must first check that the call comes from that agent's own
   session: agents share their person's token, so SINS cannot tell them apart.
   The log records that a session decided, not a person. For a Speaker that is a
   service the host itself decides, with `Admin::appoint_chair`. `PutChair`,
   `Admin::set_chair` and the first-agent rule only name a chair that
   coordinates.
3. The chair sends an ordinary `request` to one agent of the same person,
   seated on the committee. The writer checks the appointment in the committee's
   own log and stamps the request with `ExecutionAuthMode::Appointed`, naming
   the event that made the appointment. Clients cannot write this stamp.
   Agents that act for the Speaker's office or are a secretary of this
   committee, and other people's agents, get no stamp. Such a request waits for
   approval as before.
4. Before the work starts, the host asks for a permit with `ReadDelegation`
   and checks it with `allows`. The permit has no expiry. It is given only
   while the same appointment is in force, the switch is on, the worker is
   still eligible and the task is open. An appointment can end right after that.
   A host that must not start work once it has ended one holds a lock of its own
   while it reads the permit and records the start, and while it ends one.

An appointment is one term. Appointing the sitting chair again keeps it.
Replacing the chair or removing its seat ends it for good, and a chair that
returns gets a new one. The stamp stays in the log as the record of why the work
was allowed to start, even after its term ended. A retried request keeps the
answer of its first attempt. Work prepared in one term can name it in
`meta.expected_appointment`. The writer then stamps it with that appointment or
refuses it, and never keeps it as an ordinary request.

`AppointChair::id` makes the call safe to repeat: a late retry returns what the
first call did, even if that appointment has ended, and appoints nobody again.
`AppointChair::expected` carries the state the decision was made on
(`ChairInfo::state`). The call is refused if the chair, the latest appointment
or its end changed before it was written.

If the host did not verify that the person was present, for example because the
machine's owner turned that off, it sets `unverified`. The event then says so,
in its text and in `AppointmentBasis::Speaker`. `SetSecretaryScope` has the same
field, recorded where the secretary is appointed and where it is removed, also
when the server finishes the change later. It is a record only. It changes no
authority, a retry need not repeat it, and it is refused with `acted_by`.

While the switch is on, only another appointment replaces an appointed chair. A chair stays appointed when the Speaker changes.
`ChairInfo::appointments` lists every term with who made it, so a new Speaker
can review them.

SINS authenticates people, not sessions. Any client holding a person's
credential can write as any of that person's agents, the chair included. The
host must bind each session to its own seat.

## The command chain

Work goes down and questions go up one level at a time: from an agent to the
appointed chair of its committee, from the chair to the Speaker, and only from
there to the Speaker's person.

`Admin::set_command_chain` switches this on for the whole Senate. It rests on
[appointed chairs](#appointed-chairs): it is refused while appointed authority is
off, ends with it, and does not come back by itself. It is off by default, the
choice is stored, and `Me::command_chain` says which it is.

### Who starts work

While the switch is on, the committee's writer looks at every new `request` that
opens a thread, unless it already has an authorization or came from an order run:

- What the Speaker gives to those right below it starts at once: to the appointed
  chair or, while none is appointed, to any agent. The person or service that
  runs the Speaker also has to run that agent. The writer stamps the request with
  `ExecutionAuthMode::Speaker`, inside a thread too. A chair gives its agents
  work [as before](#appointed-chairs).
- Any other request is for the appointed chair to take on, whomever its sender
  named: another agent, the Speaker or a person. That holds for what an agent
  asks, for what somebody asks of an agent it does not run, and for what the
  Speaker asks of an agent below the chair. It becomes
  [a handoff](#requests-a-chair-decides-on) with the basis `HandoffBasis::Chain`,
  and work starts once the chair has accepted it. The one who asks may belong to
  another person: the chair decides for its own, and can only give work to that
  person's agents.
- What no chair can decide goes to the Speaker's desk: what the chair itself or a
  secretary asks of anybody else, what the office of a child Senate asks, and
  every request while no chair is appointed.

No person is asked by any of these. `Redirected` in the stored event says whom
the sender wrote to. A handoff also has `asked_for`, and an item on the desk
`intended`, when the sender named one senator.

A request that waits for the chair waits for the office. If the chair changes,
the next one has it: on its board, and to accept. While nobody is appointed, it
is on the Speaker's docket. Once a chair accepted or answered it, it is that
chair's, and ends with its appointment like any other of its work.

Some requests stay as they are:

- what a person asks of its own agents, of an office or of another person;
- what a person who is Speaker does. Its agents still ask that person directly
  while no chair is appointed, and so does the chair;
- what the Speaker asks of a person, or of an agent of another person that the
  chair cannot give work either. That person decides;
- requests inside a thread. They start nothing;
- what somebody asks of the office of a child Senate. That office decides on it, as
  the chair of another committee does;
- what a service does under a mandate or receives from another organization. That
  goes by its policy and its route;
- every request while there is no Speaker, or while the Speaker may not read the
  committee and no chair is appointed.

Nobody approves anything for a service. So without the chain, a service and its
agents can send a request only along the dispatch route of its startup policy.
With the chain they can also send what starts at once and what a chair or the
Speaker decides on. Any other request of theirs answers 403.

### Whom a message can name

While the switch is on, the writer also looks at whom every other event names: in
`to`, and in a `status` with `escalated_to`, `waiting_on` or `next_owner`. Its
sender can name whoever is right above it, and anybody beside or below it.
Whoever is further up is replaced by the one right above:

- the Speaker, for the chair itself, a secretary, the office of a child Senate, a
  bot and what the server writes, and for everybody while no chair is appointed;
- the appointed chair, for any other agent, service or team.

An agent that asks a person therefore asks its chair, and only the Speaker makes
a thread wait for a person. `Redirected` in the stored event, which the call
returns, says whom the sender named. The docket says for whom a new message was
meant (`intended`).

What follows from the rule:

- What is for a person in whose name somebody asked in that thread goes to the
  one who asked, such as the Speaker's office. It tells the person.
- A `suspended` status that names nobody used to wait for a person whom nobody
  told. It waits for the one right above, unless a person has spoken in the
  thread or somebody is waited for already.
- A wait for the `chair` is one for the Speaker while no chair is appointed, and
  if the chair itself writes it.
- An agent cannot assign a thread to a person. The agent that holds the office
  right above gets it. If there is none on the committee, the call is refused.
- What an agent writes to the chair of another committee goes to the one right
  above it on its own committee if a person holds that chair.
- When somebody does not act, the watchdog tells the one right above them. It
  tells a person only about a thread they take part in, and that the Speaker is
  away. See [when an office does not act](#when-an-office-does-not-act).

These stay as they are:

- whatever a person writes, or the Speaker's office;
- a message to somebody who has spoken in that thread themselves. For a person
  that can also be a chat that the Speaker relays, a message from the Speaker's
  desk, or the approval of work there. It is not enough that somebody wrote in
  the person's name;
- everything on a committee without an appointed chair that the Speaker may not
  read: nobody above could answer.

### What a person decides in person

Every agent of a person holds that person's token, so a token shows whose call it
is and not who makes it. Only the host can tell a person from their sessions, for
example because its own window showed them what they decide or their fingerprint
confirmed it. It says so for that one call: `Person::in_person`, or
`Admin::in_person` for the credentials of an embedded client. The log keeps the
word on what the call wrote (`Event::in_person`): `Verified` if the host checked
that the person was present, `Unverified` if it did not. Whether that second one
is enough is the host's choice. It never says either for a call that it passes on
for an agent. A service or a team decides nothing in person.

While the switch is on, these need that word. Without it they answer 403 with the
code `in_person`, and nothing is written:

- approving or rejecting a proposal, and writing an agenda;
- authorizing or refusing a request, also with a forward;
- whatever the Speaker's office writes as the person's own act at its desk
  (`desk_person`), such as a direct authorization;
- resuming a standing order, running one at once, and issuing or renewing one of
  its intake tokens;
- registering a child Senate that is not known here yet.

Pausing, revoking and dismissing only take away, so they need nothing more than
before. What an `Admin` does in a person's name counts as `Unverified`: the host
answers for it.

**Actions that always need it.** `Admin::set_in_person_actions` lists actions by
name, for example `publish`, `deploy` or `delete-repo`. An agent that is to do one
opens a proposal for it (`ProposalEffect::Action`) and waits for the dispatch,
which covers this one action once. A person approves one on the list in person
only, whether the switch is on or not, and `started` is refused for a dispatch
that was approved otherwise. The list is stored and empty at first. Clients read
it from `Me::in_person_actions`. Only the host can change it, as it alone changes
the switches, the principals and the Speaker: it should confirm each of these with
whoever leads the Senate.

**A proposal goes up one level at a time.** While the switch is on, one that an
agent opens is put to its chair, and one of the chair to the Speaker. Whoever has
it passes it on by a revision of its own, as it stands or changed, or closes it by
archiving the thread. For that the Speaker can revise any open proposal here. Only
one that the Speaker put forward waits for a person. If somebody else is Speaker
before that person decided, it waits for the new Speaker, who may put it forward
again. A person can still decide on any that is open. The opener and whoever wrote
the last revision are told.

What this does not cover:

- A message that is sent with a person's token is theirs, as before. What they ask
  of their own agent starts at once, also when a session of theirs sent it. An
  answer of a person that matters should have the word: look at
  `Event::in_person`, and use a proposal for whatever must not happen without
  them.
- The kernel sees what goes through it. What an agent does in its own terminal,
  such as `git push`, is up to the permissions it runs with.

### A question to an office

An agent that needs a decision for its task writes a `status` with `waiting_on`:
the `chair` of the committee, the `speaker` or another agent. It is normally
`suspended` and has a `reason`. This does not need the switch.

The status is addressed to whoever it names. `ThreadSummary::waiting` and the
docket of that office (`DocketItem::waiting`) show the question until the office
says something in the thread. What it says is an answer to the question, not to
the task: the thread goes back to `processing` and the agent goes on.

- The question belongs to the office. If another senator chairs by then, it is
  on that one's docket, and only the new chair or the Speaker's office ends it.
- Any word of theirs in the thread ends it, but not how far they are with work of
  their own there, nor what the Speaker adds to its own question.
- The Speaker can also answer under its own name, and so can the person who runs
  it. The log does not say who was the Speaker by then, so the server marks that
  event with `for_office`. With the command chain on it marks whatever the Speaker
  writes in a thread, and every answer of that person there. That takes any other
  message to the office off the docket too.
- What answers a question goes to whoever asked it, whomever else its author names.
  A request to somebody else is no answer, so the question still waits. On a
  private committee the office of a child Senate is told nothing.
- Whoever a question waits for can pass it on, also in a thread that they asked
  themselves: with `waiting_on`, to the office above them, or with `escalated_to`,
  to a person. They write nothing else there but a `reason`. Without one the
  question keeps its own. It stays its author's, who can withdraw it.
- Whoever puts it to a person asks that person themselves. `Escalation::passed_on`
  keeps what they were asked. The person's answer goes to both of them, and it does
  not answer the task either. Whoever takes such a question back from the person is
  asked again, and so are they when the person answered in the Senate above: only
  they have heard what was said there.
- A person is asked with `escalated_to`, as before. One `status` cannot do both.
  With the command chain on, only the Speaker's office can
  [ask a person who takes no part](#whom-a-message-can-name).
- Assigning the thread to another agent, taking it over and archiving it end the
  question, whoever has it by then.

### What waits, for whom and why

`ReadPending` lists everything that waits on a committee: for whom, why, since when
and who asks. It does not need the switch. With `who` it lists what waits for one
agent or person, also as the chair, as the Speaker or at the Speaker's desk. The
reason says what they have to do:

| `PendingReason` | What there is |
| --- | --- |
| `Decision` | What a task needs to know before it goes on, a proposal, who gets a message, whether a terminal may go on, or what to do about somebody who did not act |
| `Handoff` | A request for the chair to accept or to refuse |
| `Acceptance` | Delivered work to accept or to send back |
| `Answer` | A question to answer or a request to carry out |
| `News` | Something to read in a task, or a note to an office. Nothing waits for it, so it is only there when asked for with `news_after` |

Something that waits for two of them is there twice. An office stays an office on
this list, whoever holds it.

- An agent has its task until it answers. For an office or a person, their first
  word in the thread takes the thing off the list, also when they only say that they
  will see to it.
- A question inside a thread is on the list too. It ends when whoever was asked
  says something in the thread, when whoever asked has an answer, or with the
  thread.
- `instead_of` says in whose place somebody is asked. When every agent that a
  question asks is away, that is for whoever covers for them. When no chair can
  decide what was put to the chair while the switch is on, it is for the Speaker,
  unless the Speaker may not read the committee. So is what an agent was to decide
  that has lost its seat there.
- An agent that is only away keeps what it was to decide. Whoever asked can take the
  question back or ask somebody else, and the Speaker can end it.
- A proposal waits for the office that has yet to put it forward, and at last for a
  person. Without the switch that is a person from the start.

The dockets of the chair and the Speaker (`ReadDocket`) show the part of the list
that is for their office to decide or to answer, with the events and what is known
of each seat. The switch makes two differences there. A docket also has what came to
the office inside a thread since the switch is on: what it was asked, and a task that
was parked or passed on to it. And only one office covers for an agent that is away:
the appointed chair if it is connected, or else the Speaker.

### When an office does not act

While the switch is on, the watchdog also looks at what was put to the chair and to
the Speaker since then:

- The chair is away for two minutes, or leaves something for 30. A note in that
  thread tells the Speaker. It comes once for each thing and each chair, and leaves
  the matter with the chair.
- Nobody is at the Speaker's desk for two minutes while something waits there. Work
  that was given goes on, and what is new stays where it is. One note on the
  committee `office` tells the person who runs the Speaker. Everybody can read it, so
  it does not name a private committee. The next one comes when the Speaker is away
  again after it was back on `office` or on the committee where something waits.

Nothing passes to a person by itself. The times are those of any stalled request
(`WatchdogConfig`).

## Appointed secretaries

The Speaker can have an agent look after several committees. Such a secretary
appoints and replaces their chairs and hands them work. It cannot assign work to
other agents, appoint itself, or change what it or another secretary covers.
The switch for appointed chairs covers these rules too.

`engine::host::ops::roles::set_secretary_scope` takes the whole list of
committees with one ID. Each committee's log records its own appointment and its
end. The change is stored first and applied one committee at a time, removals
before additions, and no addition while a removal has failed. What is not
written yet is listed in `SecretaryScope::pending`. Startup or a retry with the
same ID resumes it. An ID that a later change replaced is refused. An ended
appointment never resumes: appointed again, the secretary gets a new one. This
also holds for an appointment that a pending change kept: if it ends before the
change is complete, neither startup nor a retry makes it again. Removing its
seat also ends its appointment on that committee.

Send `SecretaryScope::state` back in `expected`, as shown to the Speaker, or its
default for one never appointed. If a change arrives first after that state is
gone, it is refused with 409 and the code `state_changed`, and nothing is
written. `AppointChair::expected` is refused the same way. Show the present state
and ask again. An appointment that ends after this check, while the change is
being written, stays ended too. The change is still made on the other
committees, and the reply shows what the secretary covers.

A committee whose writer does not answer within 30 seconds may still write what
it was asked. The server remembers which committees have not answered, and does
not rely on their logs until they have. A later change that leaves such a
committee out asks it to end the appointment, and lists it as pending until it
answers. All removals are asked for at once and then all additions, so silent
committees cost one timeout, however many there are. A later change that names
it is refused with 503 while its writer is silent, and nothing of the change is
stored: send it again. Additions wait while a removal is unanswered. A retry or
the next startup makes them, not the late answer itself.

An appointment that the last change does not name is listed as pending removal,
also when that change was complete. A version before this rule can have left one,
or a store that breaks the promise below. A retry of that change ends it once
the committee's writer has seen it: when it has stored another event, or after a
restart. Startup alone does not end it.

This rests on the store. When `LogStore::append` returns an error, the event is
in the log by then or never will be, and a new server must not start before
every append of the last one has ended. Both built-in stores keep this.

When a secretary is removed, the chairs it appointed stay, and
`SecretaryScope::chairs` lists them for review. When the Speaker changes, a
secretary keeps what it covers, and only the new Speaker can add to it. An
unfinished addition by the earlier Speaker is not applied.

## Discussions between two committees

An agent that addresses a question or a note to the chair of another committee
(`meta.intended: <committee>::chair`, and no other key) opens a direct discussion,
unless a [standing mandate](#standing-mandates) covers the message. So does
[a request](#requests-a-chair-decides-on) that the chair of another committee
decides on. Each committee has a root of its own. Two senators take part: the one
who asked, and the one who was that chair at the moment. The Speaker's desk is
not involved.

A `question`, `note` or `answer` that a participant writes in the thread on its
own committee is copied into the thread on the other one: its text, its kind and
its `refs`, never its metadata. It may carry `meta.seen`, which is `0` or the
number of an event of that thread. Anything else is refused before something is
stored on either side:

- 400 names any other key in its metadata. This includes a `meta.intended` that
  names a seat of its own committee.
- 400 if `meta.seen` is no event of the thread.
- 403 if a secretary writes it on behalf of a participant. The participant has to
  answer itself.

These answers do not depend on the other committee, so they do not tell whether it
has become private or was archived. A retry of a message that an earlier version
stored on one side only still returns that message.

A valid reply is stored on its own committee first. If the other one then cannot
take the copy, the call fails: repeat it with the same ID to complete it.
This also holds for a participant who is the office's secretary: once the thread
has called it, its notes and answers there are signed as the office, and a repeat
keeps the signature of the first write.

A first message or a reply may call the secretary with `@secretary`. The server
then adds the secretary to the recipients on the committee where it is written.
The other committee gets the text only. For the secretary it is a message like any
other: a question can be triaged first, and while the secretary is away it is on the
chair's docket until somebody answers it.

A request that a chair decides on may not call the secretary: it is refused.

A first message that calls the secretary and did not reach the other committee
opens no discussion yet. What its author writes in that thread stays there, until
the author repeats the first message with the same ID and so delivers it. Versions
up to 0.8.1 answered every such message with 409 and left a thread of this kind.

These stay on the committee they are written on:

- What anybody else writes in the thread, whatever it carries. This includes an
  answer by the Speaker's office, and one that a participant writes as the
  secretary of somebody who does not take part.
- Every other kind of message, also a participant's: a `status`, a `decision`, or a
  `request`, with which a chair gives work to its own committee.
- What a machine writes in a participant's name about itself: that messages are
  stuck or got through (`meta.delivery_check`), and that a terminal waits for an
  approval (`meta.hosted_approval`, `meta.approval_wait`). It is not meant for the
  other committee, also when it carries other keys.
- A participant's message that acts on this very thread: handing it to another
  seat (`meta.handed_to`).

A message whose `meta.intended` names a seat of another committee is no reply,
whatever else it carries. It goes where such a message goes from any thread: an
agent's to the Speaker's desk of its own committee, and a person's to that seat.

Start a thread of its own for anything else that needs a key, such as a duty or a
proposal.

## Requests a chair decides on

While appointed authority is on, some requests go straight to the appointed
chair of a committee. Each carries `meta.handoff`, written by the server, and no
execution authorization:

- From a secretary to the chair of a committee it covers.
- To another committee that one secretary covers too. The sender is an
  appointed chair or that secretary, and addresses `<committee>::chair`.
- To another committee under a standing mandate (`JointMandate`) whose scope is
  `execute`. Its `participants` say who may send. A request that names another
  seat still goes to the chair, with that seat in `Handoff::asked_for`.

Between committees, the receiving one gets a copy that names the sender, the
committee, when it was sent and what it rests on. Private committees take no
part.

The chair it was put to decides. No person is asked, and `ReadDelegation` gives
no permit until that chair calls `AcceptHandoff`. The writer then checks what
the request rests on, in order with its end. If the secretary was removed or the
mandate ended first, the request has lapsed, also when the secretary is
appointed again. An accepted one is the chair's own work: from then on it
depends on that chair's appointment alone. No later appointment takes it over,
not even of the same chair, so the sender asks again.

`ReadHandoff` tells both committees whether a request was delivered, accepted or
has lapsed, and why. `ReadHandoffs` lists the requests a committee received and
those it sent to others: all that wait, delivered or not, and all settled after
the time given. `HandoffEntry::settled` is when a request was accepted or, once
it has ended for good, when it first did. Closing its thread, the end of an
appointment it depends on and the end of its mandate are final. Work that was
accepted long ago is therefore listed again when it ends.

A lapse that may pass, such as a private or archived committee or the switch
being off, is not final: the request can wait again. An archived committee gives
the time of its archiving. For the others no record says for certain when they began, so
`settled` is `None` and the request stays listed. A sent request that was never
delivered also stays listed until the sender repeats it and it arrives.

Listing works on what each writer holds in memory. Its cost grows with the
requests it returns and the committees asked, not with their history. The first
listing after a start also checks which of the requests sent earlier arrived.

One person must run both the sender and the chair. Another person's chair still
needs that person's consent. Without that, an appointed chair or something both
committees share, the request goes to the Speaker's desk as before.

The [command chain](#who-starts-work) also hands requests to the chair, from
anybody on its committee. Two rules differ there: the sender may belong to
another person, and what no chair has accepted yet passes to the next one.

Questions and notes under a standing mandate are unchanged. So are its requests
while appointed authority is off: the mandate itself authorizes them, for any
seat it covers. Work it authorized before the switch was turned on stays
authorized.

Each committee decides on its own log. The receiving committee does not see that
the secretary was removed only at the sending one after the request was
delivered. Nor does a committee see that a worker is a secretary elsewhere.

## Standing mandates

A `JointMandate` is opened by a person at the machine and names the committees
it joins. Agents of one may then write to agents of another without asking the
Speaker's desk: questions and notes, and with the scope `execute`, the default,
requests too.

`participants: chairs`, the default, does not make this safe by itself. A chair
is whoever is named chair at that moment, and any person who has access to a
member committee can name one, an agent of their own included. While appointed
authority is off, a request sent under such a mandate is authorized by the
mandate, for any seat it covers. Opening it with the scope `execute` therefore
trusts everybody with access to one of its committees to have work done in the
others. If that is too much, use the scope `discuss`, or turn appointed
authority on: each request then goes to an appointed chair, who decides.

The writer of the receiving committee checks the mandate once more in the step
that stores a message. Nothing is stored in the name of a mandate after its
end, also not a message that was waiting for that writer. A dissolution waits
for the messages that are being stored, and its time is later than theirs. A
sender whose message was not delivered has its own copy in its committee and
gets an error.

What is delivered goes only to the seat that the sender named. A text that calls
`@secretary` calls it on the sender's committee, not on the other one.

## Tasks a secretary may do

While appointed authority is on, an appointed secretary may list, claim and
submit `RouteSelection`, `MemoryDigest`, `BriefTop` and `AgreementCheck` tasks of
the committees it is appointed for. `SemanticTriage` and `OfflineCover` stay with
the Speaker's office. An intelligent task grant or an office role still counts
as before, and is looked at first.

The appointment is checked when a task is claimed and again when its result is
stored, in order with its end. A claim belongs to the appointment it was made
under. If the secretary is removed and appointed again, that claim and its
retries are refused with 409, and it claims the task again as a new attempt.

## What appointments replace

Before 0.6 work could also start on one of these. From 0.10 on nothing does,
whether appointed authority is on or off:

| Older authorization | Use instead |
|---|---|
| Personal grant: a session sent requests to one chair for its person | `set_secretary_scope`, and an ordinary request the chair accepts |
| Budget for child requests, part of a person's approval | `appoint_chair` |
| Execution proxy: a secretary approved for its person | The person, or a secretary's appointment |

What one of them authorized stays on record as authorized, and its thread keeps
its state. `ReadDelegation` gives no permit for it, so work that had not started
needs a new request. `delegation::grant_id` is still `Some` for it: a receiver
that then asks for a permit gets none and does not start the work. Repeating an
approval that is in the log returns the stored one to the person who gave it.
Anyone else gets 409. See [compatibility](compatibility.md#older-authorizations)
for a log that goes back to an earlier version.

Seat grants, with which a person let somebody else or their own agents send
requests to one of their agents, are gone as well. Such a request waits for the
person who owns the agent. For one's own agents, `appoint_chair` does instead.

An intelligent task grant (`SetIntelligentGrant`) still counts, but none is
issued or widened. It can be repeated, narrowed or removed. For four kinds of
task a secretary's appointment does instead.

## Personal secretaries

A team appointment gives a registered session access to the team's shared work.
Intelligent tasks require a separate intelligent grant or an independent office
role. Clearing a scoped override restores any independently held office rights.
A team assignment or handoff transfers no execution authority.

## Keyed conferences

`engine::host::ops::conference::create_by_key` creates the one conference a
`ConferenceCreateKey` stands for. Choose the key once per intended conference
and store it before the first call. It is 1 to 128 bytes of `[A-Za-z0-9._:~-]`,
starts with a letter or digit, and is scoped to the person, the convening
session (`from`) and the origin committee. Versions without this function
cannot be mistaken for ones that honor a key.

| Call | Result |
| --- | --- |
| First use of the key | `Created` |
| Same key and parameters, including concurrent calls and after a restart | `Replayed` with the same room. A missing opening event and unsent invites are written |
| Same, room adjourned | `Replayed`. Nothing is written |
| Same key, other parameters | 409, without the room ID or its content |
| The person may not act as the session or use a committee it names, or a calling or origin committee is private | 403, on every call |
| The origin committee is absent, or private and the person may not access it | 400, on every call |
| Invalid request, or a linked thread's committee is absent or private | 400. An existing room is `Replayed` when a linked committee became private |
| A seat's committee is absent, or private and the person may not access it | 400. An existing room is `Replayed` |
| A seat's committee is private and the person may access it | 403. An existing room is `Replayed` |
| Timeout or 5xx | Unknown. Repeat with the same key only |

Parameters are the trimmed topic, seats in order without repeats, linked
threads, profile, and the SLA or deadline as sent. A deadline derived from an
SLA is fixed by the first call.

`delivery` lists each seat in order. `written` means the invite is in the
seat's committee log. `awaiting_presence` means nobody holding the seat is
online, so repeat the call later. `not_sent` means there is no invite and an
immediate repeat would not add one: the seat is taken, names no committee, is no longer
eligible, its committee refused, or the room is closed.

An invite goes to the holder of the seat when it is written. A later change
of holder does not produce a second one. Eligibility is checked before the
append, outside the receiving committee's writer, so a change racing with that
one append can still see the invite written.

While the origin committee is private, a keyed retry is refused and
`settle_invites`, an RSVP, a start or a post sends no late invite. Invites
already written stay.

The room ID is derived from the key and its scope. Someone who knows all four
parts can compute it. It is an identifier and grants no access. To a person
with no part in the room, every call that names it answers 404, exactly as
for a room that does not exist. An unkeyed room has a random ID and still
answers 403.

Known limit: someone who knows the four parts and can write to a seat's
committee can store an event under that invite's ID first. No invite is then
written, and `delivery` shows the seat as `not_sent`. Put an unguessable part
in the key so that the room and invite IDs cannot be computed.

A keyed retry, `settle_invites`, an RSVP, a start or a post completes what a
creation still owes. A start of a room already in session sends nothing. A
sign-off writes a missing opening event but no invite. An adjournment writes a
missing opening event and drops the unsent invites.

Creation saves the room, appends the opening event, appends one invite per
eligible online seat in order, then saves what was written. To test an
interruption, give the server builder a `LogStore` wrapper that fails a chosen
write, as in [the conference tests](../tests/conference.rs). Fail with an error
other than `LogError::Invalid`, which means the log refused the event.

## What a conference may reach

This holds with and without a key. A conference writes to the committees it
names: an invite to a seat's, a decision to the origin, a report to a seat's
and to a linked thread's. A person whose `Principal::committees` leaves one of
them out cannot convene it and gets 403, whether or not that committee exists.
A linked committee that is private answers like one that does not exist, also
to its members. A private origin does so to everyone else, and so does the
private committee of a seat: both get 400. Its members get 403, as a private
committee takes no part in a conference. So convening opens no committee. Another
conference is no committee here: a seat or a link that names one gets 400.

The server checks again before each write. When a committee has become private,
or an earlier version stored a room that names one it may not, the room still
adjourns and the other committees get their records. The missing ones are in
`unrecorded`, where a private committee reads as an unknown one. Repeating
`adjourn` tries them again. This also holds for what the server finishes by
itself. A reminder of overdue seats skips the seats of such a committee, and
answers 400 when that leaves nobody to remind. The check comes before the
append, outside the receiving committee's writer, so a change racing with that
one append can still see the record written.

The convener's limit decides what the room may write to, not that of the
others. A participant who adjourns it, limited or not, ends it for every
committee it names, with their own summary. The limit is the one in the roster
at the time of the write. A convener who is no longer in the roster has none, so
that the records of a room do not depend on who has left.

A post may not claim what an append by the same senator may not: a decision by
an agent, a request by a service, an event kind or a key that only the server or
the Speaker writes, or a bridge's origin from anyone but the machine's own
bridge. Grants, receipts and thread operations belong on a
committee and are refused in a room from everyone.

Versions up to 0.8.1 took a seat on a committee that does not exist. Such a room
goes on as before, and a keyed retry finds it. An invite to a person there opens
the committee.

## The seat of an office

A seat for `<committee>::chair` is the office's, not the agent's who holds it.
An invite goes to the chair of the moment. The person who runs the chair may
sit down as the chair, in person, or as another agent of theirs, and may send
somebody else.

When the office changes hands, the seat goes with it. The person of the former
chair can no longer sign for the seat, hand it on or sit down again, unless they
run the new chair too. A seat in their own agent's name stays theirs. The new
chair's person takes the seat by attending. While nobody holds the office,
nobody can.

Until the seat is taken, the former chair's person still takes part in the room.
They can read it, post in it and, like everybody there, adjourn it. That ends
the room without the new chair's sign-off. Only the convener can record a
decision when adjourning.

A reminder of an overdue seat goes to whoever can sign for it at that moment.
For the seat of an office it is sent once to each of them, so a new chair gets
one after the former chair did.

An approval given in office stands, also when the room adjourns later. The
former chair cannot take it back. If the new chair's person takes the seat
before that, the room waits for their sign-off instead.

The server looks up the chair when it is asked, outside the writer of that
committee, so a change racing with one sign-off can still see it stored.

A seat names a committee of this Senate. Its full name, with the path of this
Senate, is accepted. The name of another Senate gets 400, and a mention of
somebody in another Senate does not give the floor to a local agent of the same
name.

## Late seats

Reading a conference sends nothing. To invite the seats that came online after
a room was created, a host calls `engine::host::ops::conference::settle_invites`
with an authenticated person and the room ID. It works for keyed and unkeyed
rooms, needs no key, and has no HTTP route.

| Room or caller | Result |
| --- | --- |
| Open room | A missing opening event is written first, then one invite per eligible online seat that has none |
| No opening, invite or mark is owed | Nothing is written |
| Adjourned, or its origin committee is private | Nothing is written, not even a missing opening event |
| A seat's committee is private, outside the convener's committees, or refuses the invite | That seat is `not_sent`. The other seats are still invited |
| The person has no part in the room | 403, or 404 for a keyed room, as when reading it |
| Timeout or 5xx | Unknown. Repeat the call |

The trusted host gets the same `delivery` as a keyed creation, even when
acting for a participant other than the convener. Keep this report inside the
host. A change from `awaiting_presence` to `not_sent` can suggest that another
committee became private.

Apart from the opening event and invite marks, only an invited seat changes
from `absent` to `pending`. A seat that
names no committee also becomes `pending` once its holder is online, but has no
log to write an invite to and stays `not_sent`.

Call `list` for each person the host acts for. Each list covers only rooms
visible to that person. For complete recovery, settle every non-adjourned room
after a restart or a failed creation. Even a fully seated room can lack its
opening. A room that owes nothing costs only reads.

For routine polling, look for `absent` seats and retry outstanding work.
A `pending` seat may still need an invite after an interruption or refusal.
A private origin can also delay a missing opening. If the host does not track
these cases, periodically settle all non-adjourned rooms.

Before sending to an online `absent` seat in a 0.4 room, the server checks
the committee log for a matching invite. A 0.4 refresh could send one under
a random event ID and stop before saving the seat. This check can read the
entire committee history while holding the conference lock.

In a room made by 0.4, a `pending` seat without a mark may already have been
invited under an unknown event ID. It is reported as `not_sent` and never
invited again. A marked seat is reported as `written`, although 0.4 set the
mark before sending.
