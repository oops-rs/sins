/// `binding` events: the [`BindingPayload`](super::BindingPayload).
pub const BINDING: &str = "binding";
/// `status` events: the [`StatusPayload`](crate::task::StatusPayload).
pub const STATUS: &str = "status";
/// On a note a machine writes about its own delivery of a thread's
/// messages to one of its senators: `{state: "stuck" | "through", seqs,
/// …}`. Never itself reported as undelivered.
pub const DELIVERY_CHECK: &str = "delivery_check";
/// True on a hosted approval notice. Its archive status carries the
/// root's event ID under the same key, pinning it across log epochs.
pub const HOSTED_APPROVAL: &str = "hosted_approval";
/// The local relay thread and bounded prompt label associated with a hosted approval.
pub const APPROVAL_WAIT: &str = "approval_wait";
/// On the status that archives a hosted approval notice: why the wait
/// ended, one word (`answered`, `typed`, `tool_ran`, `resolved`,
/// `turn_ended`, `prompt_gone`, `session_ended`,
/// `conversation_changed`). The status itself stays a bare archive,
/// which is all the server takes for a notice; the words are the
/// event's body.
pub const APPROVAL_CLOSED: &str = "approval_closed";
/// A child forwarded a question for this person on its originating thread.
pub const RELAY_ASKED_PERSON: &str = "relay_asked_person";
/// On a person's note that they answered a hosted session's permission
/// prompt from outside its terminal: `{decision, runtime, session_id}`.
pub const PROMPT_ANSWER: &str = "prompt_answer";
/// The Speaker's triage verdict, a
/// [`TriagePayload`](crate::task::TriagePayload): on a Speaker `note` in
/// the root's thread, or inline on a Speaker relay. Speaker only; the
/// server refuses the key from senators. See [`crate::task`].
pub const TRIAGE: &str = "triage";
/// `note` from the Speaker: the committee's
/// [`OutputLevel`](crate::task::OutputLevel). Speaker only.
pub const OUTPUT_LEVEL: &str = "output_level";
/// A person's message in an existing thread, written through a
/// developer-machine tool (`senate reply`, the app's answer, `ask`,
/// `tell` and `request` into a thread): the highest seq of that thread
/// the person had been shown when they spoke, a number, from the same
/// read state as `person_seen`. A person's message ends an escalation
/// in force only when `seen` is at least its seq, or when there is no
/// `seen` (a chat platform's reply, an older writer). Nobody has seen
/// beyond their own words, so the fold reads it as at most the event's
/// own seq. See [`crate::task`].
pub const SEEN: &str = "seen";
/// `chat` in a task thread after an `answer`: the seq of the answer this
/// correction overrides. A person's reply overrides an earlier answer.
pub const OVERRIDES: &str = "overrides";
/// `chat` from a platform: why the platform delivered it, lowercase
/// (`direct`, `mention`, `reply`, `ambient`).
pub const ADDRESSING: &str = "addressing";
/// `chat` from a platform: the message it replies to, if any.
pub const REPLY_TO: &str = "reply_to_message_ref";
/// `chat` from a platform: the root of the platform thread holding it.
pub const THREAD_ROOT: &str = "thread_root_message_ref";
/// `chat` from a platform: people it mentions, `[{"address", "name"}]`,
/// where `address` is the person's address here (`senator::alice`, or
/// `guest::<platform>/<id>` for someone not on the roster). Platform ids
/// stay out of the log.
pub const MENTIONS: &str = "mentions";
/// A Speaker relay: the `seq` of the `chat` it relays.
pub const RELAYED_FROM: &str = "relayed_from";
/// `decision`: the seq (or list of seqs) of earlier decisions it replaces.
/// The brief drops a superseded decision.
pub const SUPERSEDES: &str = "supersedes";
/// `note` from the Speaker: `true` marks the brief's "top three things".
/// Never mirrored to a chat platform. Only the Speaker's notes count;
/// the server refuses the key from senators.
pub const BRIEF_TOP: &str = "brief_top";
/// `note` from an agent: `"decision"`
/// ([`PROPOSAL_DECISION`](super::PROPOSAL_DECISION)) makes it a proposal
/// the Speaker asks people to confirm: agents propose, people decide.
/// The resulting `decision` has `thread` = the proposal's seq.
///
/// A JSON object here is a v1 proposal
/// ([`ProposalPayload`](crate::proposal::ProposalPayload)): readers of
/// the string form pass it by, and it is resolved through the server's
/// governance endpoint instead.
pub const PROPOSAL: &str = "proposal";
/// `decision` confirming a proposal: the proposing agent's address.
pub const PROPOSED_BY: &str = "proposed_by";
/// `checkpoint`: the
/// [`CheckpointPayload`](crate::continuity::CheckpointPayload). Only from
/// the agent itself; the server checks it.
pub const CHECKPOINT: &str = "checkpoint";
/// `presence`: the [`PresencePayload`](crate::continuity::PresencePayload).
/// Server only.
pub const PRESENCE: &str = "presence";
/// `presence`: an explicit [`crate::CommitteeSeatChange`]. Server only.
pub const COMMITTEE_SEAT: &str = "committee_seat";
/// A committee archived or unarchived ([`crate::CommitteeArchive`]).
/// Server only.
pub const COMMITTEE_ARCHIVE: &str = "committee_archive";
/// A committee's visibility (public vs private) and allowlisted members
/// ([`crate::CommitteeVisibility`]). Server only.
pub const COMMITTEE_VISIBILITY: &str = "committee_visibility";
/// A committee's seat admission and duplicate-duty policy
/// ([`crate::CommitteeSeatPolicyChange`]). Server only.
pub const COMMITTEE_SEAT_POLICY: &str = "committee_seat_policy";
/// `answer` from an agent: `true` when its bridge's companion session (a
/// headless fork of the developer's last session) wrote it rather than
/// an interactive session. Shown as a word after the author's label
/// ([`Event::byline`](super::Event::byline)).
pub const COMPANION: &str = "companion";
/// A work run: the [`WorkRun`](crate::work::WorkRun) on the Speaker
/// `note` that roots the run's thread and on each Speaker `status` in
/// it. Speaker only; the server refuses the key from senators.
pub const WORK: &str = "work";
/// `answer` from the Speaker on an agent's behalf: `true` when it is no
/// answer at all, only where the question stands ("still with the
/// agent", "the agent is away"). The asker is told, but the thread stays
/// open: a person replying next takes it over, and the agent's own
/// answer is the thread's answer. Speaker only; the server refuses the
/// key from senators.
pub const PROVISIONAL: &str = "provisional";
/// `true` on a Speaker answer written while it had taken over for an
/// away agent (`on_behalf_of` that agent, handed back to it when it
/// returns), and on the `status` that sends such a question to people
/// instead. Only the Speaker's events count. It is this flag, not
/// anything in the body, that a reader shows as takeover
/// ([`Event::byline`](super::Event::byline)).
pub const TAKEOVER: &str = "takeover";
/// A message the server addressed to the Speaker because its sender
/// wrote `senator::*` and several agents could get it: the
/// [`PickPayload`](crate::docket::PickPayload), whose candidates the
/// Speaker picks among. Written by the server only; the server refuses
/// the key from senators.
pub const PICK: &str = "pick";
/// A message meant for a seat outside the committee it is written in:
/// the intended recipient as a qualified name
/// ([`Locator`](crate::Locator)), completed with the Senate and
/// committee it was resolved to. Plumbing: who decides what becomes of
/// such a message is not settled yet.
pub const INTENDED: &str = "intended";
/// A message that started somewhere else (another committee, another
/// Senate): an [`Origin`](crate::locator::Origin), naming the seat that
/// asked and the root of its thread, so an answer can go back there.
pub const ORIGIN: &str = "origin";
/// Event id of the downstream `Answer` carried back by `relay_answer`,
/// written by the server so clients can deduplicate origin and destination receipts.
pub const RELAYED_EVENT_ID: &str = "relayed_event_id";
/// A direct discussion between committees of this Senate. On the
/// source root, the qualified name of the chair selected at delivery.
/// On replies and copies, `true`. Written by the server only.
///
/// A participant's question, note or answer there may carry [`SEEN`] and no
/// other key. One that carries [`DELIVERY_CHECK`], [`HOSTED_APPROVAL`],
/// [`APPROVAL_WAIT`] or [`HANDED_TO`] is not copied to the other committee.
pub const CHAIR_DISCUSSION: &str = "chair_discussion";
/// `note` from `committee`, written by the server: the committee's
/// chair, set explicitly ([`ChairPayload`](crate::chair::ChairPayload)).
pub const CHAIR: &str = "chair";
/// On a `request` a chair assigns: the id of the appointment it was prepared
/// under. The server stores it as an assignment under that appointment or
/// refuses it, and never keeps it as an ordinary request.
pub const EXPECTED_APPOINTMENT: &str = "expected_appointment";
/// `note` from `committee`, written by the server: a secretary's appointment
/// to this committee, or its end
/// ([`SecretaryPayload`](crate::secretary::SecretaryPayload)).
pub const SECRETARY_APPOINTMENT: &str = "secretary_appointment";
/// On a `request` a secretary or another committee's chair put to this
/// committee's chair ([`Handoff`](crate::Handoff)). Written by
/// the server only.
pub const HANDOFF: &str = "handoff";
/// On the `status` by which a chair accepted a [`HANDOFF`]: the id of the
/// chair's own appointment. Written by the server only.
pub const HANDOFF_ACCEPTED: &str = "handoff_accepted";
/// On an event the command chain sent to somebody else than its sender named, or
/// that also goes to whoever asked what it answers: what the sender wrote
/// ([`Redirected`](super::Redirected)). Written by the server only.
pub const REDIRECTED: &str = "redirected";
/// On an event `from: speaker`: the senator who acted for the Speaker's
/// office (the Speaker itself, or which secretary), as a name.
pub const ACTED_BY: &str = "acted_by";
/// `speaker` on what the Speaker, or the person who runs it, wrote in a thread
/// under their own name: it counts as the word of the Speaker's office there. The
/// log does not say otherwise who they were. Written by the server only.
pub const FOR_OFFICE: &str = "for_office";
/// The authenticated person who chose a desk action in person.
pub const DESK_PERSON: &str = "desk_person";
/// On what is written in a person's name: the host knew that they decided it
/// themselves, and how ([`InPerson`](super::InPerson)). Without it a token was
/// all there was to go by, which every agent of that person holds too. Also on
/// the dispatch of an action they approved so. Written by the server only.
pub const IN_PERSON: &str = "in_person";
/// On a message to another committee's seat under a
/// [`JointMandate`](crate::joint::JointMandate), and on its copy there: the
/// mandate's name. Written by the server only.
pub const JOINT: &str = "joint";
/// On such a message: the seat it is delivered to there. Written by the server
/// only.
pub const JOINT_RECIPIENT: &str = "joint_recipient";
/// With [`JOINT`]: who enacted the mandate. Written by the server only.
pub const JOINT_AUTHORIZER: &str = "joint_authorizer";
/// Server-verified execution authorization for a forwarded request root;
/// written only by the Speaker's office.
pub const EXECUTION_AUTH: &str = "execution_auth";
/// On a person's in-person desk act ([`DESK_PERSON`], with a direct
/// [`EXECUTION_AUTH`] when it carries one) and its receipt: the desk
/// secretary that asked for the person's one-shot confirmation, as a
/// name. Audit only: the authorization is the person's, never the
/// secretary's. Speaker only; the server refuses it from senators.
pub const INITIATED_BY: &str = "initiated_by";
/// The receipt written to the original thread by the desk.
pub const DESK_OUTCOME: &str = "desk_outcome";
/// On the root of a question submitted to a worker's configured desk inbox.
pub const DESK_WORKER_INTAKE: &str = "desk_worker_intake";
/// On the desk's note in an asker's thread: where the message was
/// forwarded, as a qualified name.
pub const FORWARDED_TO: &str = "forwarded_to";
/// A mailbox forward issued by the server after reading its origin thread.
pub const THREAD_FORWARD: &str = "thread_forward";
/// Explicit mailbox assignment, issued and resolved by the server.
pub const THREAD_ASSIGNEE: &str = "thread_assignee";
/// Server-verified refusal of execution for this request root.
pub const EXECUTION_REFUSED: &str = "execution_refused";
/// `note` from the Speaker: a digest of the discussion, a
/// [`DigestPayload`](crate::memory::DigestPayload). Speaker only; the
/// server refuses the key from senators. See [`crate::memory`].
pub const DIGEST: &str = "digest";
/// `note`: a memory point, a correction or a deletion, a
/// [`MemoryPayload`](crate::memory::MemoryPayload). A point is the
/// Speaker's; a correction or deletion is a person's, written by them or
/// by the Speaker on their behalf. See [`crate::memory`].
pub const MEMORY: &str = "memory";
/// The seqs of the messages something was drawn from, a list: on the
/// Speaker's proposal of a decision people agreed on in discussion, and
/// on the decision that confirms it.
pub const SOURCES: &str = "sources";
/// The Speaker's proposal of a decision from discussion: what it is
/// about, a few words, so the same topic is proposed once.
pub const TOPIC: &str = "topic";
/// On an answer relayed back into an asker's thread: who answered
/// where the message was forwarded, as a qualified name.
pub const ANSWERED_BY: &str = "answered_by";
/// `note` from a senator: a seat's duty, a
/// [`DutyPayload`](crate::duty::DutyPayload). Set by the senator itself,
/// its owner person or the committee's chair; the server refuses anyone
/// else. See [`crate::duty`].
pub const DUTY: &str = "duty";
/// On what the Speaker's office writes in the thread of a message for
/// a child Senate that was offline: the note that it is held, or the
/// answer given on the child's behalf. The child Senate's name.
pub const CHILD_OFFLINE: &str = "child_offline";
/// On the Speaker's note in a question's thread: the seat the question
/// was put to is no longer on the committee (unseated here, or no
/// longer declared by the child Senate it was in), as a qualified
/// name. The question is closed: the brief no longer lists it as open.
/// Only the Speaker's note counts.
pub const SEAT_REMOVED: &str = "seat_removed";
/// A message in an open thread handing it to another seat, because the
/// seat it was put to was replaced (`senate session replace`): the
/// senator (`"claude-…"`) that answers it now. The brief counts that
/// seat among the question's recipients, so the question stays open
/// when the replaced seat is unseated instead of being closed as gone.
pub const HANDED_TO: &str = "handed_to";
/// A step of the Speaker's multi-hop orchestration of a person's
/// question: an [`OrchestrationMeta`](crate::OrchestrationMeta) on a
/// relay it dispatches or on its closing note. Speaker only; the server
/// refuses the key from senators.
pub const ORCHESTRATION: &str = "orchestration";
/// Identifier of a cross-committee [`ConferenceId`](crate::ConferenceId)
/// (`conf-<ulid>`), written by the server on conference room events,
/// committee invitations, and adjournment reports.
pub const CONFERENCE_ID: &str = "conference_id";
/// Invitation payload ([`ConferenceInvitePayload`](crate::ConferenceInvitePayload))
/// written by the server when notifying an invited committee chair.
pub const CONFERENCE_INVITE: &str = "conference_invite";
/// Adjournment conclusion ([`ConferenceReportPayload`](crate::ConferenceReportPayload))
/// written back by the server to each participating chair's committee and
/// every linked thread.
pub const CONFERENCE_REPORT: &str = "conference_report";
/// The frozen conference decision or proposal, including its source and final seat ledger.
pub const CONFERENCE_DECISION: &str = "conference_decision";
/// Lifecycle transition marker ([`ConferenceState`](crate::ConferenceState))
/// written by the server on conference state events (`convening`,
/// `in_session`, `adjourned`).
pub const CONFERENCE_STATE: &str = "conference_state";
/// A server-authored external bot seat change
/// ([`ExternalBotSeatChange`](crate::ExternalBotSeatChange)): a `note`
/// from `committee`, never anyone else's.
pub const EXTERNAL_BOT_SEAT: &str = "external_bot_seat";
/// The Speaker's correlation token for one solicited call to an external
/// bot seat: on the Speaker's outbound `question` to the bot guest, and
/// on the `answer` the Speaker records for that bot's reply. Carries no
/// state, so a bot-sourced answer may hold it.
pub const BOT_CALL_ID: &str = "bot_call_id";
/// In a proposal's thread: a person's resolution of one exact revision
/// ([`ProposalVote`](crate::proposal::ProposalVote)). Written only by
/// the server's governance endpoint.
pub const PROPOSAL_VOTE: &str = "proposal_vote";
/// `note`: an agenda as enacted
/// ([`AgendaRecord`](crate::agenda::AgendaRecord)). Written only by the
/// server's governance endpoints.
pub const AGENDA: &str = "agenda";
/// `note`: a standing order as enacted or changed
/// ([`StandingOrderRecord`](crate::standing_order::StandingOrderRecord)).
/// Written only by the server's governance endpoints.
pub const STANDING_ORDER: &str = "standing_order";
/// A standing order's run: its dispatch or its completion
/// ([`OrderRunPayload`](crate::standing_order::OrderRunPayload)).
/// Written only by the server's order engine.
pub const ORDER_RUN: &str = "order_run";
/// On the root `request` the server writes when a person approves an
/// action proposal: an
/// [`ActionDispatchPayload`](crate::action::ActionDispatchPayload).
/// Written only by the server's governance resolution; refused from
/// every client.
pub const ACTION_DISPATCH: &str = "action_dispatch";
/// On the seat's event in an action dispatch's own thread: an
/// [`ActionReceipt`](crate::action::ActionReceipt), its typed report
/// that it started, completed or failed exactly that dispatch. Only the
/// dispatch's one addressee writes it, as itself.
pub const ACTION_RECEIPT: &str = "action_receipt";
/// On the committee's note of a change to a seat: the request that asked for
/// it, so that a repeat of the request can be told from another one. Written by
/// the server only.
pub const SEAT_REQUEST: &str = "seat_request";
/// With [`BRIEF_TOP`]: the memory's revision that the lines were written from.
/// They do not count if a person has corrected the memory since.
pub const BRIEF_TOP_REVISION: &str = "brief_top_revision";
/// With [`BRIEF_TOP`]: the last event that the lines take into account.
pub const BRIEF_TOP_THROUGH: &str = "brief_top_through";
/// On a proposal that the Speaker drew from a discussion: the messages that
/// show the agreement.
pub const CANDIDATE_REFS: &str = "candidate_refs";
/// On a `note` from `committee`: what a watchdog found overdue in the thread, a
/// [`WatchdogPayload`](crate::task::WatchdogPayload). Only the server's note
/// counts.
pub const WATCHDOG: &str = "watchdog";
/// On a message whose text calls the secretary: the agent it was put to.
/// Written by the server only.
pub const SECRETARY_SUMMON: &str = "secretary_summon";
/// On such a message whether a person wrote it, and on the notice to the
/// secretary where the message is. Written by the server only.
pub const SECRETARY_DELIVERY: &str = "secretary_delivery";
/// On an event of a conference: who is woken by it. Written by the server only.
pub const CONFERENCE_PUSH_TARGETS: &str = "conference_push_targets";
/// How the machine bridge of a person knows who typed a message. Only a machine
/// that the server knows by its own identity writes it.
pub const VERIFIED_ORIGIN: &str = "verified_origin";
/// On a `status` sent as a command: the
/// [`ThreadOperation`](crate::api::ThreadOperation) to carry out. What it stores
/// does not have the key.
pub const THREAD_OPERATION: &str = "thread_operation";
/// On the request of a service to a chair: the mandate that lets it run.
/// Written by the server only.
pub const SERVICE_TASK: &str = "service_task";
/// On the claim of such a task: the run it takes from the mandate. Written by
/// the server only.
pub const SERVICE_RUN: &str = "service_run";
/// On the answer to such a task: whether the run succeeded. Written by the
/// server only.
pub const SERVICE_RESULT: &str = "service_result";
/// On the note that ends a mandate: its ID. Written by the server only.
pub const MANDATE_REVOKED: &str = "mandate_revoked";
