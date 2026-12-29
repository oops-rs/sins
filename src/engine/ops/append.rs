//! `POST .../events`: what a write must be, and who may write it.
//!
//! [`append`] is the one append path for bearer callers, over HTTP and
//! embedded alike: the committee and caller checks, who the event is
//! written as ([`Sender`]), the server-issued keys nobody else may write,
//! and each payload's own rules, before it is routed and written.

use crate::api::AppendResponse;
use crate::{
    Address, Appended, CheckpointPayload, CommitteeId, DutyPayload, Kind, MemoryPayload, Name,
    NewEvent, Roster, Seq, StatusPayload, StatusState, meta,
};

use super::{ApiFailure, Context, Person, chair_discussion, routing, seat_duty, thread_ops};
use crate::engine::{hub::AppendReceipt, rules::SPEAKER_KEYS};

/// `POST .../events`: `person` appends `event` to `committee`, from the
/// committee the caller acts from. Only an engine-issued machine identity
/// may supply bridge provenance. Admission rechecks authority at the writer.
pub async fn append(
    state: &Context,
    person: &Person,
    caller: Option<&CommitteeId>,
    committee: CommitteeId,
    event: NewEvent,
) -> Result<AppendResponse, ApiFailure> {
    append_inner(
        state,
        person,
        caller,
        committee,
        event,
        #[cfg(feature = "rpc")]
        None,
        #[cfg(feature = "federation")]
        None,
    )
    .await
}

pub(in crate::engine) async fn append_inner(
    state: &Context,
    person: &Person,
    caller: Option<&CommitteeId>,
    committee: CommitteeId,
    event: NewEvent,
    #[cfg(feature = "rpc")] exchange: Option<(String, serde_json::Value)>,
    #[cfg(feature = "federation")] treaty: Option<std::sync::Arc<crate::federation::Permit>>,
) -> Result<AppendResponse, ApiFailure> {
    person.check(state)?;
    reject_service_receipts(&event)?;
    super::require_committee(&committee)?;
    if state.mandates.reserved(&committee, &event.id) {
        return Err(ApiFailure::conflict(
            "event id reserved for an execution receipt",
        ));
    }
    crate::engine::rules::check_bridge_origin(&event, person.machine_local())
        .map_err(ApiFailure::forbidden)?;
    if event.committee != committee {
        return Err(ApiFailure::bad_request(format!(
            "body committee {} does not match path committee {committee}",
            event.committee
        )));
    }
    // Also for a committee that this event would create.
    state
        .require_committee_access(person, &committee, caller)
        .await?;
    if let Some(src) = caller
        && src != &committee
    {
        state.check_cross_committee_privacy(src, &committee).await?;
    }
    if event
        .meta
        .contains_key(crate::api::ThreadOperation::META_KEY)
    {
        return thread_ops::execute(state, person, caller, event).await;
    }
    // Decoding keeps unknown address forms (`Address::Other`) so stored
    // events always read back; as input they are invalid.
    let unknown = std::iter::once(&event.from)
        .chain(&event.to)
        .chain(&event.on_behalf_of)
        .find(|a| matches!(a, Address::Other(_)));
    if let Some(unknown) = unknown {
        return Err(ApiFailure::bad_request(format!(
            "unknown address form \"{unknown}\""
        )));
    }
    // A request writes as a senator it may act as: the person, or one of
    // their own agents (seated now if this is its first contact); for the
    // Speaker's office, naming who acts; or for a child Senate's office,
    // as its registered Speaker. Not as the committee, a guest, or
    // somebody else.
    reject_issued_keys(&event)?;
    let mut event = event;
    let service_dispatch = service_dispatch(state, person, &mut event)?;
    let sender = match &event.from {
        Address::Senator(from) => {
            state.act_as(person, from).await?;
            Sender::Senator
        }
        Address::Speaker => {
            state.preside(person, &mut event)?;
            Sender::Speaker
        }
        Address::Child { senate, .. } => {
            routing::speak_for_child(state, person, senate)?;
            Sender::Child
        }
        Address::AnyAgent => {
            return Err(ApiFailure::bad_request(
                "from names one senator; senator::* is only for recipients",
            ));
        }
        other => {
            return Err(ApiFailure::forbidden(format!(
                "{} may only write as a senator it can act as, not as {other}",
                person.0
            )));
        }
    };
    let inherited = match sender {
        Sender::Speaker => Some(inherit_uplink_source(state, event.clone()).await?),
        Sender::Senator | Sender::Child => None,
    };
    // Who sends it is settled. A command that was stored before is not judged
    // again: everything below depends on what can have changed since.
    let recorded = inherited.as_ref().unwrap_or(&event);
    let mut receipt = AppendReceipt::new(&person.0, recorded)?;
    if let Some(stored) = receipt.first(&state.hub).await?
        && !super::joint::is_pending(&state.hub, &stored).await?
    {
        // Boxed: every append would carry its size otherwise.
        let again = Box::pin(finish(state, person, &event, stored));
        return Ok(answered(receipt.scope(again).await?));
    }
    if let Some((service, chair)) = &service_dispatch
        && !state.permits_dispatch(service, caller, &committee, chair)
    {
        return Err(outside_policy(person));
    }
    routing::check_children_addressed(state, &event).await?;
    // A secretary answers on its principal's behalf: `from` itself (which
    // the caller may act as), `on_behalf_of` a senator it is registered as
    // a secretary of.
    let as_secretary = matches!(
        (&event.from, &event.on_behalf_of),
        (Address::Senator(from), Some(Address::Senator(principal)))
            if state.hub.roster_now().secretaries_of(principal).contains(from)
    );
    reject_server_provenance(&event, sender == Sender::Speaker || as_secretary)?;
    routing::reject_office_keys(&event, sender)?;
    // Only now: a sender that may name no origin learns nothing about it.
    // A committee of another Senate may have the name of one here.
    if let Some(origin) = crate::Origin::of_new(&event)
        && (origin.locator.senate()).is_none_or(|s| state.hub.senate_path().ends_with(s))
        && let Some(origin_committee) = origin.locator.committee()
        && origin_committee != &committee
    {
        state
            .check_cross_committee_privacy(origin_committee, &committee)
            .await?;
    }
    let roster = state.hub.roster().await?;
    match sender {
        Sender::Speaker => {
            check_speaker_write(&event)?;
            check_execution_auth_grant(state, &event).await?;
        }
        Sender::Child => {
            routing::check_child_write(&event)?;
            reject_speaker_keys(&event)?;
        }
        Sender::Senator => {
            reject_brief_top_and_agent_decisions(&roster, &event)?;
            reject_speaker_keys(&event)?;
        }
    }
    check_self_request(state, &event, &event.to).await?;
    check_memory(&roster, sender, &event)?;
    let _seats = check_duty(state, person, caller, &roster, sender, &event).await?;
    check_batch_plan(state, &roster, sender, &event).await?;
    let action_outcome = check_action_receipt(state, sender, &event).await?;
    check_seat_grant(state, &roster, sender, &event).await?;
    check_checkpoint(&roster, &event)?;
    check_companion(&roster, &event)?;
    check_status(state, &roster, &event).await?;
    check_proposal(state, person, &event).await?;
    state.running()?;
    if let Some(inherited) = inherited {
        event = inherited;
    }
    #[cfg(feature = "rpc")]
    if let Some((key, value)) = exchange {
        if service_dispatch.is_none() {
            return Err(ApiFailure::forbidden(
                "task exchange requires a service route",
            ));
        }
        receipt.bind_exchange(key, value);
        #[cfg(feature = "federation")]
        {
            receipt.treaty = treaty;
        }
    }
    // Ordinary Speaker requests are exempt from triage. Record the actual
    // service as the sender so all existing readers apply normal request
    // triage. preside has checked and stamped the acting office identity.
    if let Some((service, chair)) = service_dispatch {
        event.from = Address::senior(&service);
        receipt.service_dispatch = Some((service, chair));
    }
    let appended = receipt
        .scope(routing::append_intended(
            state, person, caller, &roster, sender, event,
        ))
        .await?;
    if action_outcome {
        // A verified terminal receipt: remember the outcome now. The order
        // engine's sweep writes it later should this fail.
        if let Err(error) = state
            .hub
            .remember_action_outcomes(&appended.event.committee)
            .await
        {
            tracing::warn!(committee = %appended.event.committee, %error, "action outcome not remembered yet");
        }
    }
    Ok(answered(appended))
}

fn answered(appended: Appended) -> AppendResponse {
    AppendResponse {
        event: appended.event,
        duplicate: appended.duplicate,
    }
}

/// The first receipt of `command`, which stored `stored`. What its first call
/// did not get to is done now, for whom it was meant then.
pub(super) async fn finish(
    state: &Context,
    person: &Person,
    command: &NewEvent,
    stored: crate::Event,
) -> Result<Appended, ApiFailure> {
    let here = &command.committee;
    if &stored.committee != here {
        state
            .check_cross_committee_privacy(here, &stored.committee)
            .await?;
        state.require_read_committee(person, &stored.committee)?;
    }
    let first = state.hub.follow_again(stored).await?;
    if let Some(there) = chair_discussion::other_side(&first.event) {
        state.check_cross_committee_privacy(here, &there).await?;
        chair_discussion::finish(&state.hub, command, &first.event).await?;
    }
    Ok(first)
}

/// What a post to a conference room may not claim. A room takes posts from
/// senators only and routes none, so of an append's rules it needs those on
/// what a sender may claim, without the ones that read the committee's chair
/// or log. The answer does not depend on the room.
#[cfg(feature = "host")]
pub(crate) fn check_room_post(
    state: &Context,
    person: &Person,
    room: &crate::ConferenceId,
    post: &crate::conference::PostConferenceEventRequest,
) -> Result<(), ApiFailure> {
    let mut event = NewEvent::new(
        room.as_committee_id(),
        post.kind.clone().unwrap_or(Kind::Note),
        post.from.clone(),
        post.body.clone(),
    );
    event.to = post.to.clone();
    event.meta = post.meta.clone();
    let roster = state.hub.roster_now();
    // They rest on the threads and seats of a committee. A room has none.
    if let Some(key) = [
        crate::api::ThreadOperation::META_KEY,
        meta::SEAT_GRANT,
        meta::SEAT_GRANT_REVOKE,
        meta::BATCH_PLAN,
        meta::BATCH_PLAN_REVOKE,
        meta::BATCH_DISPATCH,
        meta::BATCH_RECEIPT,
        meta::ACTION_RECEIPT,
    ]
    .iter()
    .find(|key| event.meta.contains_key(**key))
    {
        return Err(ApiFailure::forbidden(format!(
            "meta.{key} belongs on a committee, not in a conference"
        )));
    }
    reject_service_receipts(&event)?;
    crate::engine::rules::check_bridge_origin(&event, person.machine_local())
        .map_err(ApiFailure::forbidden)?;
    reject_issued_keys(&event)?;
    if let Some((service, chair)) = service_dispatch(state, person, &mut event)?
        && !state.permits_dispatch(&service, None, &event.committee, &chair)
    {
        return Err(outside_policy(person));
    }
    reject_server_provenance(&event, false)?;
    routing::reject_office_keys(&event, Sender::Senator)?;
    reject_brief_top_and_agent_decisions(&roster, &event)?;
    reject_speaker_keys(&event)?;
    check_memory(&roster, Sender::Senator, &event)?;
    check_checkpoint(&roster, &event)?;
    check_companion(&roster, &event)
}

fn reject_service_receipts(event: &NewEvent) -> Result<(), ApiFailure> {
    if [
        "mandate_revoked",
        "service_task",
        "service_run",
        "service_result",
    ]
    .iter()
    .any(|key| event.meta.contains_key(*key))
    {
        return Err(ApiFailure::forbidden(
            "service execution receipts are issued by the kernel",
        ));
    }
    Ok(())
}

/// Keys of the server's own mailbox and governance operations, refused from
/// everyone.
fn reject_issued_keys(event: &NewEvent) -> Result<(), ApiFailure> {
    if [
        meta::DELEGATION,
        meta::DELEGATION_PENDING,
        meta::DELEGATION_BUDGET,
        meta::DELEGATION_USAGE,
        meta::DELEGATION_REVOKED,
        meta::EXECUTION_REFUSED,
        meta::THREAD_FORWARD,
        meta::THREAD_ASSIGNEE,
    ]
    .iter()
    .any(|key| event.meta.contains_key(*key))
    {
        return Err(ApiFailure::forbidden(
            "mailbox provenance is issued by the server",
        ));
    }
    if let Some(key) = crate::engine::rules::GOVERNANCE_KEYS
        .iter()
        .find(|key| event.meta.contains_key(**key))
    {
        return Err(ApiFailure::forbidden(format!(
            "meta.{key} is written by the server's governance endpoints"
        )));
    }
    Ok(())
}

fn outside_policy(person: &Person) -> ApiFailure {
    ApiFailure::forbidden(format!(
        "{} is a service: it may not write requests outside its Speaker policy",
        person.0
    ))
}

/// Only a direct, local request addressed to a policy-pinned agent is
/// eligible. The caller checks the policy itself, the committee's writer the
/// live chair and participation.
fn service_dispatch(
    state: &Context,
    person: &Person,
    event: &mut NewEvent,
) -> Result<Option<(Name, crate::SenatorName)>, ApiFailure> {
    if event.kind != Kind::Request {
        return Ok(None);
    }
    let roster = state.hub.roster_now();
    let Some(service) = roster
        .principal(&person.0)
        .filter(|p| p.kind == crate::PrincipalKind::Service)
    else {
        return Ok(None);
    };
    let [Address::Senator(chair)] = event.to.as_slice() else {
        return Err(outside_policy(person));
    };
    let actor = service.path();
    if event.from != Address::Speaker
        || event.thread.is_some()
        || event.on_behalf_of.is_some()
        || event.source.is_some()
        || event.mirror.is_some()
        || event.refs.is_some()
        || !event.meta.is_empty()
        || event.body.trim().is_empty()
        || roster.named_speaker() != Some(&actor)
    {
        return Err(outside_policy(person));
    }
    event
        .meta
        .insert(meta::ACTED_BY.into(), actor.to_string().into());
    Ok(Some((person.0.clone(), chair.clone())))
}

/// A v1 proposal ([`crate::ProposalPayload`], an object in
/// [`meta::PROPOSAL`]) is a `note` whose payload and body pass their
/// checks (the body at most
/// [`MAX_PROPOSAL_BODY_BYTES`](crate::MAX_PROPOSAL_BODY_BYTES)). In a
/// thread it revises the proposal at the thread's root: only while that is
/// open (409 once resolved), and only by its opener, the committee's chair,
/// or a person writing as themselves. The committee's writer checks the
/// thread again as it commits.
async fn check_proposal(
    state: &Context,
    person: &Person,
    event: &NewEvent,
) -> Result<(), ApiFailure> {
    let Some(payload) = crate::ProposalPayload::of_new(event) else {
        return Ok(());
    };
    let payload = payload.map_err(ApiFailure::bad_request)?;
    if event.kind != Kind::Note {
        return Err(ApiFailure::bad_request(format!(
            "a proposal (meta.{}) is a note",
            meta::PROPOSAL
        )));
    }
    // An action names a seat that must be seated now, and must not have
    // expired: at open and at every revision (and again at approval).
    if let crate::ProposalEffect::Action { spec } = payload.effect
        && let Some(why) = state
            .hub
            .action_refusal(&event.committee, &spec, chrono::Utc::now())
            .await?
    {
        return Err(ApiFailure::bad_request(format!(
            "this action proposal cannot be opened: {why}"
        )));
    }
    let Some(root) = event.thread else {
        return Ok(());
    };
    let proposal = state
        .hub
        .proposal(&event.committee, root)
        .await?
        .filter(|p| !p.legacy)
        .ok_or_else(|| {
            ApiFailure::bad_request(format!(
                "a revision belongs in the thread of a v1 proposal; seq {root} is not one"
            ))
        })?;
    if proposal.state.is_terminal() {
        return Err(ApiFailure::conflict(format!(
            "proposal #{root} is already {:?}; it takes no more revisions",
            proposal.state
        )));
    }
    let roster = state.hub.roster_now();
    let as_person = event
        .from
        .as_senator()
        .is_some_and(|s| s.name() == &person.0)
        && roster
            .principal(&person.0)
            .is_some_and(|p| p.kind.is_person());
    let chair = state.hub.chair(&event.committee).await?.chair;
    let as_chair = chair.is_some_and(|c| event.from.as_senator() == Some(&c));
    if event.from != proposal.author && !as_chair && !as_person {
        return Err(ApiFailure::forbidden(format!(
            "proposal #{root} is revised by its opener, the chair, or a person"
        )));
    }
    Ok(())
}

/// A follow-up execution grant ([`crate::ExecutionAuthPayload::grant_of`])
/// authorizes exactly one root: a request the Speaker's office forwarded here
/// from another committee, named by its id, that carries no authorization of
/// its own and has no other grant. The issuer was checked in
/// [`Context::preside`]; a retry with the grant's own id passes here and is
/// answered as a duplicate.
async fn check_execution_auth_grant(state: &Context, event: &NewEvent) -> Result<(), ApiFailure> {
    let Some(root_seq) = event.thread else {
        return Ok(());
    };
    let Some(auth) = crate::ExecutionAuthPayload::of_new(event) else {
        return Ok(());
    };
    let Some(target) = auth.target_event_id.as_ref() else {
        return Ok(());
    };
    let refused = |why: &str| {
        Err(ApiFailure::bad_request(format!(
            "meta.{}: {why}",
            meta::EXECUTION_AUTH
        )))
    };
    let Some(root) = state.hub.get(&event.committee, root_seq).await? else {
        return refused("the thread it names does not exist");
    };
    let forwarded = crate::Origin::of(&root).is_some_and(|origin| {
        origin.locator.committee() != Some(&root.committee)
            || origin
                .locator
                .senate()
                .is_some_and(|senate| senate != &state.hub.senate_path())
    });
    if root.thread.is_some()
        || root.kind != Kind::Request
        || root.from != Address::Speaker
        || !forwarded
    {
        return refused(
            "a grant authorizes a request the Speaker's office forwarded from another committee",
        );
    }
    if &root.id != target {
        return refused("target_event_id does not name the thread's root");
    }
    if crate::access::authority::authorizes(&root) {
        return refused("the forwarded request already carries an execution authorization");
    }
    let other_grant = state
        .hub
        .thread(&event.committee, root_seq)
        .await?
        .iter()
        .any(|e| {
            e.meta.contains_key(meta::EXECUTION_REFUSED)
                || (crate::ExecutionAuthPayload::grant_of(e).is_some() && event.id != e.id)
        });
    if other_grant {
        return refused("the forwarded request already has an execution decision");
    }
    Ok(())
}

/// When a presiding senator routes or forwards an incoming item, attest only
/// the unchanged message found in the local log. HTTP callers cannot submit
/// platform provenance themselves.
async fn inherit_uplink_source(
    state: &Context,
    mut event: NewEvent,
) -> Result<NewEvent, ApiFailure> {
    if event.thread.is_some() {
        return Ok(event);
    }
    let routed = event
        .meta
        .get(meta::RELAYED_FROM)
        .and_then(|v| v.as_u64())
        .map(|seq| (event.committee.clone(), Seq(seq)));
    let forwarded = crate::Origin::of_new(&event)
        .filter(|o| o.locator.senate() == Some(&state.hub.senate_path()))
        .and_then(|o| Some((o.locator.committee()?.clone(), o.thread)));
    if let Some((committee, seq)) = routed.or(forwarded)
        && let Some(root) = state.hub.get(&committee, seq).await?
        && root.from == Address::Committee
        && root.is_directed_to(&Address::Speaker)
        && crate::Origin::of(&root).is_some()
        && root.body == event.body
        && root.kind == event.kind
    {
        event.on_behalf_of = root.uplink_chat_sender().cloned();
        event.source = root.source;
        event.refs = root.refs;
        let origin = crate::Origin {
            locator: crate::Locator::at(state.hub.senate_path(), committee, Address::Committee),
            thread: seq,
        };
        event.meta.insert(meta::ORIGIN.into(), origin.value());
    }
    Ok(event)
}

/// Who an append is written as.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Sender {
    /// A senator the caller may act as.
    Senator,
    /// The Speaker's office.
    Speaker,
    /// A child Senate's Speaker's office, as its registered Speaker.
    Child,
}

/// Some facts only the server's own components may state: which group a
/// committee is bound to (the gateway rebuilds its table from `binding`
/// events), presence, what a human said on a chat platform (`chat` is
/// platform-originated by definition: the Speaker interprets it as a person's
/// words and bridges present it as coming from the platform), speaking for
/// someone else, and platform provenance (`source`, `mirror`). A person's
/// bridge states none of them; an agent holding its person's token could
/// otherwise forge a human's instructions.
///
/// The Speaker speaks for others (`on_behalf_of`): when a senator holds its
/// seat, its writes may carry it ([`check_speaker_write`] says for whom).
/// [`meta::PICK`] is the server's own: it is set when a message is put to
/// the Speaker, never by a writer.
fn reject_server_provenance(event: &NewEvent, as_speaker: bool) -> Result<(), ApiFailure> {
    if [
        crate::engine::hub::secretary::SUMMON,
        crate::engine::hub::secretary::DELIVERY,
    ]
    .iter()
    .any(|key| event.meta.contains_key(*key))
    {
        return Err(ApiFailure::forbidden(
            "secretary summon provenance is issued by the server",
        ));
    }
    if event.meta.contains_key(meta::COMMITTEE_ARCHIVE) {
        return Err(ApiFailure::forbidden(format!(
            "meta.{} is set by the server when the Speaker archives a committee",
            meta::COMMITTEE_ARCHIVE
        )));
    }
    if event.meta.contains_key(meta::COMMITTEE_VISIBILITY) {
        return Err(ApiFailure::forbidden(format!(
            "meta.{} is set by the server when committee visibility changes",
            meta::COMMITTEE_VISIBILITY
        )));
    }
    if event.meta.contains_key(meta::COMMITTEE_SEAT) {
        return Err(ApiFailure::forbidden(format!(
            "meta.{} is set by the server for committee seat changes",
            meta::COMMITTEE_SEAT
        )));
    }
    if matches!(event.kind, Kind::Binding | Kind::Presence | Kind::Chat) {
        return Err(ApiFailure::forbidden(format!(
            "{} events are written by the server, not by senators",
            event.kind
        )));
    }
    if event.meta.contains_key(meta::PICK) {
        return Err(ApiFailure::forbidden(format!(
            "meta.{} is set by the server when it puts a message to the Speaker",
            meta::PICK
        )));
    }
    if [meta::JOINT, meta::JOINT_RECIPIENT, meta::JOINT_AUTHORIZER]
        .iter()
        .any(|key| event.meta.contains_key(*key))
    {
        return Err(ApiFailure::forbidden(
            "joint provenance is issued by the server",
        ));
    }
    if let Some(key) = [
        meta::SECRETARY_APPOINTMENT,
        meta::HANDOFF,
        meta::HANDOFF_ACCEPTED,
    ]
    .iter()
    .find(|key| event.meta.contains_key(**key))
    {
        return Err(ApiFailure::forbidden(format!(
            "meta.{key} is written by the server when it checks a secretary's appointment"
        )));
    }
    if event.meta.contains_key(meta::CHAIR_DISCUSSION) {
        return Err(ApiFailure::forbidden(format!(
            "meta.{} is set by the server for cross-committee chair discussions",
            meta::CHAIR_DISCUSSION
        )));
    }
    let claimed = [
        ("on_behalf_of", event.on_behalf_of.is_some() && !as_speaker),
        ("source", event.source.is_some()),
        ("mirror", event.mirror.is_some()),
    ];
    if let Some((field, _)) = claimed.iter().find(|(_, set)| *set) {
        return Err(ApiFailure::forbidden(format!(
            "{field} is set by the server's own components, not by senators"
        )));
    }
    Ok(())
}

/// The rules about decisions and the brief. The "top three" header of the
/// brief is the Speaker's note ([`meta::BRIEF_TOP`]); a senator carrying the
/// key at all is refused, whatever its value, so no event in the log looks
/// like one that a bridge wrote. And agents only *propose* decisions (a
/// `note` with [`meta::PROPOSAL`]); a person confirms them, so a `decision`
/// from an agent is refused while one from a person stands.
fn reject_brief_top_and_agent_decisions(
    roster: &Roster,
    event: &NewEvent,
) -> Result<(), ApiFailure> {
    if event.meta.contains_key(meta::BRIEF_TOP) {
        return Err(ApiFailure::forbidden(format!(
            "meta.{} is written by the Speaker, not by senators",
            meta::BRIEF_TOP
        )));
    }
    if event.kind == Kind::Decision && roster.is_agent_address(&event.from) {
        return Err(ApiFailure::forbidden(format!(
            "agents propose decisions (a note with meta.{} = \"{}\"); people decide",
            meta::PROPOSAL,
            crate::PROPOSAL_DECISION
        )));
    }
    // Only a person confirms a decision: a team or a service principal
    // proposes, like an agent.
    if event.kind == Kind::Decision
        && let Some(from) = event.from.as_senator()
        && roster
            .principal(from.name())
            .is_some_and(|p| !p.kind.is_person())
    {
        return Err(ApiFailure::forbidden(format!(
            "{} is not a person: only a person confirms a decision",
            event.from
        )));
    }
    Ok(())
}

/// Triage verdicts and the output level are the Speaker's
/// ([`crate::task`]). A bridge holds a root until a verdict arrives,
/// so a senator able to write one could release its own question unjudged.
/// So are work runs ([`crate::work`]) and provisional answers; a
/// senator writing one could fake a run's card or its PR link.
fn reject_speaker_keys(event: &NewEvent) -> Result<(), ApiFailure> {
    for key in SPEAKER_KEYS {
        if event.meta.contains_key(key) {
            return Err(ApiFailure::forbidden(format!(
                "meta.{key} is written by the Speaker, not by senators"
            )));
        }
    }
    Ok(())
}

/// The committee's memory ([`crate::memory`]): a point is the
/// Speaker's; a correction or deletion is a person's, written by them or by
/// the Speaker on their behalf. Agents, teams, services, guests and child
/// Senates write none of it; they search it.
fn check_memory(roster: &Roster, sender: Sender, event: &NewEvent) -> Result<(), ApiFailure> {
    let Some(value) = event.meta.get(meta::MEMORY) else {
        return Ok(());
    };
    let payload: MemoryPayload = serde_json::from_value(value.clone()).map_err(|e| {
        ApiFailure::bad_request(format!(
            "meta.{} is not a memory payload: {e}",
            meta::MEMORY
        ))
    })?;
    if event.kind != Kind::Note {
        return Err(ApiFailure::bad_request(format!(
            "meta.{} goes on a note",
            meta::MEMORY
        )));
    }
    let is_person = |who: &Address| {
        who.as_senator()
            .and_then(|s| roster.principal(s.name()))
            .is_some_and(|p| p.kind.is_person())
    };
    let allowed = match (sender, payload.by_person()) {
        (Sender::Speaker, false) => event.on_behalf_of.is_none(),
        (Sender::Speaker, true) => event.on_behalf_of.as_ref().is_some_and(is_person),
        (Sender::Senator, true) => event.on_behalf_of.is_none() && is_person(&event.from),
        _ => false,
    };
    if allowed {
        Ok(())
    } else {
        Err(ApiFailure::forbidden(format!(
            "the Speaker writes memory points; only a person corrects or deletes one \
             (meta.{} refused from {})",
            meta::MEMORY,
            event.from
        )))
    }
}

/// What a senator holding the Speaker's seat may not write as `speaker`:
/// work runs (the built-in Speaker's hands alone) and decisions (people
/// decide). It speaks `on_behalf_of` a senator of this Senate (a listed
/// person, or an agent: the away agent it covers, which need not have
/// connected yet; the person whose message it relays) or a guest; and, in
/// an answer for a child Senate that is offline
/// ([`meta::CHILD_OFFLINE`]), of that child's desk.
fn check_speaker_write(event: &NewEvent) -> Result<(), ApiFailure> {
    if event.meta.contains_key(meta::WORK) {
        return Err(ApiFailure::forbidden(format!(
            "meta.{} is the built-in Speaker's: a senator presiding does no work runs",
            meta::WORK
        )));
    }
    if event.kind == Kind::Decision {
        return Err(ApiFailure::forbidden(
            "the Speaker does not decide; people decide",
        ));
    }
    match &event.on_behalf_of {
        None | Some(Address::Guest(_)) | Some(Address::Senator(_)) => Ok(()),
        // The office answering for a child Senate that is offline.
        Some(Address::Child { .. })
            if event.kind == Kind::Answer && event.meta.contains_key(meta::CHILD_OFFLINE) =>
        {
            Ok(())
        }
        Some(other) => Err(ApiFailure::bad_request(format!(
            "the Speaker speaks on behalf of a senator or a guest, not {other}"
        ))),
    }
}

/// A checkpoint is one agent's own handover note, so only an agent writes
/// one (the caller is already known to be allowed to act as it), and it
/// carries a sound [`CheckpointPayload`].
fn check_checkpoint(roster: &Roster, event: &NewEvent) -> Result<(), ApiFailure> {
    if event.kind != Kind::Checkpoint {
        return Ok(());
    }
    if !roster.is_agent_address(&event.from) {
        return Err(ApiFailure::forbidden(format!(
            "a checkpoint is written by an agent's bridge, not by {}",
            event.from
        )));
    }
    let payload: CheckpointPayload = event
        .meta
        .get(meta::CHECKPOINT)
        .cloned()
        .ok_or_else(|| {
            ApiFailure::bad_request(format!("a checkpoint needs meta.{}", meta::CHECKPOINT))
        })
        .and_then(|v| {
            serde_json::from_value(v).map_err(|e| {
                ApiFailure::bad_request(format!(
                    "meta.{} is not a checkpoint: {e}",
                    meta::CHECKPOINT
                ))
            })
        })?;
    payload.check().map_err(ApiFailure::bad_request)
}

/// A seat's duty ([`meta::DUTY`]) rides on a `note` from a senator: the
/// senator itself, the person who owns it, or the committee's chair. The
/// Speaker's office, a child Senate and anyone else are refused.
async fn check_duty(
    state: &Context,
    person: &Person,
    caller: Option<&CommitteeId>,
    roster: &Roster,
    sender: Sender,
    event: &NewEvent,
) -> Result<Option<crate::engine::hub::SeatGuard>, ApiFailure> {
    let Some(value) = event.meta.get(meta::DUTY) else {
        return Ok(None);
    };
    let (Sender::Senator, Some(from)) = (sender, event.from.as_senator()) else {
        return Err(ApiFailure::forbidden(format!(
            "meta.{} is set by the senator, its owner or the committee's chair, not by {}",
            meta::DUTY,
            event.from
        )));
    };
    if event.kind != Kind::Note {
        return Err(ApiFailure::bad_request(format!(
            "meta.{} rides on a note, not a {}",
            meta::DUTY,
            event.kind
        )));
    }
    let payload = DutyPayload::from_value(value).ok_or_else(|| {
        ApiFailure::bad_request(format!(
            "meta.{} is {{\"senator\": <name>, \"duty\": <text>}}",
            meta::DUTY
        ))
    })?;
    payload.check().map_err(ApiFailure::bad_request)?;
    let own = from == &payload.senator || roster.owner_of(&payload.senator) == Some(from.name());
    if !own {
        let chair = state
            .hub
            .chair(&event.committee)
            .await
            .map_err(ApiFailure::from)?
            .chair;
        if chair.as_ref() != Some(from) {
            return Err(ApiFailure::forbidden(format!(
                "{} may not set the duty of {}: only that senator, its owner or the committee's chair",
                event.from,
                Address::senator(&payload.senator)
            )));
        }
    }
    seat_duty::check_note(state, person, caller, roster, &event.committee, &payload).await
}

/// An action receipt ([`meta::ACTION_RECEIPT`], [`crate::action`]):
/// a well-formed payload (400 otherwise), in the thread of an action
/// dispatch (400 otherwise), written as itself (no one on its behalf, no
/// outside source) by that dispatch's one senator addressee, naming
/// exactly its id and action (403 otherwise). `true` when it is a
/// terminal one (completed or failed), whose outcome the server then
/// remembers.
async fn check_action_receipt(
    state: &Context,
    sender: Sender,
    event: &NewEvent,
) -> Result<bool, ApiFailure> {
    if !event.meta.contains_key(meta::ACTION_RECEIPT) {
        return Ok(false);
    }
    let receipt = crate::ActionReceipt::of_new(event).ok_or_else(|| {
        ApiFailure::bad_request(format!(
            "meta.{} is not an action receipt",
            meta::ACTION_RECEIPT
        ))
    })?;
    receipt.check().map_err(ApiFailure::bad_request)?;
    let root = match event.thread {
        Some(root) => state.hub.get(&event.committee, root).await?,
        None => None,
    };
    let Some(root) = root.filter(crate::is_action_dispatch) else {
        return Err(ApiFailure::bad_request(format!(
            "meta.{} belongs in the thread of an action dispatch",
            meta::ACTION_RECEIPT
        )));
    };
    if sender != Sender::Senator
        || !receipt.matches(
            &event.from,
            event.on_behalf_of.is_some(),
            event.source.is_some(),
            &root,
        )
    {
        return Err(ApiFailure::forbidden(format!(
            "meta.{}: an action receipt is the dispatch's own seat's, written as itself in the dispatch's thread, naming exactly its id and action",
            meta::ACTION_RECEIPT
        )));
    }
    Ok(receipt.phase.is_terminal())
}

/// The note that carries the batch plan `id` in the thread `root`, whether or
/// not the plan still grants anything.
async fn stored_plan(
    state: &Context,
    committee: &CommitteeId,
    root: crate::Seq,
    id: &crate::EventId,
) -> Result<Option<crate::Event>, ApiFailure> {
    let note = state.hub.get_by_id(committee, id).await?;
    Ok(note.filter(|e| e.thread == Some(root) && e.meta.contains_key(meta::BATCH_PLAN)))
}

/// A batch has one id. A dispatch that its plan can never grant is refused
/// here, because once stored it would use that id up. What can change, and a
/// batch or an action that is not on the plan, is left to the Speaker's check.
///
/// `event` is as it is about to be stored, after [`meta::INTENDED`] was
/// resolved, and is judged by the recipients it is stored with.
pub(super) async fn check_dispatch_scope(
    state: &Context,
    roster: &Roster,
    event: &NewEvent,
    dispatch: &crate::BatchDispatch,
) -> Result<(), ApiFailure> {
    use crate::BatchRefusal;
    let refused = |why: String| {
        Err(ApiFailure::bad_request(format!(
            "meta.{}: the dispatch was not stored and nobody was asked: {why}",
            meta::BATCH_DISPATCH
        )))
    };
    let (id, root) = (&dispatch.plan_id, dispatch.parent_root);
    let Some(plan) = stored_plan(state, &event.committee, root, id).await? else {
        return refused(format!("no batch plan {id} exists in thread {root}"));
    };
    let now = chrono::Utc::now();
    let mut judged = event.clone().into_event(crate::Seq::ZERO, now);
    judged.to = state.hub.stored_recipients(event.clone()).await?;
    match crate::authorize_dispatch(&judged, [&plan], &roster.human_people(), |_| true, now) {
        Err(
            why @ (BatchRefusal::WrongCaller { .. }
            | BatchRefusal::WrongSeat { .. }
            | BatchRefusal::WrongRepo { .. }
            | BatchRefusal::StaleBase { .. }),
        ) => refused(why.mismatch(crate::Locale::En)),
        _ => Ok(()),
    }
}

/// Person-scoped batch authorization ([`crate::batch_plan`]).
///
/// - A plan ([`meta::BATCH_PLAN`]) and its revocation
///   ([`meta::BATCH_PLAN_REVOKE`]) are a person's own `note`, written as
///   themselves in the plan's thread: never an agent's, a team's, a
///   secretary's or the Speaker's office's. A plan names its author as
///   `authorized_by`, carries its own note's id, and names both seats by
///   their primary names as seated now (an alias is no seat). A revocation
///   names a plan of its own thread.
/// - A dispatch ([`meta::BATCH_DISPATCH`]) is a claim, not a grant: a root
///   `request` with the id derived from (plan, batch, action), so a retry
///   is stored once. It must name a plan and fit its seats, repo and base
///   commit. Only the Speaker's scope check grants it.
async fn check_batch_plan(
    state: &Context,
    roster: &Roster,
    sender: Sender,
    event: &NewEvent,
) -> Result<(), ApiFailure> {
    use crate::{BatchDispatch, BatchPlan, BatchPlanRevocation};
    let plan = event.meta.get(meta::BATCH_PLAN);
    let revoke = event.meta.get(meta::BATCH_PLAN_REVOKE);
    if plan.is_some() || revoke.is_some() {
        let person = match (sender, event.from.as_senator()) {
            (Sender::Senator, Some(from))
                if event.on_behalf_of.is_none()
                    && roster
                        .principal(from.name())
                        .is_some_and(|p| p.kind.is_person()) =>
            {
                from.name()
            }
            _ => {
                return Err(ApiFailure::forbidden(format!(
                    "only a person, writing as themselves, grants or revokes a batch plan (refused from {})",
                    event.from
                )));
            }
        };
        let Some(root) = event.thread.filter(|_| event.kind == Kind::Note) else {
            return Err(ApiFailure::bad_request(
                "a batch plan or its revocation is a note in the plan's thread",
            ));
        };
        if let Some(raw) = plan {
            let plan: BatchPlan = serde_json::from_value(raw.clone()).map_err(|e| {
                ApiFailure::bad_request(format!(
                    "meta.{} is not a batch plan: {e}",
                    meta::BATCH_PLAN
                ))
            })?;
            plan.check().map_err(ApiFailure::bad_request)?;
            let refused = |why: String| {
                Err(ApiFailure::bad_request(format!(
                    "meta.{}: {why}",
                    meta::BATCH_PLAN
                )))
            };
            if &plan.authorized_by != person {
                return Err(ApiFailure::forbidden(format!(
                    "meta.{}: authorized_by must name the person writing it ({person})",
                    meta::BATCH_PLAN
                )));
            }
            if plan.plan_id != event.id {
                return refused("plan_id must be the note's own id".into());
            }
            if plan.committee != event.committee || plan.parent_root != root {
                return refused("committee and parent_root must be the note's own".into());
            }
            if plan.expires_at <= chrono::Utc::now() {
                return refused("expires_at is already past".into());
            }
            for (field, seat) in [
                ("authorized_caller", &plan.authorized_caller),
                ("execution_seat", &plan.execution_seat),
            ] {
                if !roster.is_agent(seat) {
                    return refused(format!(
                        "{field} must be a seated agent's primary name, not an alias or a person: {}",
                        Address::senator(seat)
                    ));
                }
            }
            // The plan stands in for the consent of the agent's own person.
            if roster.owner_of(&plan.execution_seat) != Some(person) {
                return Err(ApiFailure::forbidden(format!(
                    "only the owner of {} may grant a batch plan for it",
                    Address::senator(&plan.execution_seat)
                )));
            }
            if state.hub.get(&event.committee, root).await?.is_none() {
                return refused(format!("thread {root} does not exist"));
            }
        }
        if let Some(raw) = revoke {
            let revoke: BatchPlanRevocation = serde_json::from_value(raw.clone()).map_err(|e| {
                ApiFailure::bad_request(format!(
                    "meta.{} is not a batch plan revocation: {e}",
                    meta::BATCH_PLAN_REVOKE
                ))
            })?;
            if &revoke.revoked_by != person {
                return Err(ApiFailure::forbidden(format!(
                    "meta.{}: revoked_by must name the person writing it ({person})",
                    meta::BATCH_PLAN_REVOKE
                )));
            }
            if stored_plan(state, &event.committee, root, &revoke.plan_id)
                .await?
                .is_none()
            {
                return Err(ApiFailure::bad_request(format!(
                    "meta.{}: no batch plan {} exists in thread {root}",
                    meta::BATCH_PLAN_REVOKE,
                    revoke.plan_id
                )));
            }
        }
    }
    if event.meta.contains_key(meta::BATCH_DISPATCH) {
        let dispatch = BatchDispatch::of_new(event).ok_or_else(|| {
            ApiFailure::bad_request(format!(
                "meta.{} is not a batch dispatch",
                meta::BATCH_DISPATCH
            ))
        })?;
        dispatch.check().map_err(ApiFailure::bad_request)?;
        if sender != Sender::Senator || event.on_behalf_of.is_some() {
            return Err(ApiFailure::forbidden(
                "a batch dispatch is sent by its calling seat itself",
            ));
        }
        if event.kind != Kind::Request || event.thread.is_some() {
            return Err(ApiFailure::bad_request(format!(
                "meta.{} goes on a root request, never on a reply in a thread",
                meta::BATCH_DISPATCH
            )));
        }
        if event.id != dispatch.event_id() {
            return Err(ApiFailure::bad_request(format!(
                "meta.{}: the request's id must be the one derived from (plan, batch, action): {}",
                meta::BATCH_DISPATCH,
                dispatch.event_id()
            )));
        }
    }
    if event.meta.contains_key(meta::BATCH_RECEIPT) {
        let receipt = crate::BatchReceipt::of_new(event).ok_or_else(|| {
            ApiFailure::bad_request(format!(
                "meta.{} is not a batch receipt",
                meta::BATCH_RECEIPT
            ))
        })?;
        receipt.check().map_err(ApiFailure::bad_request)?;
        let root = match event.thread {
            Some(root) => state.hub.get(&event.committee, root).await?,
            None => None,
        };
        if sender != Sender::Senator
            || !root.is_some_and(|root| {
                receipt.matches(&event.from, event.on_behalf_of.is_some(), &root)
            })
        {
            return Err(ApiFailure::forbidden(format!(
                "meta.{}: a batch receipt is the execution seat's own, in the dispatch's thread, naming exactly that dispatch's id, plan, batch and action",
                meta::BATCH_RECEIPT
            )));
        }
    }
    Ok(())
}

/// Seat owner collaborator grants ([`crate::seat_grant`]).
///
/// - `meta::SEAT_GRANT` and `meta::SEAT_GRANT_REVOKE` may ONLY be written by
///   an authenticated person on a root `note` (`thread.is_none()`,
///   `on_behalf_of.is_none()`, `source.is_none()`); agents, the Speaker's
///   office, child Senates, teams/services and proxied writes are refused
///   (403).
/// - `meta::SEAT_GRANT`: validates the typed payload (rejects unknown fields
///   and expiry outside `(now, now + 90d]`), requires
///   `event.committee == grant.committee`, `granted_by == person`,
///   `target_seat` is a seated non-person primary `SenatorName` owned by
///   `person` (rejects aliases and people), and `grantee` is a person on the
///   roster.
/// - `meta::SEAT_GRANT_REVOKE`: validates the typed payload, verifies
///   `grant_id` names an existing grant in the same committee, and requires
///   the revoking person to be `grant.granted_by`, the current owner of
///   `grant.target_seat`, or `grant.grantee` (403 otherwise).
async fn check_seat_grant(
    state: &Context,
    roster: &Roster,
    sender: Sender,
    event: &NewEvent,
) -> Result<(), ApiFailure> {
    use crate::{SeatGrant, SeatGrantRevocation};
    let grant_raw = event.meta.get(meta::SEAT_GRANT);
    let revoke_raw = event.meta.get(meta::SEAT_GRANT_REVOKE);
    if grant_raw.is_none() && revoke_raw.is_none() {
        return Ok(());
    }
    let person = match (sender, event.from.as_senator()) {
        (Sender::Senator, Some(from))
            if event.on_behalf_of.is_none()
                && event.source.is_none()
                && roster
                    .principal(from.name())
                    .is_some_and(|p| p.kind.is_person()) =>
        {
            from.name()
        }
        _ => {
            return Err(ApiFailure::forbidden(format!(
                "only an authenticated person, writing as themselves, grants or revokes a seat grant (refused from {})",
                event.from
            )));
        }
    };
    if grant_raw.is_some() && revoke_raw.is_some() {
        return Err(ApiFailure::bad_request(
            "an event cannot carry both seat_grant and seat_grant_revoke",
        ));
    }
    if event.kind != Kind::Note || event.thread.is_some() {
        return Err(ApiFailure::bad_request(
            "a seat grant or its revocation must be a root note (kind = note, thread = none)",
        ));
    }
    if let Some(raw) = grant_raw {
        let grant: SeatGrant = serde_json::from_value(raw.clone()).map_err(|e| {
            ApiFailure::bad_request(format!(
                "meta.{} is not a seat grant: {e}",
                meta::SEAT_GRANT
            ))
        })?;
        let refused = |why: String| {
            Err(ApiFailure::bad_request(format!(
                "meta.{}: {why}",
                meta::SEAT_GRANT
            )))
        };
        if &grant.granted_by != person {
            return Err(ApiFailure::forbidden(format!(
                "meta.{}: granted_by must name the person writing it ({person})",
                meta::SEAT_GRANT
            )));
        }
        if grant.committee != event.committee {
            return refused(format!(
                "committee must match the event's committee ({})",
                event.committee
            ));
        }
        grant
            .check_bounds(chrono::Utc::now())
            .map_err(|why| ApiFailure::bad_request(format!("meta.{}: {why}", meta::SEAT_GRANT)))?;
        if !roster
            .principal(&grant.grantee)
            .is_some_and(|p| p.kind.is_person())
        {
            return refused(format!(
                "grantee must be a person on this Senate's roster: {}",
                grant.grantee
            ));
        }
        let aliases = state.hub.aliases().await;
        if roster.is_person(&grant.target_seat)
            || !roster.is_agent(&grant.target_seat)
            || aliases.get(&event.committee, &grant.target_seat).is_some()
        {
            return refused(format!(
                "target_seat must be a seated agent's primary name, not an alias or a person: {}",
                Address::senator(&grant.target_seat)
            ));
        }
        if roster.owner_of(&grant.target_seat) != Some(person) {
            return Err(ApiFailure::forbidden(format!(
                "meta.{}: only the owner of {} may grant collaborator access to it",
                meta::SEAT_GRANT,
                Address::senator(&grant.target_seat)
            )));
        }
    }
    if let Some(raw) = revoke_raw {
        let revoke: SeatGrantRevocation = serde_json::from_value(raw.clone()).map_err(|e| {
            ApiFailure::bad_request(format!(
                "meta.{} is not a seat grant revocation: {e}",
                meta::SEAT_GRANT_REVOKE
            ))
        })?;
        revoke.check().map_err(|why| {
            ApiFailure::bad_request(format!("meta.{}: {why}", meta::SEAT_GRANT_REVOKE))
        })?;
        // As it was stored: a grant to somebody who left counts again when
        // they return, so it can be revoked in the meantime.
        let stored = state
            .hub
            .get_by_id(&event.committee, &revoke.grant_id)
            .await?;
        let Some(grant) = stored
            .and_then(|e| SeatGrant::of(&e))
            .filter(|grant| grant.committee == event.committee)
        else {
            return Err(ApiFailure::bad_request(format!(
                "meta.{}: no seat grant {} exists on committee {}",
                meta::SEAT_GRANT_REVOKE,
                revoke.grant_id,
                event.committee
            )));
        };
        let is_grantor = &grant.granted_by == person;
        let is_current_owner = roster.owner_of(&grant.target_seat) == Some(person);
        let is_grantee = &grant.grantee == person;
        if !(is_grantor || is_current_owner || is_grantee) {
            return Err(ApiFailure::forbidden(format!(
                "meta.{}: only the seat owner ({}) or grantee ({}) may revoke grant {}",
                meta::SEAT_GRANT_REVOKE,
                grant.granted_by,
                grant.grantee,
                revoke.grant_id
            )));
        }
    }
    Ok(())
}

/// [`meta::COMPANION`] labels an agent's answer as its companion session's;
/// on anything else it would mislabel.
fn check_companion(roster: &Roster, event: &NewEvent) -> Result<(), ApiFailure> {
    if event.meta.contains_key(meta::COMPANION)
        && !(event.kind == Kind::Answer && roster.is_agent_address(&event.from))
    {
        return Err(ApiFailure::bad_request(format!(
            "meta.{} only marks an agent's answer",
            meta::COMPANION
        )));
    }
    Ok(())
}

/// A `status` is a step of a task thread: it must be in the thread of a root
/// `question` / `request` addressed to an agent or to a child Senate's
/// office, and carry a sound [`StatusPayload`]. An agent reports only on
/// threads addressed to that very agent (another agent of the same person
/// does not qualify), and never takes a thread over: only people do. A
/// child Senate's office reports only on threads addressed to it
/// ([`check_child_status`]).
async fn check_status(
    state: &Context,
    roster: &Roster,
    event: &NewEvent,
) -> Result<(), ApiFailure> {
    if event.kind != Kind::Status {
        return Ok(());
    }
    let Some(thread) = event.thread else {
        return Err(ApiFailure::bad_request(
            "a status must name its task thread",
        ));
    };
    let payload: StatusPayload = event
        .meta
        .get(meta::STATUS)
        .cloned()
        .ok_or_else(|| ApiFailure::bad_request(format!("a status needs meta.{}", meta::STATUS)))
        .and_then(|v| {
            serde_json::from_value(v).map_err(|e| {
                ApiFailure::bad_request(format!("meta.{} is not a status: {e}", meta::STATUS))
            })
        })?;
    payload.check().map_err(ApiFailure::bad_request)?;
    let root = state.hub.get(&event.committee, thread).await?;
    if let Some(root) = root
        .as_ref()
        .filter(|r| r.is_hosted_approval(&roster.people()))
    {
        // Speaker writes have already passed Context::preside.
        if (event.from == root.from || event.from == Address::Speaker)
            && payload == StatusPayload::new(StatusState::Archived)
            && event.meta.get(meta::HOSTED_APPROVAL) == Some(&serde_json::json!(root.id))
        {
            return Ok(());
        }
        return Err(ApiFailure::forbidden(
            "only the originating senator or the Speaker's office may archive this hosted approval notice",
        ));
    }
    // The Speaker's office closes what waits on its desk, whatever it is:
    // an archived status and nothing more, on a root of this committee.
    // (Speaker writes have already passed Context::preside.)
    if event.from == Address::Speaker
        && payload.state == StatusState::Archived
        && payload.takeover.is_none()
        && payload.escalated_to.is_none()
        && root.as_ref().is_some_and(|r| r.thread.is_none())
    {
        return Ok(());
    }
    let root = root.filter(|r| r.thread.is_none());
    let task = root.as_ref().filter(|r| {
        matches!(r.kind, Kind::Question | Kind::Request)
            && r.to
                .iter()
                .any(|a| roster.is_agent_address(a) || a.as_child().is_some())
    });
    let not_a_task =
        || ApiFailure::bad_request(format!("seq {thread} is not the root of a task thread"));
    let Some(root) = task else {
        // A discussion root (a note, a cross-committee message, one held
        // for the desk) carries no task, but it can still go stale on the
        // chair's ledger: it may be archived, and only that.
        let Some(root) = root.as_ref() else {
            return Err(not_a_task());
        };
        if !is_bare_archive(&payload) {
            return Err(not_a_task());
        }
        return check_discussion_archive(state, roster, event, root).await;
    };
    if let Some((senate, _)) = event.from.as_child() {
        return check_child_status(state, roster, event, root, senate, &payload).await;
    }
    if roster.is_agent_address(&event.from) {
        let assigned = if root.to.contains(&event.from) {
            true
        } else {
            state
                .hub
                .thread(&event.committee, thread)
                .await?
                .iter()
                .rev()
                .find_map(crate::task::mailbox_assignee)
                .is_some_and(|assignee| assignee == event.from)
        };
        if !assigned {
            // The asker closes its own thread once the answer settles it:
            // `archived` and nothing else, exactly as the addressee could.
            // So does the committee's current chair, which inherits what a
            // former chair left open; it reports nothing else on it.
            if asked_it(root, &event.from) {
                return asker_archive(&payload, event);
            }
            if written_by_chair(state, event).await? {
                return chair_archive(&payload, event);
            }
            return Err(ApiFailure::forbidden(format!(
                "{} may only report on threads addressed to it, or archive a thread it asked",
                event.from
            )));
        }
        if payload.takeover.is_some() {
            return Err(ApiFailure::forbidden("only people take a thread over"));
        }
    }
    Ok(())
}

/// A child Senate's office reports on a thread put to it, as an agent
/// does on its own: its progress, that it waits on a person (an escalation
/// passed up from the child), that it no longer does. It never takes a
/// thread over (only people do), and the person it parks a thread on is
/// one this Senate would have asked anyway: whoever asked the thread, the
/// child's own owner here, or a person on the committee. Anyone else is
/// refused, so a child cannot summon an arbitrary person of this Senate.
///
/// An office that only a later event of the thread was addressed to may hand
/// the thread to such a person and take that back, and nothing else
/// ([`check_late_child_status`]).
async fn check_child_status(
    state: &Context,
    roster: &Roster,
    event: &NewEvent,
    root: &crate::Event,
    senate: &Name,
    payload: &StatusPayload,
) -> Result<(), ApiFailure> {
    if !root.to.contains(&event.from) {
        // A retry of what is stored gets its first answer from the writer,
        // also when it may no longer name that person.
        let stored = state.hub.get_by_id(&event.committee, &event.id).await?;
        if stored.is_some() {
            return Ok(());
        }
        // Boxed: every append would carry its size otherwise.
        Box::pin(check_late_child_status(state, event, root, senate, payload)).await?;
    }
    if payload.takeover.is_some() {
        return Err(ApiFailure::forbidden("only people take a thread over"));
    }
    let Some(person) = &payload.escalated_to else {
        return Ok(());
    };
    if !roster
        .principal(person)
        .is_some_and(|principal| principal.kind.is_person())
    {
        return Err(ApiFailure::bad_request(format!(
            "meta.{}: escalated_to names a person of this Senate, and {person} is not one",
            meta::STATUS
        )));
    }
    let asked = [Some(&root.from), root.on_behalf_of.as_ref()]
        .into_iter()
        .flatten()
        .any(|asker| asker.as_senator().is_some_and(|s| s.name() == person));
    let owns_child = state.hub.child(senate).is_some_and(|child| {
        if roster.is_person(&child.speaker) {
            child.speaker.name() == person
        } else {
            roster.owner_of(&child.speaker) == Some(person)
        }
    });
    if asked || owns_child || roster.can_read_committee(person, &event.committee) {
        return Ok(());
    }
    Err(ApiFailure::forbidden(format!(
        "{} may park this thread only on who asked it, on its own owner here, or on a person of {}; {person} is none of them",
        event.from, event.committee
    )))
}

/// What an office of a child Senate may report on a task that was put to
/// somebody else first, and to this very office by a later event:
///
/// - that it waits on a person: `suspended`, `escalated_to` and a `reason`;
/// - that it no longer does: `withdraw`, and the state the thread goes back
///   to. That is never `archived`: the thread is not this office's to close.
///
/// What the child wrote itself puts no task to it. The committee's writer
/// decides whether the thread is free to be handed on, which it never is on a
/// private committee, or is this office's to take back.
async fn check_late_child_status(
    state: &Context,
    event: &NewEvent,
    root: &crate::Event,
    senate: &Name,
    payload: &StatusPayload,
) -> Result<(), ApiFailure> {
    let speaker_of = |senate: &Name| state.hub.child(senate).map(|child| child.speaker);
    let own = |address: &Address| {
        address
            .as_child()
            .is_some_and(|(name, _)| speaker_of(name) == speaker_of(senate))
    };
    let thread = state.hub.thread(&event.committee, root.seq).await?;
    let asked = thread
        .iter()
        .any(|e| e.to.contains(&event.from) && !own(&e.from));
    let hands_on = payload.state == StatusState::Suspended && payload.escalated_to.is_some();
    if !asked {
        return Err(ApiFailure::forbidden(format!(
            "{} may only report on threads addressed to it",
            event.from
        )));
    }
    let takes_back = payload.withdraw && payload.state != StatusState::Archived;
    let mut plain = StatusPayload::new(payload.state);
    plain.escalated_to.clone_from(&payload.escalated_to);
    plain.reason.clone_from(&payload.reason);
    plain.withdraw = payload.withdraw;
    let keys = [meta::STATUS, meta::ANSWERED_BY, meta::ACTED_BY];
    if (hands_on || takes_back)
        && payload == &plain
        && event.to.is_empty()
        && event.meta.keys().all(|key| keys.contains(&key.as_str()))
    {
        return Ok(());
    }
    Err(ApiFailure::forbidden(format!(
        "{} was asked later in this thread: it may hand it to a person or take that back, and report nothing else on it",
        event.from
    )))
}

/// A child Senate's office writes only in threads that concern it: the child
/// opened the thread, or an event in it was addressed to that same office.
/// A `status` has its own, stricter rule ([`check_child_status`]).
///
/// A child that changed its name goes on in its old threads: an office of
/// another child counts as this one when it is for the same committee and
/// both are registered with the same Speaker, who may write as either
/// ([`routing::speak_for_child`]).
///
/// `event` is as it will be stored, after [`meta::INTENDED`] was resolved.
/// The root settles most writes. Otherwise the whole thread is read once, as
/// for an agent's status. The refusal is the same whether the thread exists
/// or not.
pub(super) async fn check_child_thread(
    state: &Context,
    event: &NewEvent,
) -> Result<(), ApiFailure> {
    let (Some((senate, committee)), Some(thread)) = (event.from.as_child(), event.thread) else {
        return Ok(());
    };
    if event.kind == Kind::Status {
        return Ok(());
    }
    let speaker_of = |senate: &Name| state.hub.child(senate).map(|child| child.speaker);
    let same_office = |address: &Address| {
        address == &event.from
            || address.as_child().is_some_and(|(name, of)| {
                of == committee
                    && speaker_of(name).is_some_and(|speaker| speaker_of(senate) == Some(speaker))
            })
    };
    let addressed = |stored: &crate::Event| stored.to.iter().any(same_office);
    let root = state.hub.get(&event.committee, thread).await?;
    if root.is_some_and(|root| {
        let own = root.from.as_child().is_some_and(|(name, _)| name == senate);
        addressed(&root) || root.thread.is_none() && (own || same_office(&root.from))
    }) {
        return Ok(());
    }
    let events = state.hub.thread(&event.committee, thread).await?;
    if events.iter().any(addressed) {
        return Ok(());
    }
    // A retry of what is stored gets its first answer from the writer.
    let stored = state.hub.get_by_id(&event.committee, &event.id).await?;
    if stored.is_some() {
        return Ok(());
    }
    Err(ApiFailure::forbidden(format!(
        "{} may only write in threads it opened or that were addressed to it",
        event.from
    )))
}

/// Whether `who` asked the thread `root` opens: wrote it, or it was written
/// on `who`'s behalf.
pub(crate) fn asked_it(root: &crate::Event, who: &Address) -> bool {
    &root.from == who || root.on_behalf_of.as_ref() == Some(who)
}

/// A status that says only that its thread is archived: no other state, no
/// title, steps, links, phase, artifacts, next owner, acceptance,
/// escalation, takeover or withdrawal. Its writer's `reason` and the
/// bridge's `session` may come along.
fn is_bare_archive(payload: &StatusPayload) -> bool {
    let StatusPayload {
        state,
        title,
        steps,
        links,
        phase,
        artifacts,
        next_owner,
        awaiting_acceptance,
        session: _,
        escalated_to,
        takeover,
        reason: _,
        withdraw,
    } = payload;
    *state == StatusState::Archived
        && title.is_none()
        && steps.is_none()
        && links.is_none()
        && phase.is_none()
        && artifacts.is_empty()
        && next_owner.is_none()
        && !awaiting_acceptance
        && escalated_to.is_none()
        && takeover.is_none()
        && !withdraw
}

/// The envelope of an archive written by someone the thread is not
/// addressed to: the senator itself (no proxy, no source), to nobody, with
/// the status and optional bridge provenance. `append` has already
/// restricted the bridge keys to the private router.
fn is_plain_archive_envelope(event: &NewEvent) -> bool {
    event.on_behalf_of.is_none()
        && event.source.is_none()
        && event.mirror.is_none()
        && event.to.is_empty()
        && event.meta.keys().all(|key| {
            key == meta::STATUS || crate::engine::rules::BRIDGE_KEYS.contains(&key.as_str())
        })
}

/// What an asker may say of its own thread: that it is archived, and
/// nothing else ([`is_bare_archive`], [`is_plain_archive_envelope`]).
fn asker_archive(payload: &StatusPayload, event: &NewEvent) -> Result<(), ApiFailure> {
    if is_bare_archive(payload) && is_plain_archive_envelope(event) {
        Ok(())
    } else {
        Err(ApiFailure::forbidden(format!(
            "{} asked this thread: it may archive it, and report nothing else on it",
            event.from
        )))
    }
}

/// What the committee's chair may say of a thread neither addressed to it
/// nor asked by it: that it is archived, and nothing else.
fn chair_archive(payload: &StatusPayload, event: &NewEvent) -> Result<(), ApiFailure> {
    if is_bare_archive(payload) && is_plain_archive_envelope(event) {
        Ok(())
    } else {
        Err(ApiFailure::forbidden(format!(
            "{} chairs {}: it may archive this thread, and report nothing else on it",
            event.from, event.committee
        )))
    }
}

/// Whether `event` is written by the committee's current chair itself: a
/// senator writing as itself, not by proxy nor from a source. The chair is
/// read now, so a successor inherits what a former chair left open.
async fn written_by_chair(state: &Context, event: &NewEvent) -> Result<bool, ApiFailure> {
    if event.on_behalf_of.is_some() || event.source.is_some() {
        return Ok(false);
    }
    is_current_chair(state, &event.committee, &event.from).await
}

/// A request to oneself is only a chair's delegation mandate: one new
/// request, to the chair alone, while it still chairs the committee. `to` are
/// the recipients of `event`, as written or as they would be stored.
pub(super) async fn check_self_request(
    state: &Context,
    event: &NewEvent,
    to: &[Address],
) -> Result<(), ApiFailure> {
    if !crate::delegation::is_self_request(&event.kind, &event.from, to) {
        return Ok(());
    }
    if to.len() != 1
        || event.thread.is_some()
        || event.on_behalf_of.is_some()
        || !is_current_chair(state, &event.committee, &event.from).await?
    {
        return Err(ApiFailure::forbidden(
            "only the current chair may send a request to itself, as one new request for its delegation mandate",
        ));
    }
    Ok(())
}

/// Whether `who` is `committee`'s chair now.
pub(crate) async fn is_current_chair(
    state: &Context,
    committee: &CommitteeId,
    who: &Address,
) -> Result<bool, ApiFailure> {
    let Some(senator) = who.as_senator() else {
        return Ok(false);
    };
    let chair = state.hub.chair(committee).await?.chair;
    Ok(chair.as_ref() == Some(senator))
}

/// Whether `event` names a committee other than its own: it came from
/// another one ([`Origin`](crate::Origin)) or was meant for one
/// ([`meta::INTENDED`]).
fn crosses_committees(event: &crate::Event) -> bool {
    crate::Origin::of(event)
        .map(|origin| origin.locator)
        .into_iter()
        .chain(crate::locator::intended(event))
        .filter_map(|locator| locator.committee().cloned())
        .any(|committee| committee != event.committee)
}

/// A bare archive of a discussion root (no task thread). Its opener may
/// close it, as may a person writing as themselves; the committee's current
/// chair may close one that crosses committees or is addressed to the
/// chair, which is what its ledger lists as owed. Nobody else: an agent
/// archives no stranger's note.
async fn check_discussion_archive(
    state: &Context,
    roster: &Roster,
    event: &NewEvent,
    root: &crate::Event,
) -> Result<(), ApiFailure> {
    let refused = || {
        ApiFailure::forbidden(format!(
            "{} may archive this discussion only as its opener, a person, or the chair of {}",
            event.from, event.committee
        ))
    };
    if event.from.as_senator().is_none() {
        return Err(refused());
    }
    if !is_plain_archive_envelope(event) {
        return Err(refused());
    }
    if asked_it(root, &event.from) {
        return Ok(());
    }
    let as_person = !roster.is_agent_address(&event.from)
        && event
            .from
            .as_senator()
            .and_then(|s| roster.principal(s.name()))
            .is_some_and(|p| p.kind.is_person());
    if as_person {
        return Ok(());
    }
    if !written_by_chair(state, event).await? {
        return Err(refused());
    }
    let chair_addressed = root
        .to
        .iter()
        .any(|a| *a == Address::Chair || *a == event.from);
    let crosses = chair_addressed
        || root.is_chair_discussion()
        || crosses_committees(root)
        || state
            .hub
            .thread(&event.committee, root.seq)
            .await?
            .iter()
            .any(crosses_committees);
    if crosses { Ok(()) } else { Err(refused()) }
}
