//! Pure deterministic task-root triage and authorization rules.
//!
//! Senate enforces every deterministic authorization boundary directly,
//! regardless of whether the built-in model session is enabled, disabled, or
//! experiencing provider failures:
//!
//! 1. [`RULE_OWN_AGENT`]: a human person (`PrincipalKind::Person`, never a
//!    `Team` or `Service`) addressing their own agent(s) directly (or through
//!    a non-simulated Speaker chat relay).
//! 2. [`crate::RULE_BATCH_PLAN`]: a root [`crate::BatchDispatch`] checked
//!    against an active human-authored [`crate::BatchPlan`] in its parent
//!    thread ([`crate::authorize_dispatch`]); fails closed on refusal.
//! 3. [`crate::RULE_SEAT_GRANT`]: a root [`Kind::Request`] covered for every
//!    recipient by `own_agent` or an active, unrevoked, unexpired human
//!    [`crate::SeatGrant`] ([`crate::authorize_seat_grant_event`]).
//! 4. [`RULE_REQUEST`]: any remaining root [`Kind::Request`] fails closed to
//!    [`TriageVerdict::NeedsHuman`] and is parked on the target seat's owner.
//!
//! Only non-`own_agent`, non-dispatch [`Kind::Question`] roots return `None`,
//! indicating that semantic triage is optional and may be delegated to an
//! active intelligent worker if one is on duty.

use std::fmt::Write as _;

use chrono::{DateTime, Utc};
use serde_json::json;

use crate::address::Address;
use crate::batch_plan::{authorize_dispatch, is_dispatch};
use crate::derived_ids::derived_event_id;
use crate::event::{Event, Kind, NewEvent, StatusState, meta};
use crate::ids::{CommitteeId, Seq};
use crate::locale::Locale;
use crate::locator::Origin;
use crate::memory::one_line;
use crate::roster::Roster;
use crate::seat_grant::{
    MatchedSeatGrant, SeatGrantFold, authorize_event as authorize_seat_grant_event,
    authorize_request as authorize_seat_grant_request, human_request_caller, seat_grant_triage,
};
use crate::senator::SenatorName;
use crate::task::{StatusPayload, TriagePayload, TriageVerdict, needs_triage};

/// The hard rule every unauthorized `request` meets: a request goes to the
/// human seat owner first.
pub const RULE_REQUEST: &str = "request";
/// A human person asking one of their own agents needs nobody else's approval.
pub const RULE_OWN_AGENT: &str = "own_agent";
/// The rule carried by a human person's explicit approval / hand-off.
pub const RULE_APPROVED: &str = "approved";

/// Build a rule-decided [`TriagePayload`] with zero model probabilities.
pub fn ruled_triage(verdict: TriageVerdict, rule: &str, reason: String) -> TriagePayload {
    TriagePayload {
        seat_grants: None,
        verdict,
        p_needs_human: 0.0,
        p_agent: 0.0,
        p_unsure: 0.0,
        rule: Some(rule.to_owned()),
        reason: Some(reason),
    }
}

/// Build the fallback [`TriagePayload`] when semantic triage timed out or no
/// model could judge in time.
pub fn unsure_triage(l: Locale) -> TriagePayload {
    TriagePayload {
        seat_grants: None,
        verdict: TriageVerdict::Unsure,
        p_needs_human: 0.0,
        p_agent: 0.0,
        p_unsure: 0.0,
        rule: None,
        reason: Some(triage_unavailable_reason(l)),
    }
}

/// Localized reason for [`RULE_REQUEST`].
pub fn request_rule_reason(l: Locale) -> String {
    l.pick(
        "改动请求要先经过本人",
        "A change request goes to the person first",
    )
    .to_owned()
}

/// Localized reason for [`RULE_OWN_AGENT`].
pub fn own_agent_reason(l: Locale) -> String {
    l.pick(
        "本人交给自己的 agent",
        "The person handed it to their own agent",
    )
    .to_owned()
}

/// Localized reason when no semantic triager could judge in time.
pub fn triage_unavailable_reason(l: Locale) -> String {
    l.pick(
        "Speaker 这次没能判断",
        "The Speaker could not judge this time",
    )
    .to_owned()
}

fn verdict_label(l: Locale, verdict: TriageVerdict) -> &'static str {
    match verdict {
        TriageVerdict::NeedsHuman => l.pick("需要本人", "needs the person"),
        TriageVerdict::Agent => l.pick("交给 agent", "for the agent"),
        TriageVerdict::Unsure => l.pick(
            "不确定，agent 会先问本人",
            "unsure; the agent will ask its person first",
        ),
    }
}

/// Render the one-line body of a Speaker triage `note`.
pub fn triage_note_body(l: Locale, triage: &TriagePayload) -> String {
    let mut line = match l {
        Locale::Zh => format!("分流：{}", verdict_label(l, triage.verdict)),
        Locale::En => format!("Triage: {}", verdict_label(l, triage.verdict)),
    };
    if let Some(rule) = &triage.rule {
        let _ = match l {
            Locale::Zh => write!(line, "（规则 {rule}）"),
            Locale::En => write!(line, " (rule {rule})"),
        };
    } else if triage.p_needs_human + triage.p_agent + triage.p_unsure > 0.0 {
        let _ = match l {
            Locale::Zh => write!(
                line,
                "（p 本人 {:.2} · agent {:.2} · 不确定 {:.2}）",
                triage.p_needs_human, triage.p_agent, triage.p_unsure
            ),
            Locale::En => write!(
                line,
                " (p person {:.2} · agent {:.2} · unsure {:.2})",
                triage.p_needs_human, triage.p_agent, triage.p_unsure
            ),
        };
    }
    if let Some(reason) = &triage.reason {
        let _ = write!(line, "{}{}", l.pick("：", ": "), one_line(reason));
    }
    line
}

/// Render why a parked thread waits on its person, for the `status` event and
/// mention.
pub fn triage_reason(l: Locale, triage: &TriagePayload) -> String {
    let reason = triage.reason.as_deref().map(one_line).unwrap_or_else(|| {
        l.pick(
            "Speaker 判断这条要你本人来定",
            "The Speaker judged that this is yours to decide",
        )
        .to_owned()
    });
    match (&triage.rule, l) {
        (Some(rule), Locale::Zh) => format!("{reason}（规则 {rule}）"),
        (Some(rule), Locale::En) => format!("{reason} (rule {rule})"),
        (None, _) => reason,
    }
}

/// Whether `event` is an untriaged Speaker-authored chat relay of
/// [`Kind::Request`] to local agent(s) without cross-committee origin or
/// execution auth.
pub fn is_untriaged_speaker_request_relay(event: &Event, roster: &Roster) -> bool {
    event.kind == Kind::Request
        && event.thread.is_none()
        && event.from == Address::Speaker
        && event.on_behalf_of.is_some()
        && Origin::of(event).is_none()
        && !crate::access::authority::authorizes(event)
        && !event.is_chair_discussion()
        && event.to.iter().any(|a| roster.is_agent_address(a))
        && !event.meta.contains_key(meta::TRIAGE)
}

/// Whether `event` is a candidate for root triage (deterministic or semantic).
pub fn is_triage_candidate(event: &Event, roster: &Roster) -> bool {
    needs_triage(event, &roster.people()) || is_untriaged_speaker_request_relay(event, roster)
}

fn own_agent_triage(
    asker: Option<&crate::Name>,
    to: &[Address],
    roster: &Roster,
    locale: Locale,
) -> Option<TriagePayload> {
    let asker = asker?;
    let owned = |recipient: &Address| {
        recipient
            .as_senator()
            .is_some_and(|agent| roster.owner_of(agent) == Some(asker))
    };
    (!to.is_empty() && to.iter().all(owned)).then(|| {
        ruled_triage(
            TriageVerdict::Agent,
            RULE_OWN_AGENT,
            own_agent_reason(locale),
        )
    })
}

fn request_triage(matched: Option<Vec<MatchedSeatGrant>>, locale: Locale) -> TriagePayload {
    match matched {
        Some(grants) => seat_grant_triage(&grants, locale),
        None => ruled_triage(
            TriageVerdict::NeedsHuman,
            RULE_REQUEST,
            request_rule_reason(locale),
        ),
    }
}

/// Pure deterministic root triage.
///
/// Returns `Some(TriagePayload)` whenever a hard authorization rule applies
/// (`own_agent`, `batch_plan`, `seat_grant`, or `request`), and `None` only
/// when `event` is not a triage candidate or is a cross-principal
/// [`Kind::Question`] that requires optional semantic judgment.
///
/// `committee_agents`: neither a seat grant nor a batch plan releases a request
/// to any other agent. For a batch dispatch the server passes the agents of the
/// Senate that are not removed from the committee, as in
/// [`BatchContext::agents`](crate::BatchContext), and for any other request the
/// agents seated on it, as `Admin::committee_agents` lists them.
/// `Admin::triage_deterministic_root` chooses between them.
pub fn deterministic_root_triage(
    event: &Event,
    roster: &Roster,
    plan_thread: &[Event],
    seat_grants: &SeatGrantFold,
    committee_agents: &[SenatorName],
    locale: Locale,
    now: DateTime<Utc>,
) -> Option<TriagePayload> {
    if !is_triage_candidate(event, roster) {
        return None;
    }
    // A chair's mandate request to itself waits for its person: no
    // own-agent rule, seat grant or Speaker judgment releases it.
    if crate::delegation::is_self_request(&event.kind, &event.from, &event.to) {
        return Some(request_triage(None, locale));
    }
    let asker = human_request_caller(
        &event.from,
        event.on_behalf_of.as_ref(),
        event.source.as_ref(),
        roster,
    );
    if let Some(verdict) = own_agent_triage(asker, &event.to, roster, locale) {
        return Some(verdict);
    }
    if is_dispatch(event) {
        let human_people = roster.human_people();
        return Some(
            match authorize_dispatch(
                event,
                plan_thread,
                &human_people,
                |seat| roster.is_agent(seat) && committee_agents.contains(seat),
                now,
            ) {
                // Earlier versions stored plans for somebody else's agent, and
                // an agent can change hands. The request then waits for its
                // person like one without a plan.
                Ok(grant)
                    if roster.owner_of(&grant.execution_seat) != Some(&grant.authorized_by) =>
                {
                    request_triage(None, locale)
                }
                Ok(grant) => grant.triage(locale),
                Err(refusal) => refusal.triage(locale),
            },
        );
    }
    if event.kind != Kind::Request {
        return None;
    }
    // Exhausted delegation must not fall back to a separate grant.
    let matched = if event.meta.contains_key(meta::DELEGATION_PENDING) {
        None
    } else {
        authorize_seat_grant_event(event, seat_grants, roster, committee_agents, now)
    };
    Some(request_triage(matched, locale))
}

/// Pure deterministic inline verdict for a Speaker chat relay of
/// [`Kind::Request`] addressed to local agent(s).
pub fn deterministic_relay_request_triage(
    chat: &Event,
    to: &[Address],
    roster: &Roster,
    seat_grants: &SeatGrantFold,
    committee_agents: &[SenatorName],
    locale: Locale,
    now: DateTime<Utc>,
) -> TriagePayload {
    let source = chat.source.as_ref();
    let asker = human_request_caller(&Address::Speaker, Some(&chat.from), source, roster);
    if let Some(verdict) = own_agent_triage(asker, to, roster, locale) {
        return verdict;
    }
    let matched = authorize_seat_grant_request(
        &chat.committee,
        &Kind::Request,
        &Address::Speaker,
        Some(&chat.from),
        source,
        to,
        None,
        seat_grants,
        roster,
        committee_agents,
        now,
    );
    request_triage(matched, locale)
}

/// Construct the idempotent Speaker triage `note` for `root_seq`.
pub fn triage_note_event(
    committee: &CommitteeId,
    root_seq: Seq,
    triage: &TriagePayload,
    acted_by: Option<&SenatorName>,
    locale: Locale,
) -> NewEvent {
    let mut note = NewEvent::new(
        committee.clone(),
        Kind::Note,
        Address::Speaker,
        triage_note_body(locale, triage),
    )
    .with_id(derived_event_id(&[
        "triage",
        committee.as_str(),
        &root_seq.to_string(),
    ]))
    .in_thread(root_seq)
    .with_meta(meta::TRIAGE, triage.value());
    if let Some(actor) = acted_by {
        note = note.with_meta(meta::ACTED_BY, json!(actor.as_str()));
    }
    note
}

/// The ID of [`park_on_owner_event`]'s status for a root.
pub(crate) fn owner_park_id(committee: &crate::CommitteeId, root: crate::Seq) -> crate::EventId {
    derived_event_id(&["needs-human", committee.as_str(), &root.to_string()])
}

/// Construct the idempotent Speaker `status` (`Suspended`, `escalated_to` the
/// first unapproved addressed agent's human owner) when `triage.verdict == NeedsHuman`.
pub fn park_on_owner_event(
    root: &Event,
    roster: &Roster,
    triage: &TriagePayload,
    acted_by: Option<&SenatorName>,
    locale: Locale,
) -> Option<NewEvent> {
    let people = roster.people();
    let caller = human_request_caller(
        &root.from,
        root.on_behalf_of.as_ref(),
        root.source.as_ref(),
        roster,
    );
    let human_owner_of = |agent: &SenatorName| {
        roster
            .owner_of(agent)
            .filter(|owner| roster.principal(owner).is_some_and(|p| p.kind.is_person()))
    };
    let owner = root
        .to
        .iter()
        .filter_map(|a| people.as_agent(a))
        .find_map(|agent| {
            human_owner_of(agent)
                .filter(|o| Some(*o) != caller)
                .cloned()
        })
        .or_else(|| {
            root.to
                .iter()
                .filter_map(|a| people.as_agent(a))
                .find_map(|agent| human_owner_of(agent).cloned())
        })
        .or_else(|| {
            root.to
                .iter()
                .filter_map(|a| people.as_agent(a))
                .find_map(|agent| roster.owner_of(agent).cloned())
        })?;
    let reason = triage_reason(locale, triage);
    let mut status = StatusPayload::new(StatusState::Suspended);
    status.escalated_to = Some(owner);
    status.reason = Some(reason.clone());
    let mut event = NewEvent::new(
        root.committee.clone(),
        Kind::Status,
        Address::Speaker,
        reason,
    )
    .with_id(owner_park_id(&root.committee, root.seq))
    .in_thread(root.seq)
    .with_meta(meta::STATUS, status.value());
    if let Some(actor) = acted_by {
        event = event.with_meta(meta::ACTED_BY, json!(actor.as_str()));
    }
    Some(event)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::ids::Name;
    use crate::roster::{Principal, PrincipalKind, SeatedAgent};
    use crate::seat_grant::{RULE_SEAT_GRANT, SeatGrant};

    fn name(s: &str) -> Name {
        Name::new(s).unwrap()
    }

    fn seat(s: &str) -> SenatorName {
        s.parse().unwrap()
    }

    fn committee() -> CommitteeId {
        CommitteeId::new("core").unwrap()
    }

    fn test_roster() -> Roster {
        Roster::new(
            vec![
                Principal::new(name("alice")),
                Principal::new(name("bob")),
                Principal::of_kind(name("ops-team"), PrincipalKind::Team),
                Principal::of_kind(name("ci-svc"), PrincipalKind::Service),
            ],
            vec![
                SeatedAgent::new(seat("claude"), name("alice")),
                SeatedAgent::new(seat("codex"), name("bob")),
                SeatedAgent::new(seat("team-bot"), name("ops-team")),
                SeatedAgent::new(seat("svc-bot"), name("ci-svc")),
            ],
        )
        .unwrap()
    }

    #[test]
    fn human_person_to_own_agent_is_released_under_own_agent_rule() {
        let roster = test_roster();
        let now = Utc::now();
        let req = NewEvent::new(
            committee(),
            Kind::Request,
            Address::Senator(seat("alice")),
            "ship it",
        )
        .to(Address::Senator(seat("claude")))
        .into_event(Seq(1), now);

        let verdict = deterministic_root_triage(
            &req,
            &roster,
            &[],
            &SeatGrantFold::default(),
            &[seat("claude")],
            Locale::En,
            now,
        )
        .expect("deterministic verdict");
        assert_eq!(verdict.verdict, TriageVerdict::Agent);
        assert_eq!(verdict.rule.as_deref(), Some(RULE_OWN_AGENT));
    }

    #[test]
    fn team_and_service_principals_cannot_forge_human_own_agent_requests() {
        let roster = test_roster();
        let now = Utc::now();
        for (principal, bot) in [("ops-team", "team-bot"), ("ci-svc", "svc-bot")] {
            let req = NewEvent::new(
                committee(),
                Kind::Request,
                Address::Senator(seat(principal)),
                "auto-deploy",
            )
            .to(Address::Senator(seat(bot)))
            .into_event(Seq(1), now);

            let verdict = deterministic_root_triage(
                &req,
                &roster,
                &[],
                &SeatGrantFold::default(),
                &[seat(bot)],
                Locale::En,
                now,
            )
            .expect("must fail closed to request rule");
            assert_eq!(
                verdict.verdict,
                TriageVerdict::NeedsHuman,
                "{principal} must not be treated as a human person"
            );
            assert_eq!(verdict.rule.as_deref(), Some(RULE_REQUEST));
        }
    }

    #[test]
    fn cross_principal_question_returns_none_for_optional_semantic_triage() {
        let roster = test_roster();
        let now = Utc::now();
        let q = NewEvent::new(
            committee(),
            Kind::Question,
            Address::Senator(seat("bob")),
            "status?",
        )
        .to(Address::Senator(seat("claude")))
        .into_event(Seq(1), now);

        let verdict = deterministic_root_triage(
            &q,
            &roster,
            &[],
            &SeatGrantFold::default(),
            &[seat("claude")],
            Locale::En,
            now,
        );
        assert_eq!(verdict, None);
    }

    #[test]
    fn seat_grant_releases_authorized_request_and_fails_closed_after_expiry() {
        let roster = test_roster();
        let now = Utc::now();
        let mut fold = SeatGrantFold::new(roster.human_people());
        let grant = SeatGrant {
            committee: committee(),
            target_seat: seat("claude"),
            granted_by: name("alice"),
            grantee: name("bob"),
            include_their_agents: true,
            expires_at: Some(now + chrono::Duration::hours(1)),
            note: None,
        };
        let grant_ev = NewEvent::new(
            committee(),
            Kind::Note,
            Address::Senator(seat("alice")),
            "grant",
        )
        .with_meta(meta::SEAT_GRANT, grant.value())
        .into_event(Seq(1), now);
        fold.observe(&grant_ev);

        let req = NewEvent::new(
            committee(),
            Kind::Request,
            Address::Senator(seat("codex")),
            "run checks",
        )
        .to(Address::Senator(seat("claude")))
        .into_event(Seq(2), now + chrono::Duration::minutes(5));

        let active = deterministic_root_triage(
            &req,
            &roster,
            &[],
            &fold,
            &[seat("claude"), seat("codex")],
            Locale::En,
            now + chrono::Duration::minutes(5),
        )
        .unwrap();
        assert_eq!(active.verdict, TriageVerdict::Agent);
        assert_eq!(active.rule.as_deref(), Some(RULE_SEAT_GRANT));
        assert_eq!(
            active.seat_grants.as_ref().unwrap()[0].grant_id,
            grant_ev.id
        );

        // An inline relay must prove the human's origin. A real chat
        // yields the same decision as a direct request using that grant.
        let mut chat = NewEvent::new(
            committee(),
            Kind::Chat,
            Address::Senator(seat("bob")),
            "test",
        )
        .into_event(Seq(3), now);
        let relay = |chat: &Event, to: &[Address]| {
            deterministic_relay_request_triage(
                chat,
                to,
                &roster,
                &fold,
                &[seat("claude")],
                Locale::En,
                now,
            )
        };
        let own = [Address::Senator(seat("codex"))];
        assert_eq!(relay(&chat, &own).verdict, TriageVerdict::NeedsHuman);
        chat.source =
            Some(serde_json::from_value(json!({"platform":"test","group_id":"test"})).unwrap());
        assert_eq!(relay(&chat, &own).rule.as_deref(), Some(RULE_OWN_AGENT));
        assert_eq!(relay(&chat, &req.to), active);
        chat.source.as_mut().unwrap().sender_is_bot = true;
        assert_eq!(relay(&chat, &req.to).verdict, TriageVerdict::NeedsHuman);

        let expired = deterministic_root_triage(
            &req,
            &roster,
            &[],
            &fold,
            &[seat("claude"), seat("codex")],
            Locale::En,
            now + chrono::Duration::hours(2),
        )
        .unwrap();
        assert_eq!(expired.verdict, TriageVerdict::NeedsHuman);
        assert_eq!(expired.rule.as_deref(), Some(RULE_REQUEST));
    }

    #[test]
    fn multi_recipient_request_parks_on_unapproved_foreign_owner_not_caller() {
        let roster = test_roster();
        let now = Utc::now();
        let fold = SeatGrantFold::with_human_people(roster.people(), roster.human_people());
        // Alice owns `claude`, Bob owns `codex`. Alice requests `[claude, codex]`
        // without a SeatGrant from Bob: `park_on_owner_event` must escalate to
        // Bob (the unapproved seat's owner), NOT back to Alice!
        let req = NewEvent::new(
            committee(),
            Kind::Request,
            Address::Senator(seat("alice")),
            "modify both repos",
        )
        .to(Address::Senator(seat("claude")))
        .to(Address::Senator(seat("codex")))
        .into_event(Seq(1), now);
        let verdict = deterministic_root_triage(
            &req,
            &roster,
            &[],
            &fold,
            &[seat("claude"), seat("codex")],
            Locale::En,
            now,
        )
        .unwrap();
        assert_eq!(verdict.verdict, TriageVerdict::NeedsHuman);
        let parked = park_on_owner_event(&req, &roster, &verdict, None, Locale::En).unwrap();
        let status: StatusPayload =
            serde_json::from_value(parked.meta.get(meta::STATUS).unwrap().clone()).unwrap();
        assert_eq!(status.escalated_to, Some(name("bob")));
    }
}
