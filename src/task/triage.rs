//! Pure deterministic task-root triage and authorization rules.
//!
//! Senate enforces every deterministic authorization boundary directly,
//! regardless of whether the built-in model session is enabled, disabled, or
//! experiencing provider failures:
//!
//! 1. [`RULE_OWN_AGENT`]: a human person (`PrincipalKind::Person`, never a
//!    `Team` or `Service`) addressing their own agent(s) directly (or through
//!    a non-simulated Speaker chat relay).
//! 2. [`RULE_REQUEST`]: any other root [`Kind::Request`] fails closed to
//!    [`TriageVerdict::NeedsHuman`] and is parked on the target seat's owner.
//!
//! Only non-`own_agent` [`Kind::Question`] roots return `None`, indicating
//! that semantic triage is optional and may be delegated to an
//! active intelligent worker if one is on duty.

use std::fmt::Write as _;

use serde_json::json;

use crate::address::Address;
use crate::derived_ids::derived_event_id;
use crate::event::{Event, Kind, NewEvent, Source, StatusState, meta};
use crate::ids::{CommitteeId, Name, Seq};
use crate::locale::Locale;
use crate::locator::Origin;
use crate::memory::one_line;
use crate::roster::{People, Roster};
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
        && crate::Handoff::of(event).is_none()
        && event.to.iter().any(|a| roster.is_agent_address(a))
        && !event.meta.contains_key(meta::TRIAGE)
}

/// Whether `event` is a candidate for root triage (deterministic or semantic).
pub fn is_triage_candidate(event: &Event, roster: &Roster) -> bool {
    // First what costs nothing: the writer asks this of every event.
    event.thread.is_none()
        && matches!(event.kind, Kind::Question | Kind::Request)
        && (needs_triage(event, &roster.people())
            || is_untriaged_speaker_request_relay(event, roster))
}

/// Whether `event` is an agent's `request` posted inside an existing
/// thread. Thread membership is no grant: such a request carries no
/// execution authority of its own, whatever its root was authorized for.
pub fn is_agent_request_in_thread(event: &Event, people: &People) -> bool {
    event.kind == Kind::Request
        && event.thread.is_some()
        && people.is_agent_address(&event.from)
        && !crate::access::authority::authorizes(event)
}

/// The person who makes a request as themselves, directly or through a real
/// chat that the Speaker relays. Everybody else speaks for somebody.
fn human_request_caller<'a>(
    from: &'a Address,
    on_behalf_of: Option<&'a Address>,
    source: Option<&Source>,
    roster: &Roster,
) -> Option<&'a Name> {
    if source.is_some_and(|s| s.simulated || s.sender_is_bot) {
        return None;
    }
    match on_behalf_of {
        None => from.as_senator(),
        Some(person) if *from == Address::Speaker && source.is_some() => person.as_senator(),
        Some(_) => None,
    }
    .filter(|caller| roster.is_human_person(caller))
    .map(SenatorName::name)
}

/// The person who wrote `event` as themselves.
#[cfg(feature = "memory")]
pub(crate) fn written_by_person<'a>(event: &'a Event, roster: &Roster) -> Option<&'a Name> {
    let (behalf, source) = (event.on_behalf_of.as_ref(), event.source.as_ref());
    human_request_caller(&event.from, behalf, source, roster)
}

fn own_agent_triage(
    asker: Option<&Name>,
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

fn request_triage(locale: Locale) -> TriagePayload {
    ruled_triage(
        TriageVerdict::NeedsHuman,
        RULE_REQUEST,
        request_rule_reason(locale),
    )
}

/// Pure deterministic root triage.
///
/// Returns `Some(TriagePayload)` whenever a hard authorization rule applies
/// (`own_agent` or `request`), and `None` only when `event` is not a triage
/// candidate or is a cross-principal [`Kind::Question`] that requires optional
/// semantic judgment.
pub fn deterministic_root_triage(
    event: &Event,
    roster: &Roster,
    locale: Locale,
) -> Option<TriagePayload> {
    if !is_triage_candidate(event, roster) {
        return None;
    }
    // A chair's request to itself waits for its person: no own-agent rule or
    // Speaker judgment releases it.
    if crate::delegation::is_self_request(&event.kind, &event.from, &event.to) {
        return Some(request_triage(locale));
    }
    let asker = human_request_caller(
        &event.from,
        event.on_behalf_of.as_ref(),
        event.source.as_ref(),
        roster,
    );
    own_agent_triage(asker, &event.to, roster, locale)
        .or_else(|| (event.kind == Kind::Request).then(|| request_triage(locale)))
}

/// Pure deterministic inline verdict for a Speaker chat relay of
/// [`Kind::Request`] addressed to local agent(s).
pub fn deterministic_relay_request_triage(
    chat: &Event,
    to: &[Address],
    roster: &Roster,
    locale: Locale,
) -> TriagePayload {
    let source = chat.source.as_ref();
    let asker = human_request_caller(&Address::Speaker, Some(&chat.from), source, roster);
    own_agent_triage(asker, to, roster, locale).unwrap_or_else(|| request_triage(locale))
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
fn owner_park_id(committee: &crate::CommitteeId, root: crate::Seq) -> crate::EventId {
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

/// What a rule says of `root`, and what of that is still to be written.
/// `thread` is what the log holds of its thread.
#[cfg(feature = "memory")]
pub(crate) fn rule_on_root(
    root: &Event,
    thread: &[Event],
    roster: &Roster,
    locale: Locale,
) -> (Option<TriagePayload>, Vec<NewEvent>) {
    let mut missing = Vec::new();
    if !is_triage_candidate(root, roster) {
        return (None, missing);
    }
    let replies = || thread.iter().filter(|e| e.thread == Some(root.seq));
    let written = replies()
        .filter(|e| e.from == Address::Speaker)
        .find_map(|e| Some((e.seq, TriagePayload::of(e)?)));
    let (verdict, may_park) = match written {
        // The wait for the owner may be added only while the verdict is the
        // last word. Never override later handling.
        Some((seq, verdict)) => {
            let last = thread.last().is_some_and(|last| last.seq == seq);
            let settled = replies().any(|e| e.kind == Kind::Status);
            (verdict, last && !settled)
        }
        None => {
            let Some(verdict) = deterministic_root_triage(root, roster, locale) else {
                return (None, missing);
            };
            let (committee, seq) = (&root.committee, root.seq);
            missing.push(triage_note_event(committee, seq, &verdict, None, locale));
            (verdict, true)
        }
    };
    if may_park && verdict.verdict == TriageVerdict::NeedsHuman {
        missing.extend(park_on_owner_event(root, roster, &verdict, None, locale));
    }
    (Some(verdict), missing)
}

/// Whether `event` is what the server wrote to triage its thread: the verdict, or
/// the wait for an owner that follows it.
#[cfg(feature = "memory")]
pub(crate) fn is_triage(event: &Event) -> bool {
    let is_park = |root| event.id == owner_park_id(&event.committee, root);
    TriagePayload::of(event).is_some() || event.thread.is_some_and(is_park)
}

/// Whether the thread of `root` holds nothing but the root and its triage.
#[cfg(feature = "memory")]
pub(crate) fn is_untouched(root: &Event, thread: &[Event]) -> bool {
    (thread.iter()).all(|event| event.seq == root.seq || is_triage(event))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::roster::{Principal, PrincipalKind, SeatedAgent};
    use chrono::Utc;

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

        let verdict =
            deterministic_root_triage(&req, &roster, Locale::En).expect("deterministic verdict");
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

            let verdict = deterministic_root_triage(&req, &roster, Locale::En)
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

        let verdict = deterministic_root_triage(&q, &roster, Locale::En);
        assert_eq!(verdict, None);
    }

    #[test]
    fn only_an_agents_unapproved_request_in_a_thread_is_one() {
        let people = test_roster().people();
        let at = |kind: Kind, from: &str, thread: Option<Seq>| {
            let mut event = NewEvent::new(committee(), kind, Address::Senator(seat(from)), "x")
                .to(Address::Senator(seat("claude")))
                .into_event(Seq(9), Utc::now());
            event.thread = thread;
            is_agent_request_in_thread(&event, &people)
        };
        let thread = Some(Seq(1));
        assert!(at(Kind::Request, "codex", thread));
        assert!(!at(Kind::Request, "codex", None));
        assert!(!at(Kind::Question, "codex", thread));
        assert!(!at(Kind::Request, "bob", thread));
    }

    #[test]
    fn a_relay_counts_as_its_person_only_from_a_real_chat() {
        let roster = test_roster();
        let from = Address::Senator(seat("bob"));
        let mut chat = NewEvent::new(committee(), Kind::Chat, from.clone(), "test")
            .into_event(Seq(3), Utc::now());
        // What a relay is told, and what the same request gets as a root.
        let both = |chat: &Event, to: &str| {
            let to = [Address::Senator(seat(to))];
            let relayed = deterministic_relay_request_triage(chat, &to, &roster, Locale::En);
            let mut root = chat.clone();
            root.kind = Kind::Request;
            root.from = Address::Speaker;
            root.on_behalf_of = Some(chat.from.clone());
            root.to = to.into();
            let judged = deterministic_root_triage(&root, &roster, Locale::En).unwrap();
            assert_eq!(judged, relayed);
            relayed.rule.unwrap()
        };
        assert_eq!(both(&chat, "codex"), RULE_REQUEST);
        chat.source =
            Some(serde_json::from_value(json!({"platform":"test","group_id":"test"})).unwrap());
        assert_eq!(both(&chat, "codex"), RULE_OWN_AGENT);
        assert_eq!(both(&chat, "claude"), RULE_REQUEST);
        chat.source.as_mut().unwrap().simulated = true;
        assert_eq!(both(&chat, "codex"), RULE_REQUEST);
        let source = chat.source.as_mut().unwrap();
        (source.simulated, source.sender_is_bot) = (false, true);
        assert_eq!(both(&chat, "codex"), RULE_REQUEST);

        // An agent that names a person is not that person, whatever it adds.
        for sender_is_bot in [None, Some(false), Some(true)] {
            let mut root = NewEvent::new(
                committee(),
                Kind::Request,
                Address::Senator(seat("claude")),
                "x",
            )
            .to(Address::Senator(seat("codex")))
            .into_event(Seq(4), Utc::now());
            root.on_behalf_of = Some(from.clone());
            root.source = sender_is_bot.map(|bot| {
                let mut source = chat.source.clone().unwrap();
                source.sender_is_bot = bot;
                source
            });
            let judged = deterministic_root_triage(&root, &roster, Locale::En).unwrap();
            assert_eq!(judged.verdict, TriageVerdict::NeedsHuman);
        }
    }

    /// The verdict is stored, and the wait for the owner is not.
    #[cfg(feature = "memory")]
    #[test]
    fn a_wait_is_added_only_while_the_verdict_is_the_last_word() {
        let roster = test_roster();
        let by = |who: &str, kind| {
            NewEvent::new(committee(), kind, Address::Senator(seat(who)), "ship it")
        };
        let to = Address::Senator(seat("claude"));
        let root = by("codex", Kind::Request)
            .to(to)
            .into_event(Seq(1), Utc::now());
        let ruled = deterministic_root_triage(&root, &roster, Locale::En).unwrap();
        let verdict = || triage_note_event(&committee(), root.seq, &ruled, None, Locale::En);
        let word = |kind| by("claude", kind).in_thread(root.seq);
        let missing = |replies: Vec<NewEvent>| {
            let replies = (2..).zip(replies);
            let replies = replies.map(|(seq, reply)| reply.into_event(Seq(seq), Utc::now()));
            let thread: Vec<Event> = std::iter::once(root.clone()).chain(replies).collect();
            let (_, missing) = rule_on_root(&root, &thread, &roster, Locale::En);
            missing.into_iter().map(|e| e.kind).collect::<Vec<_>>()
        };
        assert_eq!(missing(vec![]), [Kind::Note, Kind::Status]);
        assert_eq!(missing(vec![verdict()]), [Kind::Status]);
        assert_eq!(missing(vec![verdict(), word(Kind::Note)]), []);
        // Somebody spoke before the verdict, or had begun by then.
        let before = |kind| missing(vec![word(kind), verdict()]);
        assert_eq!(before(Kind::Note), [Kind::Status]);
        assert_eq!(before(Kind::Status), []);
    }

    #[test]
    fn multi_recipient_request_parks_on_unapproved_foreign_owner_not_caller() {
        let roster = test_roster();
        let now = Utc::now();
        // Alice owns `claude`, Bob owns `codex`. Alice requests `[claude, codex]`
        // `park_on_owner_event` must escalate to Bob (the unapproved seat's
        // owner), NOT back to Alice!
        let req = NewEvent::new(
            committee(),
            Kind::Request,
            Address::Senator(seat("alice")),
            "modify both repos",
        )
        .to(Address::Senator(seat("claude")))
        .to(Address::Senator(seat("codex")))
        .into_event(Seq(1), now);
        let verdict = deterministic_root_triage(&req, &roster, Locale::En).unwrap();
        assert_eq!(verdict.verdict, TriageVerdict::NeedsHuman);
        let parked = park_on_owner_event(&req, &roster, &verdict, None, Locale::En).unwrap();
        let status: StatusPayload =
            serde_json::from_value(parked.meta.get(meta::STATUS).unwrap().clone()).unwrap();
        assert_eq!(status.escalated_to, Some(name("bob")));
    }
}
