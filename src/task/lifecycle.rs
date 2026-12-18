//! Model-free deterministic lifecycle and maintenance rules.
//!
//! Two thread-maintenance transitions never require an LLM:
//!
//! 1. **Closing open questions to gone seats** ([`gone_seat_for_recipients`],
//!    [`seat_removed_note_event`]): when every recipient of an open question is
//!    either a local non-person seat unseated in the committee log
//!    ([`crate::CommitteeSeatAction::Unseat`]) or a child Senate seat omitted
//!    from a child Senate that has reported since startup, the Speaker's office
//!    appends one idempotent `Kind::Note` carrying [`crate::meta::SEAT_REMOVED`]
//!    so the thread closes without silently re-routing the question.
//! 2. **Deterministic hold notices on non-question messages to an offline child
//!    Senate** ([`offline_child_target`], [`child_offline_hold_note_event`]):
//!    while a `Kind::Question` to an offline child goes onto the Speaker's
//!    docket so a desk worker or human Speaker may answer or hold it, a
//!    `Kind::Request` or `Kind::Note` to an offline child is never performed in
//!    the absent child's name and deterministically receives one idempotent
//!    `Kind::Note` carrying [`crate::meta::CHILD_OFFLINE`].

use chrono::{DateTime, Utc};
use serde_json::json;

use crate::alias::CommitteeAliases;
use crate::{
    Address, ChildSenate, CommitteeId, Event, Kind, Locale, Locator, NewEvent, Roster, SenatorName,
    Seq, derived_event_id, docket, meta,
};

/// Localized text of the office note closing a question whose recipient seat is gone.
pub fn seat_removed_text(locale: Locale, seat: &str) -> String {
    match locale {
        Locale::Zh => format!(
            "{seat} 已不在本委员会，这个问题不会再有回答，Speaker 也没有转给别人。需要的话请重新提问。"
        ),
        Locale::En => format!(
            "{seat} is no longer on this committee, so this question will not be answered there, and the Speaker has not passed it to anyone else. Ask again if you still need it."
        ),
    }
}

/// Format a gone seat string (`[senator::<name>]`, `senator::<name>`, or child
/// [`Locator`]) for human display.
pub fn format_gone_seat_shown(
    committee: &CommitteeId,
    seat: &str,
    aliases: &CommitteeAliases,
    roster: &Roster,
) -> String {
    let bare = seat
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(seat);
    match bare.parse::<Address>() {
        Ok(address @ Address::Senator(_)) => {
            let Some(agent) = address.as_senator() else {
                return address.in_text();
            };
            if let Some(alias) = aliases.alias_of(committee, agent) {
                return Address::senator(alias).in_text();
            }
            if !roster.is_person(agent)
                && agent.is_session_name()
                && let Some(owner) = roster.owner_of(agent)
            {
                let short = crate::alias::short_name(agent);
                if short != agent.as_str()
                    && let Some((runtime, id)) = short.split_once('-')
                {
                    let person = roster
                        .principal(owner)
                        .and_then(crate::Principal::display_name)
                        .unwrap_or(owner.as_str());
                    let siblings = roster
                        .seated()
                        .iter()
                        .filter(|s| s.owner.as_ref() == Some(owner))
                        .filter(|s| aliases.alias_of(committee, &s.name).is_none())
                        .filter_map(|s| {
                            let sh = crate::alias::short_name(&s.name);
                            (sh != s.name.as_str())
                                .then(|| sh.split_once('-').map(|(r, _)| r.to_owned()))?
                        })
                        .filter(|r| r == runtime)
                        .count();
                    return if siblings > 1 {
                        format!("{person}·{runtime}({id})")
                    } else {
                        format!("{person}·{runtime}")
                    };
                }
            }
            let shown = aliases.display_name(Some(committee), agent);
            if shown == agent.as_str() {
                address.in_text()
            } else {
                shown
                    .parse::<SenatorName>()
                    .map_or(shown, |name| Address::senator(&name).in_text())
            }
        }
        _ => format!("[{bare}]"),
    }
}

/// Return the canonical gone-seat identifier (`senator::<agent>` or child
/// [`Locator`] string) when `to` is non-empty and **every** recipient is a
/// seat known to be gone.
///
/// A person, the Speaker's desk without a named child seat, or a child Senate
/// that has not reported its seats since startup (`last_seen.is_none()`) is
/// never considered gone.
pub fn gone_seat_for_recipients(
    to: &[Address],
    intended: Option<&Locator>,
    mut is_person: impl FnMut(&SenatorName) -> bool,
    mut is_unseated: impl FnMut(&SenatorName) -> bool,
    children: &[ChildSenate],
) -> Option<String> {
    let mut gone = None;
    for address in to {
        let seat = match address {
            Address::Senator(agent) if !is_person(agent) && is_unseated(agent) => address.in_text(),
            Address::Child { senate, committee } => {
                let intended = intended?;
                let seat = intended.address().as_senator()?;
                if intended.senate()?.name() != senate {
                    return None;
                }
                let child = children.iter().find(|c| c.name == *senate)?;
                child.last_seen?;
                let declared = child
                    .seats
                    .iter()
                    .any(|s| s.committee == *committee && s.senator == *seat);
                if declared {
                    return None;
                }
                intended.to_string()
            }
            _ => return None,
        };
        gone.get_or_insert(seat);
    }
    gone
}

/// Build the idempotent office `Kind::Note` closing open question `question_seq`
/// whose recipient seat is gone (`meta.seat_removed`).
pub fn seat_removed_note_event(
    committee: &CommitteeId,
    question_seq: Seq,
    question_from: &Address,
    seat_meta: &str,
    seat_shown: &str,
    locale: Locale,
    acted_by: Option<&SenatorName>,
) -> NewEvent {
    let mut note = NewEvent::new(
        committee.clone(),
        Kind::Note,
        Address::Speaker,
        seat_removed_text(locale, seat_shown),
    )
    .with_id(derived_event_id(&[
        "seat-removed",
        committee.as_str(),
        &question_seq.to_string(),
    ]))
    .in_thread(question_seq)
    .with_meta(meta::SEAT_REMOVED, json!(seat_meta));
    if *question_from != Address::Speaker {
        note = note.to(question_from.clone());
    }
    if let Some(actor) = acted_by {
        note = note.with_meta(meta::ACTED_BY, json!(actor.as_str()));
    }
    note
}

/// Return the offline child Senate and child desk address targeted by root `event`,
/// if `event` is a root `Question`, `Request`, or `Note` addressed to a child
/// known to be offline at `now`.
pub fn offline_child_target(
    event: &Event,
    children: &[ChildSenate],
    now: DateTime<Utc>,
) -> Option<(ChildSenate, Address)> {
    if event.thread.is_some() || !matches!(event.kind, Kind::Question | Kind::Request | Kind::Note)
    {
        return None;
    }
    event.to.iter().find_map(|address| {
        let Address::Child { senate, .. } = address else {
            return None;
        };
        children
            .iter()
            .find(|c| c.name == *senate && c.is_offline(now))
            .map(|child| (child.clone(), address.clone()))
    })
}

/// Build the idempotent office `Kind::Note` informing the sender that root
/// `event` is held until offline child `child` reconnects (`meta.child_offline`).
pub fn child_offline_hold_note_event(
    event: &Event,
    child: &ChildSenate,
    now: DateTime<Utc>,
    locale: Locale,
    acted_by: Option<&SenatorName>,
) -> NewEvent {
    let away = child
        .last_seen
        .map_or_else(chrono::Duration::zero, |seen| now - seen);
    let mut line = NewEvent::new(
        event.committee.clone(),
        Kind::Note,
        Address::Speaker,
        docket::child_offline_held(locale, &child.name, away),
    )
    .with_id(derived_event_id(&[
        "child-offline",
        event.committee.as_str(),
        &event.seq.to_string(),
    ]))
    .in_thread(event.seq)
    .with_meta(meta::CHILD_OFFLINE, json!(child.name.as_str()));
    let asker = event.on_behalf_of.as_ref().unwrap_or(&event.from);
    if *asker != Address::Speaker {
        line = line.to(asker.clone());
    }
    if let Some(actor) = acted_by {
        line = line.with_meta(meta::ACTED_BY, json!(actor.as_str()));
    }
    line
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Name;

    fn committee() -> CommitteeId {
        CommitteeId::new("refund-v2").expect("committee")
    }

    fn senator(s: &str) -> SenatorName {
        s.parse().expect("senator")
    }

    #[test]
    fn gone_seat_requires_every_recipient_to_be_gone_and_never_marks_people() {
        let unseated = senator("codex-away");
        let live = senator("claude-live");
        let person = senator("alice");

        assert_eq!(
            gone_seat_for_recipients(
                &[Address::senator(&unseated)],
                None,
                |s| s == &person,
                |s| s == &unseated,
                &[],
            ),
            Some("[senator::codex-away]".into())
        );

        // Mixed recipients where one agent is still seated -> not gone.
        assert_eq!(
            gone_seat_for_recipients(
                &[Address::senator(&unseated), Address::senator(&live)],
                None,
                |s| s == &person,
                |s| s == &unseated,
                &[],
            ),
            None
        );

        // A human person is never treated as a gone seat.
        assert_eq!(
            gone_seat_for_recipients(
                &[Address::senator(&person)],
                None,
                |s| s == &person,
                |_| true,
                &[],
            ),
            None
        );
    }

    #[test]
    fn gone_child_seat_requires_fresh_report_omitting_seat() {
        let child_name = Name::new("bob-desk").unwrap();
        let to = [Address::child(child_name.clone(), committee())];
        let intended: Locator = "bob-desk::refund-v2::senator::codex".parse().unwrap();

        let unreported = ChildSenate::new(child_name.clone(), senator("bob"));
        assert_eq!(
            gone_seat_for_recipients(&to, Some(&intended), |_| false, |_| false, &[unreported]),
            None,
            "never-reported child does not close questions"
        );

        let mut reported_empty = ChildSenate::new(child_name, senator("bob"));
        reported_empty.last_seen = Some(Utc::now());
        assert_eq!(
            gone_seat_for_recipients(
                &to,
                Some(&intended),
                |_| false,
                |_| false,
                &[reported_empty],
            ),
            Some("bob-desk::refund-v2::senator::codex".into())
        );
    }

    #[test]
    fn derived_ids_match_speaker_engine_domain_for_idempotent_replay() {
        let c = committee();
        let seat_note = seat_removed_note_event(
            &c,
            Seq(42),
            &Address::senator(&senator("alice")),
            "senator::copilot",
            "[senator::copilot]",
            Locale::En,
            None,
        );
        assert_eq!(
            seat_note.id,
            derived_event_id(&["seat-removed", "refund-v2", "42"])
        );

        let now = Utc::now();
        let mut child = ChildSenate::new(Name::new("north-desk").unwrap(), senator("bob"));
        child.last_seen = Some(now - chrono::Duration::minutes(10));
        let req = NewEvent::new(
            c.clone(),
            Kind::Request,
            Address::senator(&senator("alice")),
            "Deploy release",
        )
        .to(Address::child(child.name.clone(), c.clone()))
        .into_event(Seq(77), now);
        assert!(offline_child_target(&req, std::slice::from_ref(&child), now).is_some());

        let hold = child_offline_hold_note_event(&req, &child, now, Locale::En, None);
        assert_eq!(
            hold.id,
            derived_event_id(&["child-offline", "refund-v2", "77"])
        );
        assert_eq!(hold.meta[meta::CHILD_OFFLINE], json!("north-desk"));
    }
}
