//! What the server refuses to store, by who is speaking.
//!
//! Both the HTTP API and the in-process hub apply these rules: which metadata
//! keys a sender may write, and what a sender that may not change state (a
//! guest) may not write at all.

use super::ops::Sender;
use crate::{Address, Kind, NewEvent, meta};

/// Who may put a metadata key on a message they send. The server writes any but
/// a retired one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MayWrite {
    /// Nobody, the server included. Versions before 0.10 used the key. It means
    /// nothing here, but one of them that opens the log after this version would
    /// still take it for what it was, a grant among them.
    Retired,
    /// The server, its built-in Speaker included.
    Server,
    /// The Speaker's office.
    Speaker,
    /// The Speaker's office or that of a child Senate. A senator with such a key
    /// could pass a message off as the desk's, or have the server relay a
    /// "Speaker's" answer into another committee's thread.
    Office,
    /// A person's machine that the server knows by its own identity.
    Bridge,
    /// Every sender. Where the key is read, its content is checked, or who
    /// wrote it.
    Anyone,
}

/// Who may write `key`, and whether it carries or causes a change of state,
/// which is not for a guest or an external bot. `None` for a key that means
/// nothing to the server.
///
/// Every key of [`meta`] is here, once. The kind of event a key belongs on is up
/// to the check of its content. Two more rules depend on where a message goes:
/// a duty stays on its committee (`routing::append_intended`), and a conference
/// has no threads to report on (`check_room_post`).
pub(crate) fn key(key: &str) -> Option<(MayWrite, bool)> {
    use MayWrite::*;
    Some(match key {
        // Batch plans, the child requests that a person's approval allowed, seat
        // grants, and the origin of a configured trigger's message.
        "batch_dispatch"
        | "batch_plan"
        | "batch_plan_revoke"
        | "batch_receipt"
        | "delegation"
        | "delegation_budget"
        | "delegation_pending"
        | "delegation_revoked"
        | "delegation_usage"
        | "seat_grant"
        | "seat_grant_revoke"
        | "trigger" => (Retired, false),

        meta::ACTION_DISPATCH
        | meta::AGENDA
        | meta::HANDOFF
        | meta::HANDOFF_ACCEPTED
        | meta::ORDER_RUN
        | meta::PROPOSAL_VOTE
        | meta::SECRETARY_APPOINTMENT
        | meta::STANDING_ORDER
        | meta::WORK => (Server, true),
        meta::CHAIR_DISCUSSION
        | meta::COMMITTEE_ARCHIVE
        | meta::COMMITTEE_SEAT
        | meta::COMMITTEE_VISIBILITY
        | meta::DESK_WORKER_INTAKE
        | meta::EXECUTION_REFUSED
        | meta::FOR_OFFICE
        | meta::IN_PERSON
        | meta::JOINT
        | meta::JOINT_AUTHORIZER
        | meta::JOINT_RECIPIENT
        | meta::MANDATE_REVOKED
        | meta::PICK
        | meta::REDIRECTED
        | meta::SECRETARY_DELIVERY
        | meta::SECRETARY_SUMMON
        | meta::SERVICE_RESULT
        | meta::SERVICE_RUN
        | meta::SERVICE_TASK
        | meta::THREAD_ASSIGNEE
        | meta::THREAD_FORWARD => (Server, false),

        meta::BRIEF_TOP
        | meta::DIGEST
        | meta::OUTPUT_LEVEL
        | meta::PROVISIONAL
        // A bridge holds a root until its verdict arrives: a senator that wrote
        // one could release its own question.
        | meta::TRIAGE => (Speaker, true),
        // It takes a question for an offline child Senate off the desk.
        meta::CHILD_OFFLINE
        | meta::DESK_OUTCOME
        | meta::DESK_PERSON
        | meta::EXECUTION_AUTH
        | meta::INITIATED_BY
        // A forged step could steer or close a person's orchestration.
        | meta::ORCHESTRATION => (Speaker, false),

        meta::ACTED_BY
        | meta::ANSWERED_BY
        | meta::CONFERENCE_DECISION
        | meta::CONFERENCE_ID
        | meta::CONFERENCE_INVITE
        | meta::CONFERENCE_PUSH_TARGETS
        | meta::CONFERENCE_REPORT
        | meta::CONFERENCE_STATE
        | meta::FORWARDED_TO
        // Also a senator's, about a thread of its own committee.
        | meta::ORIGIN
        | meta::RELAYED_EVENT_ID => (Office, false),

        meta::VERIFIED_ORIGIN => (Bridge, false),

        // Of these only what the server or the Speaker wrote counts.
        meta::BINDING | meta::EXTERNAL_BOT_SEAT | meta::PRESENCE | meta::TAKEOVER => {
            (Anyone, true)
        }
        meta::CHAIR
        | meta::COMMITTEE_SEAT_POLICY
        | meta::SEAT_REMOVED
        | meta::SEAT_REQUEST
        | meta::WATCHDOG => (Anyone, false),
        // The content says who may write them.
        meta::CHECKPOINT
        | meta::DUTY
        | meta::MEMORY
        | meta::PROPOSAL
        | meta::PROPOSED_BY
        | meta::STATUS
        | meta::SUPERSEDES => (Anyone, true),
        meta::ACTION_RECEIPT
        | meta::COMPANION
        | meta::EXPECTED_APPOINTMENT
        | meta::HANDED_TO
        | meta::INTENDED
        | meta::SEEN
        | meta::THREAD_OPERATION => (Anyone, false),
        // They describe a message and decide nothing.
        meta::ADDRESSING
        | meta::APPROVAL_CLOSED
        | meta::APPROVAL_WAIT
        | meta::BOT_CALL_ID
        | meta::BRIEF_TOP_REVISION
        | meta::BRIEF_TOP_THROUGH
        | meta::CANDIDATE_REFS
        | meta::DELIVERY_CHECK
        | meta::HOSTED_APPROVAL
        | meta::MENTIONS
        | meta::OVERRIDES
        | meta::PROMPT_ANSWER
        | meta::RELAYED_FROM
        | meta::RELAY_ASKED_PERSON
        | meta::REPLY_TO
        | meta::SOURCES
        | meta::THREAD_ROOT
        | meta::TOPIC => (Anyone, false),
        _ => return None,
    })
}

fn may_write(name: &str) -> Option<MayWrite> {
    key(name).map(|(who, _)| who)
}

fn changes_state(name: &str) -> bool {
    key(name).is_some_and(|(_, state)| state)
}

/// Ends the refusal of a retired key.
pub(crate) const RETIRED_KEY: &str = "belongs to a feature that SINS 0.10 removed";

/// What a message may not carry, whoever sends it.
pub(crate) fn check_retired_keys(event: &NewEvent) -> Result<(), String> {
    let retired = |name: &&String| may_write(name) == Some(MayWrite::Retired);
    match event.meta.keys().find(retired) {
        Some(name) => Err(format!("meta.{name} {RETIRED_KEY}")),
        None => Ok(()),
    }
}

/// What `sender` may not put on `event`, whatever the value: so no event in the
/// log looks like one that somebody else wrote. `bridge`: whether it came over a
/// connection that the server knows as this machine's.
pub(crate) fn check_keys(event: &NewEvent, sender: Sender, bridge: bool) -> Result<(), String> {
    let refused = event.meta.keys().find_map(|name| {
        let why = match may_write(name)? {
            MayWrite::Anyone => return None,
            MayWrite::Bridge if bridge => return None,
            MayWrite::Speaker if sender == Sender::Speaker => return None,
            MayWrite::Office if sender != Sender::Senator => return None,
            MayWrite::Office if name == meta::ORIGIN && is_about_own_thread(event) => return None,
            MayWrite::Retired => RETIRED_KEY,
            MayWrite::Server => "is written by the server",
            MayWrite::Speaker => "is written by the Speaker's office",
            MayWrite::Office => "is written by the Speaker's office, not by senators",
            MayWrite::Bridge => "is reserved for the authenticated machine bridge",
        };
        Some(format!("meta.{name} {why}"))
    });
    refused.map_or(Ok(()), Err)
}

/// A senator's escalation points back at the thread it is about, on its own
/// committee: an origin there is no claim to speak for the office.
fn is_about_own_thread(event: &NewEvent) -> bool {
    crate::Origin::of_new(event).is_some_and(|origin| {
        origin.locator.committee() == Some(&event.committee)
            && origin.locator.as_address().is_none()
    })
}

/// Kinds that change state: a binding, a decision, a presence transition, a
/// checkpoint, a task's status, and a request (a work order: it asks someone
/// to *do* something).
const STATE_KINDS: [Kind; 6] = [
    Kind::Binding,
    Kind::Decision,
    Kind::Presence,
    Kind::Checkpoint,
    Kind::Status,
    Kind::Request,
];

/// A sender that [may not change state](crate::Address::may_change_state)
/// (a guest) may ask and say things, and be answered; it may not write a
/// kind or a meta key that changes state. Bot provenance also constrains
/// what a privileged sender may relay.
pub(crate) fn check_may_change_state(event: &NewEvent) -> Result<(), String> {
    // Carry the restriction across Speaker relays and parent uplinks even
    // when the envelope itself is from a privileged address.
    if let Some(source) = event.source.as_ref().filter(|s| s.sender_is_bot) {
        let bot = |address: &Address| {
            address.as_guest().is_some_and(|guest| {
                guest.platform() == source.platform
                    && source.sender_bot_id.as_deref() == Some(guest.id())
            })
        };
        let permitted = match event.kind {
            Kind::Chat => {
                bot(&event.from)
                    && event.on_behalf_of.is_none()
                    && event.to.iter().all(|to| *to == Address::Speaker)
            }
            Kind::Question => {
                matches!(event.from, Address::Speaker | Address::Committee)
                    && event.on_behalf_of.as_ref().is_none_or(bot)
                    && !event
                        .meta
                        .keys()
                        .any(|name| name != meta::TRIAGE && changes_state(name))
            }
            // The Speaker records a bot's reply to a call it made: in the
            // call's thread, correlated by its call id, carrying nothing
            // that changes state. That the call exists, went to this bot and
            // carries this id is the committee writer's to check
            // (`unsolicited external bot answers are refused`).
            Kind::Answer => is_solicited_bot_answer_shape(event),
            _ => false,
        };
        if !permitted {
            return Err("external bots may only ask questions through the Speaker".into());
        }
    }
    if event.from.may_change_state() {
        return Ok(());
    }
    if STATE_KINDS.contains(&event.kind) {
        return Err(format!(
            "{} may ask questions and read answers, not write {} events",
            event.from, event.kind
        ));
    }
    if let Some(key) = event.meta.keys().find(|name| changes_state(name)) {
        return Err(format!(
            "{} may not change state: meta.{key} is refused",
            event.from
        ));
    }
    Ok(())
}

/// The one `answer` a bot-sourced event may be: the Speaker's record of a
/// solicited bot's reply, on behalf of that same bot, in a thread, with a
/// call id and no state key.
pub(crate) fn is_solicited_bot_answer_shape(event: &NewEvent) -> bool {
    let Some(source) = event.source.as_ref().filter(|s| s.sender_is_bot) else {
        return false;
    };
    event.kind == Kind::Answer
        && event.from == Address::Speaker
        && event.on_behalf_of.as_ref().is_some_and(|address| {
            address.as_guest().is_some_and(|guest| {
                guest.platform() == source.platform
                    && source.sender_bot_id.as_deref() == Some(guest.id())
            })
        })
        && event.thread.is_some()
        && event
            .meta
            .get(meta::BOT_CALL_ID)
            .and_then(|v| v.as_str())
            .is_some_and(|s| !s.trim().is_empty())
        && !event.meta.keys().any(|name| changes_state(name))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every constant of `meta.rs`.
    fn keys() -> impl Iterator<Item = &'static str> {
        let constants = include_str!("../messaging/event/meta.rs").split("\npub const ");
        constants
            .skip(1)
            .map(|constant| constant.split('"').nth(1).unwrap())
    }

    #[test]
    fn every_key_is_in_the_table() {
        for name in keys() {
            assert!(key(name).is_some(), "who may write meta.{name}?");
        }
    }

    /// A key that has no constant is not in the table either.
    #[test]
    fn no_key_is_used_without_its_constant() {
        let mut dirs = vec![std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src")];
        let mut read = 0;
        while let Some(dir) = dirs.pop() {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.file_stem().is_some_and(|stem| stem == "tests") {
                    continue;
                }
                if path.is_dir() {
                    dirs.push(path);
                    continue;
                }
                // Git may have checked it out with the line ends of Windows.
                let source = std::fs::read_to_string(&path).unwrap().replace('\r', "");
                let source = source.split("#[cfg(test)]\nmod tests {").next().unwrap();
                let code = source.lines().map(str::trim);
                let code: String = code.filter(|line| !line.starts_with("//")).collect();
                for used in ["get(", "get_mut(", "insert(", "remove(", "contains_key("]
                    .map(|call| format!("meta.{call}\""))
                    .into_iter()
                    .chain(["with_meta(\"".into(), "meta[\"".into()])
                {
                    assert!(!code.contains(&used), "{}: {used}", path.display());
                }
                read += 1;
            }
        }
        assert!(read > 100, "{read}");
    }

    fn bot_source(id: &str) -> crate::Source {
        crate::Source {
            platform: "feishu".into(),
            group_id: "g".into(),
            group_name: None,
            simulated: false,
            sender_is_bot: true,
            sender_bot_id: Some(id.into()),
            simulated_by: None,
        }
    }

    fn solicited() -> NewEvent {
        NewEvent::new(
            "design".parse().unwrap(),
            Kind::Answer,
            Address::Speaker,
            "好的",
        )
        .on_behalf_of("guest::feishu/ou_bot".parse().unwrap())
        .in_thread(crate::Seq(4))
        .with_source(bot_source("ou_bot"))
        .with_meta(meta::BOT_CALL_ID, serde_json::json!("bc0123456789ab"))
    }

    #[test]
    fn a_solicited_bot_answer_is_the_one_bot_answer_shape() {
        assert!(check_may_change_state(&solicited()).is_ok());
        assert!(is_solicited_bot_answer_shape(&solicited()));

        let refused = |event: NewEvent, why: &str| {
            assert!(check_may_change_state(&event).is_err(), "{why}");
        };
        let mut root = solicited();
        root.thread = None;
        refused(root, "a root");
        let mut no_call = solicited();
        no_call.meta.remove(meta::BOT_CALL_ID);
        refused(no_call, "no call id");
        refused(
            solicited().with_meta(meta::BOT_CALL_ID, serde_json::json!("  ")),
            "a blank call id",
        );
        for key in keys().filter(|name| changes_state(name)) {
            refused(
                solicited().with_meta(key, serde_json::json!({})),
                "a state key",
            );
        }
        let mut other_bot = solicited();
        other_bot.on_behalf_of = Some("guest::feishu/ou_other".parse().unwrap());
        refused(other_bot, "another bot");
        let mut nobody = solicited();
        nobody.on_behalf_of = None;
        refused(nobody, "no bot named");
        let mut as_bot = solicited();
        as_bot.from = "guest::feishu/ou_bot".parse().unwrap();
        refused(as_bot, "the bot itself");
        let mut as_committee = solicited();
        as_committee.from = Address::Committee;
        refused(as_committee, "not the Speaker");
        // The call id is no state key: a bot's question may carry none of
        // them, and the solicited answer carries it.
        assert!(!changes_state(meta::BOT_CALL_ID));
        assert!(changes_state(meta::EXTERNAL_BOT_SEAT));
        assert_eq!(keys().filter(|name| changes_state(name)).count(), 25);
    }
}
