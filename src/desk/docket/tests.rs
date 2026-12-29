use super::*;
use crate::event::NewEvent;
use crate::ids::CommitteeId;

fn c() -> CommitteeId {
    CommitteeId::new("refund-v2").unwrap()
}

fn at(seq: u64, event: NewEvent) -> Event {
    event.into_event(Seq(seq), Utc::now())
}

fn addr(s: &str) -> Address {
    s.parse().unwrap()
}

fn pick(seq: u64) -> Event {
    let payload = PickPayload {
        owner: Some(Name::new("alice").unwrap()),
        candidates: vec!["claude".parse().unwrap(), "codex".parse().unwrap()],
    };
    at(
        seq,
        NewEvent::new(
            c(),
            Kind::Question,
            addr("senator::alice"),
            "who looks at refunds?",
        )
        .to(Address::Speaker)
        .with_meta(meta::PICK, payload.value()),
    )
}

/// A root question put to a child Senate is the office's to settle
/// while the child is offline, until a line says so, the child
/// replies, or the thread is archived.
#[test]
fn a_question_for_a_child_senate_is_tracked_until_something_settles_it() {
    let child = Name::new("north-desk").unwrap();
    let desk = Address::child(child.clone(), c());
    let asked = |seq: u64| {
        at(
            seq,
            NewEvent::new(c(), Kind::Question, Address::Speaker, "is the cap 3?")
                .to(desk.clone())
                .on_behalf_of(addr("senator::alice")),
        )
    };
    let mut docket = SpeakerDocket::new();
    docket.observe(&asked(1));
    docket.observe(&asked(2));
    docket.observe(&asked(3));
    docket.observe(&asked(4));
    // A note or a request is not answered for anyone: never tracked.
    docket.observe(&at(
        5,
        NewEvent::new(c(), Kind::Note, addr("senator::alice"), "fyi").to(desk.clone()),
    ));
    let open = |docket: &SpeakerDocket| -> Vec<u64> {
        docket.of_children().map(|(event, _)| event.seq.0).collect()
    };
    assert_eq!(open(&docket), [1, 2, 3, 4]);
    assert!(docket.items().is_empty(), "not addressed to the Speaker");
    assert_eq!(docket.of_children().next().unwrap().1, &child);

    // The office's line, held or answered.
    docket.observe(&at(
        6,
        NewEvent::new(c(), Kind::Note, Address::Speaker, "held")
            .in_thread(Seq(1))
            .with_meta(meta::CHILD_OFFLINE, serde_json::json!("north-desk")),
    ));
    // The child's own reply.
    docket.observe(&at(
        7,
        NewEvent::new(c(), Kind::Answer, desk.clone(), "yes").in_thread(Seq(2)),
    ));
    // Anything else in the thread settles nothing.
    docket.observe(&at(
        8,
        NewEvent::new(c(), Kind::Note, addr("senator::alice"), "ping").in_thread(Seq(3)),
    ));
    assert_eq!(open(&docket), [3, 4]);
    let archived = StatusPayload::new(StatusState::Archived);
    docket.observe(&at(
        9,
        NewEvent::new(c(), Kind::Status, Address::Speaker, "")
            .in_thread(Seq(4))
            .with_meta(meta::STATUS, archived.value()),
    ));
    assert_eq!(open(&docket), [3]);
}

#[test]
fn the_lines_for_an_offline_child_senate_read_in_both_languages() {
    let child = Name::new("north-desk").unwrap();
    assert_eq!(
        child_offline_held(Locale::Zh, &child, chrono::Duration::minutes(5)),
        "[north-desk] 目前离线（最后一次连接在 5 分钟前）。这条消息已保留，它重新连接后会收到。"
    );
    assert_eq!(
        child_offline_held(Locale::En, &child, chrono::Duration::minutes(90)),
        "[north-desk] is offline (last seen 1 hour ago). This is held for it and reaches \
         it when it reconnects."
    );
    assert_eq!(
        child_offline_answer(Locale::En, &child, " 30 days. "),
        "[north-desk] is offline; the Speaker's office answers for it below. It still gets \
         the question when it reconnects.\n30 days."
    );
}

/// A desk item brought down from the Senate above leaves the docket
/// when an answer from the same thread above lands under it; an answer
/// from another thread, or a note, leaves it.
#[test]
fn an_item_from_above_leaves_when_it_was_answered_there() {
    let origin = |thread: u64| {
        crate::locator::Origin {
            locator: "/acme::refund-v2::senator::carol".parse().unwrap(),
            thread: Seq(thread),
        }
        .value()
    };
    let item = |seq: u64, thread: u64| {
        at(
            seq,
            NewEvent::new(c(), Kind::Question, Address::Committee, "is the cap 3?")
                .to(Address::Speaker)
                .with_meta(meta::ORIGIN, origin(thread)),
        )
    };
    let reply = |seq: u64, kind: Kind, root: u64, thread: u64| {
        at(
            seq,
            NewEvent::new(c(), kind, Address::Committee, "3, per the brief")
                .to(Address::Speaker)
                .in_thread(Seq(root))
                .with_meta(meta::ORIGIN, origin(thread)),
        )
    };
    let mut docket = SpeakerDocket::new();
    docket.observe(&item(1, 7));
    docket.observe(&item(2, 9));
    docket.observe(&item(3, 11));
    // Answered above, in the thread the item came from.
    docket.observe(&reply(4, Kind::Answer, 1, 7));
    // A later note from above on the same thread is not an answer.
    docket.observe(&reply(5, Kind::Note, 2, 9));
    // An answer that names another thread above is not this item's.
    docket.observe(&reply(6, Kind::Answer, 3, 12));
    let open: Vec<u64> = docket.items().iter().map(|i| i.event.seq.0).collect();
    assert_eq!(open, [2, 3]);
}

#[test]
fn a_pick_waits_until_the_speaker_relays_it() {
    let mut docket = SpeakerDocket::new();
    docket.observe(&pick(1));
    let items = docket.items();
    assert_eq!(items.len(), 1);
    assert!(matches!(
        &items[0].awaiting,
        Awaiting::Pick { candidates, .. } if candidates.len() == 2
    ));
    // Someone else talking about it does not deal with it.
    docket.observe(&at(
        2,
        NewEvent::new(c(), Kind::Note, addr("senator::codex"), "hm").in_thread(Seq(1)),
    ));
    assert_eq!(docket.items().len(), 1);
    docket.observe(&at(
        3,
        NewEvent::new(
            c(),
            Kind::Question,
            Address::Speaker,
            "who looks at refunds?",
        )
        .to(addr("senator::codex"))
        .on_behalf_of(addr("senator::alice"))
        .with_meta(meta::RELAYED_FROM, serde_json::json!(1)),
    ));
    assert!(docket.items().is_empty());
    // Seen once only.
    docket.observe(&pick(1));
    assert!(docket.items().is_empty());
}

#[test]
fn what_is_addressed_to_the_speaker_waits_for_its_reply_or_archive() {
    let mut docket = SpeakerDocket::new();
    let ask = |seq| {
        at(
            seq,
            NewEvent::new(c(), Kind::Question, addr("senator::codex"), "status?")
                .to(Address::Speaker),
        )
    };
    docket.observe(&ask(1));
    docket.observe(&ask(2));
    // The Speaker's own messages never wait on it.
    docket.observe(&at(
        3,
        NewEvent::new(c(), Kind::Note, Address::Speaker, "x").to(Address::Speaker),
    ));
    assert_eq!(docket.items().len(), 2);
    assert_eq!(docket.items()[0].awaiting, Awaiting::Addressed);
    docket.observe(&at(
        4,
        NewEvent::new(c(), Kind::Answer, Address::Speaker, "fine")
            .to(addr("senator::codex"))
            .in_thread(Seq(1)),
    ));
    let mut archive = StatusPayload::new(StatusState::Archived);
    archive.reason = Some("done".into());
    docket.observe(&at(
        5,
        NewEvent::new(c(), Kind::Status, addr("senator::alice"), "closed")
            .in_thread(Seq(2))
            .with_meta(meta::STATUS, archive.value()),
    ));
    assert!(docket.items().is_empty());
}

#[test]
fn a_docket_page_reads_back() {
    let page = DocketPage {
        committee: c(),
        speaker: Some(SpeakerSeat::Senator("claude".parse().unwrap())),
        office: None,
        items: vec![DocketItem {
            waiting: None,
            event: pick(1),
            awaiting: Awaiting::Away {
                agents: vec!["codex".parse().unwrap()],
            },
            intended: Some("ledger::senator::codex".parse().unwrap()),
        }],
        covered: [(Seq(7), "claude".parse().unwrap())].into_iter().collect(),
        seats: vec![SeatFacts {
            hosted: None,
            paused: false,
            agent: "codex".parse().unwrap(),
            connected: false,
            presence: Some(PresenceState::Absent),
            last_seen: None,
            checkpoint: None,
            open_threads: 1,
            duty: Some("reviews".into()),
        }],
        head: Seq(1),
    };
    let value = serde_json::to_value(&page).unwrap();
    assert_eq!(value["items"][0]["why"], "away");
    assert_eq!(value["covered"]["7"], "claude");
    assert_eq!(serde_json::from_value::<DocketPage>(value).unwrap(), page);
}
