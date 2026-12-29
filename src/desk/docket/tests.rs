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
