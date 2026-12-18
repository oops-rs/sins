use super::*;
use serde_json::json;

use chrono::Utc;

fn addr(s: &str) -> Address {
    s.parse().unwrap()
}

fn committee() -> CommitteeId {
    CommitteeId::new("refund-v2").unwrap()
}

#[test]
fn external_bot_source_preserves_the_legacy_wire_form() {
    let legacy = json!({"platform":"feishu","group_id":"g"});
    let mut source: Source = serde_json::from_value(legacy.clone()).unwrap();
    assert!(!source.sender_is_bot);
    assert_eq!(source.sender_bot_id, None);
    assert_eq!(serde_json::to_value(&source).unwrap(), legacy);
    source.sender_is_bot = true;
    source.sender_bot_id = Some("ou_bot".into());
    let wire = serde_json::to_value(&source).unwrap();
    assert_eq!(wire["sender_is_bot"], true);
    assert_eq!(wire["sender_bot_id"], "ou_bot");
    assert_eq!(serde_json::from_value::<Source>(wire).unwrap(), source);
}

#[test]
fn decodes_the_wire_form() {
    let event: Event = serde_json::from_value(json!({
        "seq": 118,
        "committee": "refund-v2",
        "id": "01JB0000000000000000000000",
        "ts": "2026-11-16T09:00:00Z",
        "kind": "question",
        "from": "senator::copilot",
        "to": ["senator::claude"],
        "body": "retry cap?"
    }))
    .unwrap();
    assert_eq!(event.seq, Seq(118));
    assert_eq!(event.committee, committee());
    assert_eq!(event.kind, Kind::Question);
    assert!(event.is_directed_to(&addr("senator::claude")));
    assert!(!event.is_directed_to(&addr("senator::wendell")));
    assert_eq!(event.thread, None);
    assert!(event.meta.is_empty());
}

#[test]
fn optional_fields_stay_off_the_wire() {
    let new = NewEvent::new(committee(), Kind::Note, addr("senator::wendell"), "hi");
    let value = serde_json::to_value(&new).unwrap();
    let keys: Vec<&str> = value
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(keys, ["body", "committee", "from", "id", "kind"]);
}

#[test]
fn unknown_kinds_and_addresses_round_trip() {
    let value = json!({
        "seq": 1,
        "committee": "refund-v2",
        "id": "01JB0000000000000000000000",
        "ts": "2026-11-16T09:00:00Z",
        "kind": "poll",
        "from": "guest:web/reviewer",
        "body": ""
    });
    let event: Event = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(event.kind, Kind::Other("poll".into()));
    assert_eq!(event.from, Address::Other("guest:web/reviewer".into()));
    assert_eq!(event.author(), None);
    assert_eq!(serde_json::to_value(&event).unwrap(), value);
}

#[test]
fn the_speaker_answering_for_a_senator_is_fields_not_text() {
    let ts = "2026-11-16T09:00:00Z".parse().unwrap();
    let answer = NewEvent::new(committee(), Kind::Answer, Address::Speaker, "cap is 3")
        .on_behalf_of(addr("senator::claude"))
        .to(addr("senator::copilot"))
        .in_thread(Seq(118))
        .into_event(Seq(119), ts);

    assert_eq!(answer.body, "cap is 3");
    assert_eq!(answer.author().unwrap().to_string(), "[speaker::claude]");
    assert_eq!(answer.thread, Some(Seq(118)));
}

#[test]
fn empty_refs_are_dropped() {
    let new =
        NewEvent::new(committee(), Kind::Note, Address::Speaker, "").with_refs(Refs::default());
    assert_eq!(new.refs, None);
}

#[test]
fn a_wire_event_with_every_optional_field_round_trips() {
    let json = json!({
        "seq": 118,
        "committee": "refund-v2",
        "id": "01JB0000000000000000000000",
        "ts": "2026-11-16T01:14:03Z",
        "kind": "question",
        "from": "senator::copilot",
        "to": ["senator::cursor", "guest::chat/u_8f3a"],
        "thread": 112,
        "source": { "platform": "chat", "group_id": "backend", "group_name": "退款 v2 · 后端群" },
        "body": "网关的幂等键用哪个 header？",
        "refs": { "commit": "a41f9c2", "path": "gateway/src/idem.rs" },
        "mirror": { "platform": "chat", "message_ref": "mref_1" }
    });
    let event: Event = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(event.kind, Kind::Question);
    assert!(event.is_directed_to(&addr("senator::cursor")));
    assert_eq!(serde_json::to_value(&event).unwrap(), json);
}

#[test]
fn a_new_event_with_a_wildcard_is_not_ready_to_store() {
    let new = NewEvent::new(committee(), Kind::Question, addr("senator::copilot"), "?");
    assert!(new.clone().to(addr("senator::cursor")).is_resolved());
    assert!(!new.clone().to(addr("senator::*")).is_resolved());
    assert!(!new.clone().on_behalf_of(addr("senator::*")).is_resolved());
    let mut from_wildcard = new;
    from_wildcard.from = addr("senator::*");
    assert!(!from_wildcard.is_resolved());
}

#[test]
fn thread_participants_are_the_senators_and_guests_in_it() {
    let root = NewEvent::new(committee(), Kind::Question, Address::Speaker, "q")
        .on_behalf_of(addr("senator::pm"))
        .to(addr("senator::copilot"))
        .into_event(Seq(5), Utc::now());
    let reply = |from: Address| {
        NewEvent::new(committee(), Kind::Answer, from, "a")
            .in_thread(Seq(5))
            .into_event(Seq(6), Utc::now())
    };
    let replies = [
        reply(addr("senator::copilot")),
        reply(Address::Speaker),
        reply(addr("senator::carol")),
        reply(addr("guest::chat/u_1")),
        reply(Address::Committee),
        reply(Address::Other("group:x".into())),
    ];
    assert_eq!(
        thread_participants(&root, &replies),
        vec![
            addr("senator::pm"),
            addr("senator::copilot"),
            addr("senator::carol"),
            addr("guest::chat/u_1"),
        ]
    );
}

#[test]
fn binding_payload_reads_back_and_a_people_group_is_the_default() {
    let b = BindingPayload {
        action: BindingAction::Bind,
        platform: "chat".into(),
        group_id: "backend".into(),
        group_name: None,
        role: GroupRole::People,
    };
    let e = NewEvent::new(committee(), Kind::Binding, Address::Speaker, "")
        .with_binding(&b)
        .into_event(Seq(1), Utc::now());
    assert_eq!(e.binding(), Some(b));
    assert_eq!(
        e.meta[meta::BINDING],
        json!({ "action": "bind", "platform": "chat", "group_id": "backend" })
    );
    let agents: BindingPayload = serde_json::from_value(json!({
        "action": "unbind", "platform": "chat", "group_id": "g", "role": "agents"
    }))
    .unwrap();
    assert_eq!(agents.role, GroupRole::Agents);
}

fn answer(from: Address) -> NewEvent {
    NewEvent::new(committee(), Kind::Answer, from, "cap is 3").in_thread(Seq(1))
}

#[test]
fn takeover_is_a_flag_shown_as_a_localized_word_after_the_same_label() {
    let covered = answer(Address::Speaker)
        .on_behalf_of(addr("senator::claude"))
        .with_meta(meta::TAKEOVER, json!(true))
        .into_event(Seq(2), Utc::now());
    assert!(is_takeover(&covered));
    // Nothing about it is written into the body.
    assert_eq!(covered.body, "cap is 3");
    assert_eq!(
        covered.byline(Locale::Zh).unwrap(),
        "[speaker::claude] 接管"
    );
    assert_eq!(
        covered.byline(Locale::En).unwrap(),
        "[speaker::claude] takeover"
    );
    // The label is the one a plain answer on behalf of the agent carries.
    let plain = answer(Address::Speaker)
        .on_behalf_of(addr("senator::claude"))
        .into_event(Seq(3), Utc::now());
    for locale in Locale::ALL {
        assert_eq!(plain.byline(locale).unwrap(), "[speaker::claude]");
        assert!(
            covered
                .byline(locale)
                .unwrap()
                .starts_with(&plain.author().unwrap().to_string())
        );
        crate::testing::assert_senate_vocabulary(&covered.byline(locale).unwrap());
    }
    // Only the Speaker's flag counts.
    let forged = answer(addr("senator::forger"))
        .with_meta(meta::TAKEOVER, json!(true))
        .into_event(Seq(4), Utc::now());
    assert!(!is_takeover(&forged));
    assert_eq!(forged.byline(Locale::En).unwrap(), "[senator::forger]");
}

#[test]
fn a_companion_answer_is_a_flag_shown_as_a_localized_word() {
    let companion = answer(addr("senator::cursor"))
        .with_meta(meta::COMPANION, json!(true))
        .into_event(Seq(2), Utc::now());
    assert!(is_companion(&companion));
    assert_eq!(
        companion.byline(Locale::Zh).unwrap(),
        "[senator::cursor] 伴随"
    );
    assert_eq!(
        companion.byline(Locale::En).unwrap(),
        "[senator::cursor] companion"
    );
    // Only a senator's answer is one: the Speaker has no companion
    // session (the server refuses the flag from a person).
    let speaker = answer(Address::Speaker)
        .with_meta(meta::COMPANION, json!(true))
        .into_event(Seq(3), Utc::now());
    assert!(!is_companion(&speaker));
    // An unknown author has no label, so no byline.
    let unknown = answer(Address::Other("x:y".into())).into_event(Seq(4), Utc::now());
    assert_eq!(unknown.byline(Locale::En), None);
}

#[test]
fn a_provisional_answer_is_an_answer_flagged_so() {
    let stands = answer(Address::Speaker)
        .with_meta(meta::PROVISIONAL, json!(true))
        .into_event(Seq(2), Utc::now());
    assert!(is_provisional(&stands));
    let note = NewEvent::new(committee(), Kind::Note, Address::Speaker, "")
        .with_meta(meta::PROVISIONAL, json!(true))
        .into_event(Seq(3), Utc::now());
    assert!(!is_provisional(&note));
    assert_eq!(StatusState::Suspended.to_string(), "suspended");
    assert_eq!(
        serde_json::to_value(StatusState::Processing).unwrap(),
        "processing"
    );
}
