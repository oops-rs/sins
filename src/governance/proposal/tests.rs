use super::*;
use crate::CommitteeId;
use crate::agenda::AgendaState;
use serde_json::json;

fn c() -> CommitteeId {
    CommitteeId::new("c").unwrap()
}

fn addr(s: &str) -> Address {
    s.parse().unwrap()
}

fn payload(title: &str) -> ProposalPayload {
    ProposalPayload {
        v: 1,
        title: title.into(),
        resolution: format!("Resolve: {title}"),
        effect: ProposalEffect::Decision,
        origin_order: None,
        origin_order_rev: None,
        matters: Vec::new(),
        supersedes: None,
    }
}

struct Log(Vec<Event>, ProposalFold);

impl Log {
    fn new() -> Self {
        Self(Vec::new(), ProposalFold::new())
    }
    fn push(&mut self, e: NewEvent) -> Event {
        let seq = Seq(self.0.len() as u64 + 1);
        let event = e.into_event(seq, Utc::now());
        self.1.observe(&event);
        self.0.push(event.clone());
        event
    }
}

fn open(log: &mut Log, p: &ProposalPayload) -> Event {
    log.push(
        NewEvent::new(
            c(),
            Kind::Note,
            addr("senator::claude"),
            "## Why\n\nlong form",
        )
        .with_meta(meta::PROPOSAL, p.value()),
    )
}

fn vote(root: Seq, v: ProposalVote) -> NewEvent {
    NewEvent::new(c(), Kind::Note, addr("senator::wendell"), "")
        .in_thread(root)
        .with_meta(meta::PROPOSAL_VOTE, v.value())
}

#[test]
fn an_object_payload_is_not_the_legacy_string() {
    let mut log = Log::new();
    let root = open(&mut log, &payload("Adopt X"));
    assert!(!is_legacy_proposal(&root));
    assert_ne!(
        root.meta.get(meta::PROPOSAL).and_then(Value::as_str),
        Some(crate::PROPOSAL_DECISION)
    );
    let p = log.1.get(root.seq).unwrap();
    assert_eq!(p.state, ProposalState::Open);
    assert_eq!(p.revision, root.id);
    assert_eq!(p.revision_count, 1);
    assert_eq!(p.body, "## Why\n\nlong form");
}

#[test]
fn legacy_proposals_fold_too() {
    let mut log = Log::new();
    let root = log.push(
        NewEvent::new(
            c(),
            Kind::Note,
            addr("senator::claude"),
            "Use Postgres\nbecause",
        )
        .with_meta(meta::PROPOSAL, json!(crate::PROPOSAL_DECISION)),
    );
    let p = log.1.get(root.seq).unwrap();
    assert!(p.legacy);
    assert_eq!(p.title, "Use Postgres");
    log.push(
        NewEvent::new(
            c(),
            Kind::Decision,
            addr("senator::wendell"),
            "Use Postgres",
        )
        .in_thread(root.seq),
    );
    assert_eq!(log.1.get(root.seq).unwrap().state, ProposalState::Approved);
}

#[test]
fn a_revision_replaces_the_snapshot_and_a_stale_vote_is_ignored() {
    let mut log = Log::new();
    let root = open(&mut log, &payload("Adopt X"));
    let rev = log.push(
        NewEvent::new(c(), Kind::Note, addr("senator::claude"), "v2 body")
            .in_thread(root.seq)
            .with_meta(meta::PROPOSAL, payload("Adopt Y").value()),
    );
    let p = log.1.get(root.seq).unwrap();
    assert_eq!((p.title.as_str(), p.revision_count), ("Adopt Y", 2));
    assert_eq!(p.revision, rev.id);
    // A vote for the first revision no longer counts.
    log.push(vote(
        root.seq,
        ProposalVote::Approved {
            by: Name::new("wendell").unwrap(),
            revision: root.id.clone(),
        },
    ));
    assert_eq!(log.1.get(root.seq).unwrap().state, ProposalState::Open);
    log.push(vote(
        root.seq,
        ProposalVote::Approved {
            by: Name::new("wendell").unwrap(),
            revision: rev.id.clone(),
        },
    ));
    assert_eq!(log.1.get(root.seq).unwrap().state, ProposalState::Approved);
    // Terminal: a later revision changes nothing.
    log.push(
        NewEvent::new(c(), Kind::Note, addr("senator::claude"), "v3")
            .in_thread(root.seq)
            .with_meta(meta::PROPOSAL, payload("Adopt Z").value()),
    );
    assert_eq!(log.1.get(root.seq).unwrap().title, "Adopt Y");
}

#[test]
fn rejections_feed_the_order_until_it_is_amended() {
    let mut log = Log::new();
    let order = Name::new("site-sync").unwrap();
    for (i, rev) in [(0, Some(1)), (1, Some(1)), (2, None), (3, Some(2))] {
        let mut p = payload(&format!("Fix {i}"));
        p.origin_order = Some(order.clone());
        p.origin_order_rev = rev;
        let root = open(&mut log, &p);
        log.push(vote(
            root.seq,
            ProposalVote::Rejected {
                by: Name::new("wendell").unwrap(),
                revision: root.id.clone(),
                reason: Some(format!("no {i}")),
            },
        ));
    }
    let at_1 = log.1.recent_rejections(&order, 1);
    assert_eq!(
        at_1.iter().map(|r| r.title.as_str()).collect::<Vec<_>>(),
        ["Fix 2", "Fix 1", "Fix 0"]
    );
    let at_2 = log.1.recent_rejections(&order, 2);
    assert_eq!(
        at_2.iter().map(|r| r.title.as_str()).collect::<Vec<_>>(),
        ["Fix 3", "Fix 2"]
    );
    assert!(
        log.1
            .recent_rejections(&Name::new("other").unwrap(), 1)
            .is_empty()
    );
}

#[test]
fn at_most_five_rejections_are_returned() {
    let mut log = Log::new();
    let order = Name::new("o").unwrap();
    for i in 0..7 {
        let mut p = payload(&format!("P{i}"));
        p.origin_order = Some(order.clone());
        let root = open(&mut log, &p);
        log.push(vote(
            root.seq,
            ProposalVote::Rejected {
                by: Name::new("wendell").unwrap(),
                revision: root.id.clone(),
                reason: None,
            },
        ));
    }
    let notes = log.1.recent_rejections(&order, 1);
    assert_eq!(notes.len(), MAX_ORDER_REJECTIONS);
    assert_eq!(notes[0].title, "P6");
}

#[test]
fn validation_bounds_every_field() {
    payload("ok").validate("body").unwrap();
    let mut p = payload("ok");
    p.v = 2;
    assert!(p.validate("").is_err());
    assert!(payload("two\nlines").validate("").is_err());
    assert!(payload(&"t".repeat(201)).validate("").is_err());
    let mut p = payload("ok");
    p.resolution = "r".repeat(1001);
    assert!(p.validate("").is_err());
    let mut p = payload("ok");
    p.origin_order_rev = Some(1);
    assert!(p.validate("").is_err());
    let mut p = payload("ok");
    p.matters = vec!["has space".into()];
    assert!(p.validate("").is_err());
    assert!(
        payload("ok")
            .validate(&"x".repeat(MAX_PROPOSAL_BODY_BYTES))
            .is_ok()
    );
    assert!(
        payload("ok")
            .validate(&"x".repeat(MAX_PROPOSAL_BODY_BYTES + 1))
            .is_err()
    );
    let mut p = payload("ok");
    p.effect = ProposalEffect::Agenda {
        spec: AgendaSpec {
            name: Name::new("a").unwrap(),
            title: String::new(),
            state: AgendaState::Active,
            body: String::new(),
        },
    };
    assert!(p.validate("").is_err());
}

#[test]
fn parse_meta_tells_absent_legacy_and_invalid_apart() {
    let mut m = serde_json::Map::new();
    assert!(ProposalPayload::parse_meta(&m, "").is_none());
    m.insert(meta::PROPOSAL.into(), json!("decision"));
    assert!(ProposalPayload::parse_meta(&m, "").is_none());
    m.insert(meta::PROPOSAL.into(), json!({"v": 1}));
    assert!(ProposalPayload::parse_meta(&m, "").unwrap().is_err());
    m.insert(meta::PROPOSAL.into(), payload("ok").value());
    assert!(ProposalPayload::parse_meta(&m, "").unwrap().is_ok());
}

#[test]
fn effects_round_trip_tagged_by_kind() {
    let value = json!({"kind": "decision"});
    assert_eq!(
        serde_json::from_value::<ProposalEffect>(value).unwrap(),
        ProposalEffect::Decision
    );
    let vote = ProposalVote::Rejected {
        by: Name::new("wendell").unwrap(),
        revision: EventId::new(),
        reason: None,
    };
    assert_eq!(vote.value()["vote"], "rejected");
}
