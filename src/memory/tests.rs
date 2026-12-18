use chrono::TimeZone;

use super::*;
use crate::ids::{CommitteeId, EventId};

fn committee() -> CommitteeId {
    CommitteeId::new("orchard").unwrap()
}

fn note(seq: u64, from: Address, body: &str, key: &str, payload: Value) -> Event {
    let mut meta = serde_json::Map::new();
    meta.insert(key.to_string(), payload);
    Event {
        seq: Seq(seq),
        committee: committee(),
        id: EventId::new(),
        ts: Utc.timestamp_opt(1_700_000_000 + seq as i64, 0).unwrap(),
        kind: Kind::Note,
        from,
        to: Vec::new(),
        thread: None,
        on_behalf_of: None,
        source: None,
        body: body.to_string(),
        refs: None,
        mirror: None,
        meta,
    }
}

fn point(seq: u64, body: &str, refs: &[u64], supersedes: &[u64]) -> Event {
    let payload = MemoryPayload::Point {
        refs: refs.iter().copied().map(Seq).collect(),
        supersedes: supersedes.iter().copied().map(Seq).collect(),
        digest: None,
    };
    note(
        seq,
        Address::Speaker,
        body,
        meta::MEMORY,
        payload.to_value(),
    )
}

fn person() -> Address {
    "senator::ana".parse().unwrap()
}

fn fold(events: &[Event]) -> MemoryFold {
    let mut fold = MemoryFold::new();
    for e in events {
        fold.observe(e);
    }
    fold
}

fn texts(fold: &MemoryFold) -> Vec<String> {
    fold.in_force().map(|p| p.text.clone()).collect()
}

#[test]
fn a_newer_point_supersedes_an_older_one() {
    let fold = fold(&[
        point(10, "The release ships on Friday", &[3, 4], &[]),
        point(11, "Staging lives on the second cluster", &[5], &[]),
        point(20, "The release ships on Monday", &[15], &[10]),
    ]);
    assert_eq!(
        texts(&fold),
        [
            "Staging lives on the second cluster",
            "The release ships on Monday"
        ]
    );
    assert_eq!(
        fold.get(Seq(10)).unwrap().retired,
        Some(Retired::Superseded(Seq(20)))
    );
    assert_eq!(fold.history().count(), 3);
}

#[test]
fn a_person_corrects_and_deletes() {
    let correct = note(
        30,
        person(),
        "The release ships on Tuesday",
        meta::MEMORY,
        MemoryPayload::Correct {
            target: Seq(20),
            refs: vec![Seq(15), Seq(29)],
        }
        .to_value(),
    );
    let delete = note(
        31,
        person(),
        "",
        meta::MEMORY,
        MemoryPayload::Delete {
            targets: vec![Seq(11)],
        }
        .to_value(),
    );
    let fold = fold(&[
        point(11, "Staging lives on the second cluster", &[5], &[]),
        point(20, "The release ships on Monday", &[15], &[]),
        correct,
        delete,
    ]);
    let edits: Vec<_> = fold
        .human_edits()
        .into_iter()
        .map(|(seq, old, new)| (seq, old.seq, new.map(|p| p.seq)))
        .collect();
    assert_eq!(
        edits,
        [(Seq(30), Seq(20), Some(Seq(30))), (Seq(31), Seq(11), None)]
    );
    let in_force: Vec<_> = fold.in_force().collect();
    assert_eq!(in_force.len(), 1);
    assert_eq!(in_force[0].text, "The release ships on Tuesday");
    assert!(in_force[0].by_person());
    assert_eq!(
        fold.get(Seq(11)).unwrap().retired,
        Some(Retired::Deleted(Seq(31)))
    );
    assert!(fold.is_deleted_ref(Seq(5)));
    assert!(!fold.is_deleted_ref(Seq(15)));
}

#[test]
fn a_correction_typed_without_sources_keeps_its_targets() {
    let typed = note(
        12,
        person(),
        "Deploys happen at night",
        meta::MEMORY,
        MemoryPayload::Correct {
            target: Seq(10),
            refs: vec![],
        }
        .to_value(),
    );
    let fold = fold(&[point(10, "Deploys happen at noon", &[3, 4], &[]), typed]);
    let point = fold.get(Seq(12)).unwrap().point;
    assert_eq!(point.refs, [Seq(3), Seq(4)]);
    assert_eq!(point.supersedes, [Seq(10)]);
}

#[test]
fn only_the_speaker_writes_points_and_nobody_deletes_as_the_speaker() {
    let by_agent = note(
        5,
        "senator::bot".parse().unwrap(),
        "An agent's idea",
        meta::MEMORY,
        MemoryPayload::Point {
            refs: vec![],
            supersedes: vec![],
            digest: None,
        }
        .to_value(),
    );
    let speaker_delete = note(
        6,
        Address::Speaker,
        "",
        meta::MEMORY,
        MemoryPayload::Delete {
            targets: vec![Seq(4)],
        }
        .to_value(),
    );
    let fold = fold(&[point(4, "Kept", &[1], &[]), by_agent, speaker_delete]);
    assert_eq!(texts(&fold), ["Kept"]);
}

#[test]
fn digests_are_tracked_by_their_window() {
    let digest = DigestPayload {
        trigger: DigestTrigger::Quiet,
        from: Seq(3),
        through: Seq(40),
        points: vec![DigestPoint {
            text: "Agreed on the schema".into(),
            refs: vec![Seq(7)],
        }],
    };
    let fold = fold(&[note(
        41,
        Address::Speaker,
        "- Agreed on the schema",
        meta::DIGEST,
        digest.to_value(),
    )]);
    assert_eq!(fold.digested_through(), Seq(40));
    assert_eq!(fold.latest_digest().unwrap().payload, digest);
    let mut fold = fold;
    let empty = DigestPayload {
        trigger: DigestTrigger::Daily,
        from: Seq(42),
        through: Seq(43),
        points: Vec::new(),
    };
    fold.observe(&note(
        45,
        Address::Speaker,
        "",
        meta::DIGEST,
        empty.to_value(),
    ));
    assert_eq!(fold.digested_through(), Seq(43));
    assert_eq!(
        fold.digest_checkpoint(),
        Some((Seq(45), DigestTrigger::Daily))
    );
    assert_eq!(fold.latest_digest().unwrap().payload, digest);
}

#[test]
fn search_ranks_by_matched_terms_and_handles_cjk() {
    let fold = fold(&[
        point(1, "发布日期定在周五", &[1], &[]),
        point(2, "Staging cluster is shared", &[1], &[]),
        point(3, "The staging release cluster moved", &[1], &[]),
    ]);
    let hits = fold.search("发布", 5, false);
    assert_eq!(hits[0].point.seq, Seq(1));
    let hits = fold.search("staging cluster release", 5, false);
    assert_eq!(
        hits.iter().map(|h| h.point.seq).collect::<Vec<_>>(),
        [Seq(3), Seq(2)]
    );
    assert_eq!(fold.search("", 1, false)[0].point.seq, Seq(3));
    assert!(fold.search("nothing-like-it", 5, false).is_empty());
}

#[test]
fn federation_ranking_takes_the_limit_after_comparing_wall_time() {
    let mut older_seq = point(1, "storage", &[1], &[]);
    let newer_seq = point(2, "storage", &[2], &[]);
    older_seq.ts = newer_seq.ts + chrono::Duration::minutes(1);
    let fold = fold(&[older_seq, newer_seq]);
    assert_eq!(fold.search("storage", 1, false)[0].point.seq, Seq(2));
    for query in ["storage", ""] {
        let terms = terms(query).into_iter().collect();
        assert_eq!(
            fold.ranked(&terms, 1, false, |p| p.ts)[0].1.point.seq,
            Seq(1)
        );
    }
}

#[test]
fn search_leaves_retired_points_out_unless_asked() {
    let fold = fold(&[
        point(1, "Deploys happen at noon", &[1], &[]),
        point(2, "Deploys happen at night", &[2], &[1]),
    ]);
    assert_eq!(fold.search("deploys", 5, false).len(), 1);
    assert_eq!(fold.search("deploys", 5, true).len(), 2);
}

#[test]
fn refolding_from_the_log_gives_the_same_memory() {
    let events = [
        point(1, "Deploys happen at noon", &[1], &[]),
        point(2, "Deploys happen at night", &[2], &[1]),
        point(3, "发布日期定在周五", &[1], &[]),
    ];
    let whole = fold(&events);
    let mut incremental = fold(&events[..1]);
    for e in &events {
        incremental.observe(e); // overlapping pages are ignored
    }
    assert_eq!(
        whole.search("deploys 发布", 10, true),
        incremental.search("deploys 发布", 10, true)
    );
    assert_eq!(whole.head(), incremental.head());
}

#[test]
fn terms_split_words_and_cjk_bigrams() {
    assert_eq!(terms("Ship v2 发布日"), ["ship", "v2", "发布", "布日"]);
    assert_eq!(terms("单"), ["单"]);
}

#[test]
fn fold_blocks_resurrected_deletions_human_correction_overrides_and_stale_focus() {
    let initial_focus = note(
        5,
        Address::Speaker,
        "1. Use flash tier",
        meta::BRIEF_TOP,
        serde_json::json!(true),
    );
    let p_deleted = point(10, "Cache is shared globally", &[2], &[]);
    let p_corrected = point(11, "Deploys run at noon", &[3], &[]);
    let human_correct_fact = note(
        20,
        person(),
        "Deploys run at midnight",
        meta::MEMORY,
        MemoryPayload::Correct {
            target: Seq(11),
            refs: vec![Seq(3)],
        }
        .to_value(),
    );
    let human_correct_focus = note(
        21,
        person(),
        "1. Use pro tier",
        meta::MEMORY,
        MemoryPayload::Correct {
            target: Seq(5),
            refs: vec![],
        }
        .to_value(),
    );
    let human_delete = note(
        22,
        person(),
        "",
        meta::MEMORY,
        MemoryPayload::Delete {
            targets: vec![Seq(10)],
        }
        .to_value(),
    );
    // Speaker attempts that violate human authority:
    let resurrect_deleted_ref = point(30, "Global cache enabled", &[2], &[]);
    let override_human_fact = point(31, "Deploys back to morning", &[9], &[20]);
    let repeat_retired_wording = point(32, "Deploys run at noon", &[9], &[]);
    let mut stale_focus = note(
        33,
        Address::Speaker,
        "1. Stale focus from old snapshot",
        meta::BRIEF_TOP,
        serde_json::json!(true),
    );
    stale_focus
        .meta
        .insert("brief_top_revision".into(), serde_json::json!(0));
    let retired_line_focus = note(
        34,
        Address::Speaker,
        "1. Use flash tier",
        meta::BRIEF_TOP,
        serde_json::json!(true),
    );
    let mut valid_fresh_focus = note(
        35,
        Address::Speaker,
        "1. Use pro tier\n2. Ship decoupled memory",
        meta::BRIEF_TOP,
        serde_json::json!(true),
    );
    valid_fresh_focus
        .meta
        .insert("brief_top_revision".into(), serde_json::json!(22));
    valid_fresh_focus
        .meta
        .insert("brief_top_through".into(), serde_json::json!(34));

    let folded = fold(&[
        initial_focus,
        p_deleted,
        p_corrected,
        human_correct_fact,
        human_correct_focus,
        human_delete,
        resurrect_deleted_ref,
        override_human_fact,
        repeat_retired_wording,
        stale_focus,
        retired_line_focus,
        valid_fresh_focus,
    ]);

    let facts: Vec<_> = folded.facts().map(|p| p.text.as_str()).collect();
    assert_eq!(facts, ["Deploys run at midnight"]);
    let focus = folded.focus().expect("valid fresh focus");
    assert_eq!(focus.seq, Seq(35));
    assert_eq!(focus.through, Some(Seq(34)));
}
