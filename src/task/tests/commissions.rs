use super::*;

#[test]
fn a_grant_in_a_forwarded_roots_thread_authorizes_that_task() {
    let wendell = name("wendell");
    let mut board = TaskBoard::new(People::new([wendell.clone()]));
    let origin = crate::Origin {
        locator: "/senate::office::senator::secretary".parse().unwrap(),
        thread: Seq(228),
    };
    let root = NewEvent::new(c(), Kind::Request, Address::Speaker, "Fix logging")
        .to(addr("senator::codex"))
        .with_meta(meta::ORIGIN, origin.value())
        .into_event(Seq(1), Utc::now());
    board.observe(&root);
    assert!(board.get(Seq(1)).unwrap().execution_auth.is_none());
    assert!(!board.get(Seq(1)).unwrap().is_sponsored_by(&wendell));
    let auth = crate::ExecutionAuthPayload {
        authorized_by: wendell.clone(),
        mode: crate::ExecutionAuthMode::Direct,
        note: None,
        target_event_id: Some(root.id.clone()),
    };
    // Only the office's note carrying the target counts as a grant.
    let from_agent = NewEvent::new(c(), Kind::Note, addr("senator::codex"), "x")
        .in_thread(Seq(1))
        .with_meta(meta::EXECUTION_AUTH, auth.value())
        .into_event(Seq(2), Utc::now());
    assert!(crate::ExecutionAuthPayload::grant_of(&from_agent).is_none());
    board.observe(&from_agent);
    assert!(board.get(Seq(1)).unwrap().execution_auth.is_none());
    let grant = NewEvent::new(c(), Kind::Note, Address::Speaker, "authorized")
        .to(addr("senator::codex"))
        .in_thread(Seq(1))
        .with_id(crate::ExecutionAuthPayload::grant_id(&root))
        .with_meta(meta::EXECUTION_AUTH, auth.value())
        .into_event(Seq(3), Utc::now());
    assert_eq!(
        crate::ExecutionAuthPayload::grant_of(&grant),
        Some(auth.clone())
    );
    board.observe(&grant);
    let task = board.get(Seq(1)).unwrap();
    assert_eq!(task.execution_auth.as_ref(), Some(&auth));
    assert!(task.is_sponsored_by(&wendell));
    // One id per root: a retry finds the first.
    assert_eq!(
        crate::ExecutionAuthPayload::grant_id(&root),
        crate::ExecutionAuthPayload::grant_id(&root)
    );
    let other =
        NewEvent::new(c(), Kind::Request, Address::Speaker, "Other").into_event(Seq(4), Utc::now());
    assert_ne!(
        crate::ExecutionAuthPayload::grant_id(&root),
        crate::ExecutionAuthPayload::grant_id(&other)
    );
}

#[test]
fn sponsored_rules_signals_and_buckets_follow_w2_spec() {
    let wendell = name("wendell");
    let bob = name("bob");
    let mut board = TaskBoard::new(People::new([wendell.clone(), bob.clone()]));
    let origin = crate::Origin {
        locator: "/senate::office::senator::secretary".parse().unwrap(),
        thread: Seq(194),
    };

    // 1. Direct person root
    let direct_root = NewEvent::new(c(), Kind::Request, Address::senior(&wendell), "Do A")
        .to(addr("senator::claude"))
        .into_event(Seq(1), Utc::now());
    board.observe(&direct_root);
    assert!(board.get(Seq(1)).unwrap().is_sponsored_by(&wendell));
    assert!(!board.get(Seq(1)).unwrap().is_sponsored_by(&bob));

    // 2. DESK_PERSON root
    let desk_root = NewEvent::new(c(), Kind::Request, Address::Speaker, "Do B")
        .to(addr("senator::claude"))
        .with_meta(meta::ORIGIN, origin.value())
        .with_meta(meta::DESK_PERSON, serde_json::json!("wendell"))
        .into_event(Seq(2), Utc::now());
    board.observe(&desk_root);
    assert!(board.get(Seq(2)).unwrap().is_sponsored_by(&wendell));

    // 3. EXECUTION_AUTH authorized_by via SecretaryProxy
    let proxy_root = NewEvent::new(c(), Kind::Request, Address::Speaker, "Do C")
        .to(addr("senator::claude"))
        .with_meta(meta::ORIGIN, origin.value())
        .with_meta(
            meta::EXECUTION_AUTH,
            crate::ExecutionAuthPayload {
                authorized_by: wendell.clone(),
                mode: crate::ExecutionAuthMode::SecretaryProxy {
                    secretary: path("secretary"),
                },
                note: None,
                target_event_id: None,
            }
            .value(),
        )
        .into_event(Seq(3), Utc::now());
    board.observe(&proxy_root);
    assert!(board.get(Seq(3)).unwrap().is_sponsored_by(&wendell));
    assert!(!board.get(Seq(3)).unwrap().is_sponsored_by(&bob));

    // 4. Unrelated agent forward (neither from, desk_person, nor execution_auth)
    let unrelated_root = NewEvent::new(c(), Kind::Request, Address::Speaker, "Do D")
        .to(addr("senator::claude"))
        .with_meta(meta::ORIGIN, origin.value())
        .into_event(Seq(4), Utc::now());
    board.observe(&unrelated_root);
    assert!(!board.get(Seq(4)).unwrap().is_sponsored_by(&wendell));

    // Commission signals for proxy_root
    let croot = CommissionRoot::from_event(&proxy_root);
    let processing = NewEvent::new(c(), Kind::Status, addr("senator::claude"), "")
        .in_thread(Seq(3))
        .with_meta(
            meta::STATUS,
            StatusPayload::new(StatusState::Processing).value(),
        )
        .into_event(Seq(10), Utc::now());
    assert_eq!(
        commission_signal(&processing, &croot, &wendell, false),
        None
    );

    let mut sp = StatusPayload::new(StatusState::Suspended);
    sp.reason = Some("needs key".into());
    let blocked = NewEvent::new(c(), Kind::Status, addr("senator::claude"), "")
        .in_thread(Seq(3))
        .with_meta(meta::STATUS, sp.value())
        .into_event(Seq(11), Utc::now());
    let sig_block = commission_signal(&blocked, &croot, &wendell, false).unwrap();
    assert_eq!(sig_block.kind, CommissionSignalKind::Blocked);
    assert_eq!(sig_block.origin_committee.as_str(), "office");
    assert_eq!(sig_block.origin_root, Seq(194));
    // The chair decides, not the person who gave the task.
    sp.waiting_on = Some(Address::Chair);
    let asks_chair = NewEvent::new(c(), Kind::Status, addr("senator::claude"), "")
        .in_thread(Seq(3))
        .with_meta(meta::STATUS, sp.value())
        .into_event(Seq(11), Utc::now());
    let signal = commission_signal(&asks_chair, &croot, &wendell, false);
    assert_eq!(signal, None);

    let ans = NewEvent::new(c(), Kind::Answer, addr("senator::claude"), "Done!")
        .in_thread(Seq(3))
        .into_event(Seq(12), Utc::now());
    let sig_done = commission_signal(&ans, &croot, &wendell, false).unwrap();
    assert_eq!(sig_done.kind, CommissionSignalKind::Completed);
    assert_eq!(sig_done.discriminator, ans.id.to_string());
    // Already answered -> no second Completed signal
    assert_eq!(commission_signal(&ans, &croot, &wendell, true), None);

    // Relayed answer on origin matches canonical discriminator
    let origin_committee = CommitteeId::new("office").unwrap();
    let relayed = NewEvent::new(
        origin_committee.clone(),
        Kind::Answer,
        Address::Speaker,
        "Done!",
    )
    .in_thread(Seq(194))
    .with_meta(
        meta::ANSWERED_BY,
        serde_json::json!("refund-v2::senator::claude"),
    )
    .with_meta(
        meta::RELAYED_EVENT_ID,
        serde_json::json!(ans.id.to_string()),
    )
    .into_event(Seq(199), Utc::now());
    let origin_root_ev = NewEvent::new(
        origin_committee,
        Kind::Request,
        addr("senator::secretary"),
        "Do C",
    )
    .to(Address::Speaker)
    .into_event(Seq(194), Utc::now());
    let mut oroot = CommissionRoot::from_event(&origin_root_ev);
    oroot.desk_person = Some(wendell.clone());
    let sig_relay = commission_signal(&relayed, &oroot, &wendell, false).unwrap();
    assert_eq!(sig_relay.discriminator, sig_done.discriminator);
    assert_eq!(sig_relay.origin_committee, sig_done.origin_committee);
    assert_eq!(sig_relay.origin_root, sig_done.origin_root);

    // Buckets
    board.observe(&blocked);
    assert_eq!(
        board.get(Seq(3)).unwrap().commission_bucket(Seq(0)),
        CommissionBucket::Blocked
    );
    board.observe(&ans);
    assert_eq!(
        board.get(Seq(3)).unwrap().commission_bucket(Seq(11)),
        CommissionBucket::CompletedUnread
    );
    assert_eq!(
        board.get(Seq(3)).unwrap().commission_bucket(Seq(12)),
        CommissionBucket::CompletedRead
    );
    assert_eq!(
        board.get(Seq(1)).unwrap().commission_bucket(Seq(0)),
        CommissionBucket::InProgress
    );
}

#[test]
fn status_payload_bounds_and_pending_acceptance_lifecycle() {
    let mut s = StatusPayload::new(StatusState::Active);
    s.phase = Some("staging-verified".into());
    s.artifacts = vec![
        ArtifactRef {
            label: "commit".into(),
            value: "035b2c43".into(),
        },
        ArtifactRef {
            label: "tag".into(),
            value: "v0.4.2".into(),
        },
    ];
    s.next_owner = Some(addr("senator::alice"));
    s.awaiting_acceptance = true;
    assert!(s.check().is_ok());

    let mut bad_phase = s.clone();
    bad_phase.phase = Some("x".repeat(MAX_PHASE_CHARS + 1));
    assert!(bad_phase.check().is_err());

    let mut multiline_phase = s.clone();
    multiline_phase.phase = Some("line1\nline2".into());
    assert!(multiline_phase.check().is_err());

    let mut too_many = s.clone();
    too_many.artifacts = vec![
        ArtifactRef {
            label: "k".into(),
            value: "v".into()
        };
        MAX_ARTIFACTS + 1
    ];
    assert!(too_many.check().is_err());

    let mut bad_art = s.clone();
    bad_art.artifacts = vec![ArtifactRef {
        label: " ".into(),
        value: "v".into(),
    }];
    assert!(bad_art.check().is_err());

    // Pending acceptance keeps answered thread unsettled in PendingAcceptance until archived.
    let bob: Name = Name::new("bob").unwrap();
    let alice: Name = Name::new("alice").unwrap();
    let people = People::new([alice.clone(), bob]);
    let mut board = TaskBoard::new(people);
    let root = NewEvent::new(
        CommitteeId::new("refund-v2").unwrap(),
        Kind::Request,
        addr("senator::bob"),
        "Deploy release",
    )
    .to(addr("senator::claude"))
    .into_event(Seq(1), Utc::now());
    board.observe(&root);
    let ans = NewEvent::new(
        CommitteeId::new("refund-v2").unwrap(),
        Kind::Answer,
        addr("senator::claude"),
        "Deployed to staging",
    )
    .in_thread(Seq(1))
    .into_event(Seq(2), Utc::now());
    board.observe(&ans);
    assert!(board.get(Seq(1)).unwrap().is_settled());

    let st_ev = NewEvent::new(
        CommitteeId::new("refund-v2").unwrap(),
        Kind::Status,
        addr("senator::claude"),
        "",
    )
    .in_thread(Seq(1))
    .with_meta(meta::STATUS, s.value())
    .into_event(Seq(3), Utc::now());
    board.observe(&st_ev);

    let sum = board.get(Seq(1)).unwrap();
    assert!(!sum.is_settled());
    assert_eq!(
        sum.waits(),
        Some(WaitsOn::Acceptance {
            owner: addr("senator::alice")
        })
    );
    assert_eq!(
        sum.commission_bucket(Seq(3)),
        CommissionBucket::PendingAcceptance
    );
    let linked = LinkedTaskSummary::from_thread(CommitteeId::new("refund-v2").unwrap(), sum);
    assert!(linked.awaiting_acceptance);
    assert_eq!(linked.phase.as_deref(), Some("staging-verified"));
    assert_eq!(linked.artifacts.len(), 2);

    // Archiving clears awaiting_acceptance and settles/closes.
    let archived = NewEvent::new(
        CommitteeId::new("refund-v2").unwrap(),
        Kind::Status,
        addr("senator::alice"),
        "",
    )
    .in_thread(Seq(1))
    .with_meta(
        meta::STATUS,
        StatusPayload::new(StatusState::Archived).value(),
    )
    .into_event(Seq(4), Utc::now());
    board.observe(&archived);
    let sum = board.get(Seq(1)).unwrap();
    assert!(!sum.awaiting_acceptance);
    assert_eq!(sum.waits(), None);

    // Follow-up from the requester reopens the thread and clears
    // awaiting_acceptance so it returns to agents instead of staying stuck.
    let mut board2 = TaskBoard::default();
    board2.observe(&root);
    board2.observe(&ans);
    board2.observe(&st_ev);
    assert!(board2.get(Seq(1)).unwrap().awaiting_acceptance);
    let followup = NewEvent::new(
        CommitteeId::new("refund-v2").unwrap(),
        Kind::Note,
        addr("senator::alice"),
        "please also update the changelog",
    )
    .in_thread(Seq(1))
    .into_event(Seq(4), Utc::now());
    board2.observe(&followup);
    let reopened = board2.get(Seq(1)).unwrap();
    assert!(!reopened.awaiting_acceptance);
    assert!(reopened.reopened);
    assert_eq!(reopened.waits(), Some(WaitsOn::Agents));

    // Legacy StatusPayload without W3 fields still deserializes cleanly.
    let legacy: StatusPayload =
        serde_json::from_value(serde_json::json!({ "state": "active" })).unwrap();
    assert!(!legacy.awaiting_acceptance);
    assert!(legacy.artifacts.is_empty());
    assert_eq!(legacy.phase, None);
}
