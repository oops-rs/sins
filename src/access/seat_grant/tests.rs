use super::*;
use crate::roster::{Principal, PrincipalKind, SeatedAgent};
use serde_json::json;

fn name(s: &str) -> Name {
    Name::new(s).unwrap()
}

fn seat(s: &str) -> SenatorName {
    s.parse().unwrap()
}

fn committee(s: &str) -> CommitteeId {
    CommitteeId::new(s).unwrap()
}

fn addr(s: &str) -> Address {
    s.parse().unwrap()
}

fn base_roster() -> Roster {
    Roster::new(
        vec![
            Principal::new(name("alice")),
            Principal::new(name("bob")),
            Principal::new(name("carol")),
            Principal::of_kind(name("ci-bot"), PrincipalKind::Service),
        ],
        vec![
            SeatedAgent::new(seat("claude"), name("alice")),
            SeatedAgent::new(seat("codex"), name("alice")),
            SeatedAgent::new(seat("copilot"), name("bob")),
            SeatedAgent::new(seat("bob-2"), name("bob")),
            SeatedAgent::new(seat("gemini"), name("carol")),
        ],
    )
    .unwrap()
}

fn make_grant(
    target: &str,
    granted_by: &str,
    grantee: &str,
    include_their_agents: bool,
    expires_at: DateTime<Utc>,
) -> SeatGrant {
    SeatGrant {
        committee: committee("senate"),
        target_seat: seat(target),
        granted_by: name(granted_by),
        grantee: name(grantee),
        include_their_agents,
        expires_at: Some(expires_at),
        note: Some("pair debugging".into()),
    }
}

fn grant_event(seq: u64, from: &str, grant: &SeatGrant, ts: DateTime<Utc>) -> Event {
    NewEvent::new(
        grant.committee.clone(),
        Kind::Note,
        addr(from),
        "seat grant",
    )
    .with_meta(meta::SEAT_GRANT, grant.value())
    .into_event(Seq(seq), ts)
}

fn revoke_event(
    seq: u64,
    comm: &str,
    from: &str,
    grant_id: EventId,
    reason: Option<&str>,
    ts: DateTime<Utc>,
) -> Event {
    let rev = SeatGrantRevocation {
        grant_id,
        reason: reason.map(str::to_owned),
    };
    NewEvent::new(committee(comm), Kind::Note, addr(from), "revoke")
        .with_meta(meta::SEAT_GRANT_REVOKE, rev.value())
        .into_event(Seq(seq), ts)
}

fn real_source() -> Source {
    Source {
        platform: "lark".into(),
        group_id: "oc_123".into(),
        group_name: Some("dev".into()),
        simulated: false,
        sender_is_bot: false,
        sender_bot_id: None,
        simulated_by: None,
    }
}

fn simulated_source() -> Source {
    Source {
        simulated: true,
        simulated_by: Some(name("alice")),
        ..real_source()
    }
}

#[test]
fn serde_defaults_skip_none_and_deny_unknown_fields() {
    let now = Utc::now();
    let raw = json!({
        "committee": "senate",
        "target_seat": "claude",
        "granted_by": "alice",
        "grantee": "bob",
        "expires_at": (now + Duration::days(30)).to_rfc3339(),
    });
    let parsed: SeatGrant = serde_json::from_value(raw).unwrap();
    assert!(!parsed.include_their_agents);
    assert_eq!(parsed.note, None);
    let serialized = serde_json::to_value(&parsed).unwrap();
    assert!(serialized.get("note").is_none());

    let mut bad = serialized.clone();
    bad["extra"] = json!("nope");
    assert!(serde_json::from_value::<SeatGrant>(bad).is_err());

    let rev = SeatGrantRevocation {
        grant_id: EventId::new(),
        reason: None,
    };
    let rev_val = serde_json::to_value(&rev).unwrap();
    assert!(rev_val.get("reason").is_none());
    let mut bad_rev = rev_val;
    bad_rev["extra"] = json!(true);
    assert!(serde_json::from_value::<SeatGrantRevocation>(bad_rev).is_err());
}

#[test]
fn grant_of_enforces_envelope_bounds_and_principals() {
    let roster = base_roster();
    let people = roster.people();
    let t0 = Utc::now();

    let ok_grant = make_grant("claude", "alice", "bob", false, t0 + Duration::days(90));
    let ok_ev = grant_event(1, "senator::alice", &ok_grant, t0);
    assert_eq!(SeatGrant::grant_of(&ok_ev, &people), Some(ok_grant.clone()));

    // > 90 days rejected
    let too_long = make_grant(
        "claude",
        "alice",
        "bob",
        false,
        t0 + Duration::days(90) + Duration::seconds(1),
    );
    assert!(
        SeatGrant::grant_of(&grant_event(2, "senator::alice", &too_long, t0), &people).is_none()
    );

    // Past or equal expiry rejected
    let past = make_grant("claude", "alice", "bob", false, t0);
    assert!(SeatGrant::grant_of(&grant_event(3, "senator::alice", &past, t0), &people).is_none());

    // Thread reply, on_behalf_of, source, wrong kind, agent author, person target all rejected
    let mut in_thread = ok_ev.clone();
    in_thread.thread = Some(Seq(1));
    assert!(SeatGrant::grant_of(&in_thread, &people).is_none());

    let mut proxied = ok_ev.clone();
    proxied.on_behalf_of = Some(addr("senator::alice"));
    assert!(SeatGrant::grant_of(&proxied, &people).is_none());

    let mut with_source = ok_ev.clone();
    with_source.source = Some(real_source());
    assert!(SeatGrant::grant_of(&with_source, &people).is_none());

    let mut wrong_kind = ok_ev.clone();
    wrong_kind.kind = Kind::Request;
    assert!(SeatGrant::grant_of(&wrong_kind, &people).is_none());

    let agent_ev = grant_event(4, "senator::claude", &ok_grant, t0);
    assert!(SeatGrant::grant_of(&agent_ev, &people).is_none());

    let wrong_author = grant_event(5, "senator::bob", &ok_grant, t0);
    assert!(SeatGrant::grant_of(&wrong_author, &people).is_none());

    let person_target = make_grant("bob", "alice", "carol", false, t0 + Duration::days(10));
    assert!(
        SeatGrant::grant_of(
            &grant_event(6, "senator::alice", &person_target, t0),
            &people
        )
        .is_none()
    );

    let unknown_grantee = make_grant("claude", "alice", "mallory", false, t0 + Duration::days(10));
    assert!(
        SeatGrant::grant_of(
            &grant_event(7, "senator::alice", &unknown_grantee, t0),
            &people
        )
        .is_none()
    );
}

#[test]
fn fold_takes_every_revocation_the_server_stored_after_its_grant() {
    let roster = base_roster();
    let people = roster.people();
    let t0 = Utc::now();
    let g1 = make_grant("claude", "alice", "bob", false, t0 + Duration::days(30));
    let e1 = grant_event(2, "senator::alice", &g1, t0);
    let g2 = make_grant("codex", "alice", "bob", false, t0 + Duration::days(30));
    let e2 = grant_event(3, "senator::alice", &g2, t0);
    let e3 = grant_event(7, "senator::alice", &g2, t0);

    // Carol names e1 before it exists. That was no revocation of hers to make.
    let r_early = revoke_event(
        1,
        "senate",
        "senator::carol",
        e1.id.clone(),
        Some("nope"),
        t0 + Duration::seconds(1),
    );
    // Wrong committee revocation cannot revoke e1.
    let r_wrong_comm = revoke_event(
        4,
        "other",
        "senator::alice",
        e1.id.clone(),
        None,
        t0 + Duration::seconds(2),
    );
    // Owner alice revokes e1.
    let r_owner = revoke_event(
        5,
        "senate",
        "senator::alice",
        e1.id.clone(),
        Some("done"),
        t0 + Duration::seconds(3),
    );
    // Grantee bob self-renounces e2.
    let r_grantee = revoke_event(
        6,
        "senate",
        "senator::bob",
        e2.id.clone(),
        Some("leaving"),
        t0 + Duration::seconds(4),
    );
    // Carol owned the seat when the server took this one. She no longer does.
    let r_later_owner = revoke_event(
        8,
        "senate",
        "senator::carol",
        e3.id.clone(),
        None,
        t0 + Duration::seconds(4),
    );

    let fold = SeatGrantFold::fold(
        [
            &r_early,
            &e1,
            &e2,
            &r_wrong_comm,
            &r_owner,
            &r_grantee,
            &e3,
            &r_later_owner,
        ],
        people,
    );
    let rec1 = fold.get(&e1.id).unwrap();
    assert_eq!(
        rec1.status(t0 + Duration::seconds(5)),
        SeatGrantStatus::Revoked
    );
    assert_eq!(rec1.revoked.as_ref().unwrap().by, name("alice"));
    assert_eq!(
        rec1.revoked.as_ref().unwrap().reason.as_deref(),
        Some("done")
    );

    let rec2 = fold.get(&e2.id).unwrap();
    assert_eq!(
        rec2.status(t0 + Duration::seconds(5)),
        SeatGrantStatus::Revoked
    );
    assert_eq!(rec2.revoked.as_ref().unwrap().by, name("bob"));

    let rec3 = fold.get(&e3.id).unwrap();
    assert_eq!(rec3.revoked.as_ref().unwrap().by, name("carol"));
    assert_eq!(roster.owner_of(&seat("codex")), Some(&name("alice")));
}

#[test]
fn trigger_sender_is_never_an_authorizing_caller() {
    // A scheduled/webhook trigger writes as `trigger::<name>`: never a
    // person, never an agent of one. No grant, however broad, releases
    // its request; nor does naming a person `on_behalf_of` or a real
    // chat source.
    let roster = base_roster();
    let people = roster.people();
    let t0 = Utc::now();
    let seated = vec![seat("claude"), seat("copilot")];
    let grant = make_grant("claude", "alice", "bob", true, t0 + Duration::hours(1));
    let fold = SeatGrantFold::fold([&grant_event(1, "senator::alice", &grant, t0)], people);
    let now = t0 + Duration::minutes(1);
    let trigger = Address::Other("trigger::nightly".into());
    assert!(crate::task::is_trigger_address(&trigger));
    let plain = NewEvent::new(committee("senate"), Kind::Request, trigger.clone(), "run")
        .to(addr("senator::claude"))
        .into_event(Seq(2), now);
    assert!(authorize_event(&plain, &fold, &roster, &seated, now).is_none());
    let proxied = NewEvent::new(committee("senate"), Kind::Request, trigger.clone(), "run")
        .on_behalf_of(addr("senator::bob"))
        .with_source(real_source())
        .to(addr("senator::claude"))
        .into_event(Seq(3), now);
    assert!(authorize_event(&proxied, &fold, &roster, &seated, now).is_none());
    assert!(classify_caller(&trigger, None, None, &roster).is_none());
    assert!(
        classify_caller(
            &trigger,
            proxied.on_behalf_of.as_ref(),
            proxied.source.as_ref(),
            &roster
        )
        .is_none()
    );
    // Still held for a verdict, so it parks rather than runs.
    assert!(crate::needs_triage(&plain, &roster.people()));
}

#[test]
fn authorize_covers_person_chat_relay_agents_multi_recipient_and_fail_closed_cases() {
    let roster = base_roster();
    let people = roster.people();
    let t0 = Utc::now();
    let seated = vec![
        seat("claude"),
        seat("codex"),
        seat("copilot"),
        seat("bob-2"),
        seat("gemini"),
    ];

    let g_person_only = make_grant("claude", "alice", "bob", false, t0 + Duration::hours(1));
    let e_grant = grant_event(1, "senator::alice", &g_person_only, t0);
    let fold = SeatGrantFold::fold([&e_grant], people.clone());
    let now = t0 + Duration::minutes(5);

    // 1. Direct person bob -> claude: authorized!
    let direct = NewEvent::new(
        committee("senate"),
        Kind::Request,
        addr("senator::bob"),
        "fix",
    )
    .to(addr("senator::claude"))
    .into_event(Seq(2), now);
    let matched = authorize_event(&direct, &fold, &roster, &seated, now).unwrap();
    assert_eq!(matched.len(), 1);
    assert_eq!(matched[0].grant_id, e_grant.id);
    let triage = seat_grant_triage(&matched, Locale::En);
    assert_eq!(triage.verdict, TriageVerdict::Agent);
    assert_eq!(triage.rule.as_deref(), Some(RULE_SEAT_GRANT));
    for l in Locale::ALL {
        let reason = seat_grant_reason(&matched, l);
        assert!(reason.contains(&e_grant.id.to_string()), "{reason}");
        assert!(
            reason.contains("alice") && reason.contains("bob"),
            "{reason}"
        );
        crate::testing::assert_senate_vocabulary(&reason);
    }

    // 2. Real Speaker chat relay on behalf of bob -> claude: authorized!
    let chat_relay = NewEvent::new(committee("senate"), Kind::Request, Address::Speaker, "fix")
        .on_behalf_of(addr("senator::bob"))
        .with_source(real_source())
        .to(addr("senator::claude"))
        .into_event(Seq(3), now);
    assert!(authorize_event(&chat_relay, &fold, &roster, &seated, now).is_some());

    let mut bot_relay = chat_relay.clone();
    bot_relay.source = Some(Source {
        sender_is_bot: true,
        sender_bot_id: Some("ou_bot".into()),
        ..real_source()
    });
    assert!(authorize_event(&bot_relay, &fold, &roster, &seated, now).is_none());

    // 3. Simulated chat relay rejected!
    let sim_relay = NewEvent::new(committee("senate"), Kind::Request, Address::Speaker, "fix")
        .on_behalf_of(addr("senator::bob"))
        .with_source(simulated_source())
        .to(addr("senator::claude"))
        .into_event(Seq(4), now);
    assert!(authorize_event(&sim_relay, &fold, &roster, &seated, now).is_none());

    // 4. Speaker event without real chat source rejected!
    let no_source_speaker =
        NewEvent::new(committee("senate"), Kind::Request, Address::Speaker, "fix")
            .on_behalf_of(addr("senator::bob"))
            .to(addr("senator::claude"))
            .into_event(Seq(5), now);
    assert!(authorize_event(&no_source_speaker, &fold, &roster, &seated, now).is_none());

    // 5. include_their_agents = false rejects bob's agent copilot!
    let from_agent = NewEvent::new(
        committee("senate"),
        Kind::Request,
        addr("senator::copilot"),
        "fix",
    )
    .to(addr("senator::claude"))
    .into_event(Seq(6), now);
    assert!(authorize_event(&from_agent, &fold, &roster, &seated, now).is_none());

    // 6. Expiry fail-closed!
    let after_exp = t0 + Duration::hours(1);
    assert!(authorize_event(&direct, &fold, &roster, &seated, after_exp).is_none());

    // 7. Multi-recipient all(): bob -> [copilot (own_agent), claude (seat_grant)] succeeds;
    //    bob -> [claude (seat_grant), codex (uncovered)] fails closed;
    //    bob -> [claude (seat_grant), child] fails closed.
    let mixed_ok = NewEvent::new(
        committee("senate"),
        Kind::Request,
        addr("senator::bob"),
        "fix",
    )
    .to(addr("senator::copilot"))
    .to(addr("senator::claude"))
    .into_event(Seq(7), now);
    assert_eq!(
        authorize_event(&mixed_ok, &fold, &roster, &seated, now)
            .unwrap()
            .len(),
        1
    );
    let mixed_uncovered = NewEvent::new(
        committee("senate"),
        Kind::Request,
        addr("senator::bob"),
        "fix",
    )
    .to(addr("senator::claude"))
    .to(addr("senator::codex"))
    .into_event(Seq(8), now);
    assert!(authorize_event(&mixed_uncovered, &fold, &roster, &seated, now).is_none());
    let mixed_child = NewEvent::new(
        committee("senate"),
        Kind::Request,
        addr("senator::bob"),
        "fix",
    )
    .to(addr("senator::claude"))
    .to(Address::child(name("child"), committee("senate")))
    .into_event(Seq(9), now);
    assert!(authorize_event(&mixed_child, &fold, &roster, &seated, now).is_none());

    // 8. include_their_agents = true allows bob's agent -> claude, but NOT transitive!
    let g_with_agents = make_grant("claude", "alice", "bob", true, t0 + Duration::hours(1));
    let mut e_grant2 = grant_event(10, "senator::alice", &g_with_agents, t0);
    // A numeric ULID can also be a valid handle.
    e_grant2.id = "01234567890123456789012345".parse().unwrap();
    let fold2 = SeatGrantFold::fold([&e_grant2], people.clone());
    let matched = authorize_event(&from_agent, &fold2, &roster, &seated, now).unwrap();
    let page = SeatGrantsPage {
        committee: committee("senate"),
        head: e_grant2.seq,
        grants: fold2.records(),
    };
    let allows = |event, triage: Option<&TriagePayload>| {
        page.allows_delivery(event, &seat("claude"), &name("alice"), &people, triage, now)
    };
    assert!(allows(&direct, None));
    assert!(!allows(&from_agent, None));
    for locale in Locale::ALL {
        let new = seat_grant_triage(&matched, locale);
        let mut wire = new.value();
        wire["reason"] = json!("display text changed");
        let decoded = serde_json::from_value::<TriagePayload>(wire.clone()).unwrap();
        assert!(allows(&from_agent, Some(&decoded)));
        wire["seat_grants"][0]["unknown"] = json!(true);
        assert!(serde_json::from_value::<TriagePayload>(wire).is_err());
        let legacy = |grants: &[MatchedSeatGrant]| {
            let mut note = seat_grant_triage(grants, locale);
            note.seat_grants = None;
            note
        };
        let mut note = legacy(&matched);
        assert!(allows(&from_agent, Some(&note)));
        note.rule = None;
        assert!(!allows(&from_agent, Some(&note)));

        let grant = &matched[0];
        let other = MatchedSeatGrant {
            grant_id: EventId::new(),
            target_seat: seat("codex"),
            ..grant.clone()
        };
        for pair in [
            [grant.clone(), other.clone()],
            [other.clone(), grant.clone()],
        ] {
            assert!(allows(&from_agent, Some(&legacy(&pair))));
        }
        let mut longer = legacy(&matched);
        let id = grant.grant_id.to_string();
        longer.reason = longer.reason.map(|why| why.replace(&id, &format!("0{id}")));
        assert!(!allows(&from_agent, Some(&longer)));
        let collision = MatchedSeatGrant {
            grantee: name(&grant.grant_id.to_string()),
            ..other.clone()
        };
        for grants in [vec![collision.clone()], vec![other, collision]] {
            let note = legacy(&grants);
            assert!(!allows(&from_agent, Some(&note)));
        }
    }

    // Agent copilot CANNOT combine own_agent for bob-2 with seat_grant for claude!
    let agent_mixed = NewEvent::new(
        committee("senate"),
        Kind::Request,
        addr("senator::copilot"),
        "fix",
    )
    .to(addr("senator::bob-2"))
    .to(addr("senator::claude"))
    .into_event(Seq(11), now);
    assert!(authorize_event(&agent_mixed, &fold2, &roster, &seated, now).is_none());

    // Transitive: claude cannot send unapproved requests to alice's codex or bob's copilot.
    let claude_to_codex = NewEvent::new(
        committee("senate"),
        Kind::Request,
        addr("senator::claude"),
        "fix",
    )
    .to(addr("senator::codex"))
    .into_event(Seq(12), now);
    assert!(authorize_event(&claude_to_codex, &fold2, &roster, &seated, now).is_none());
    let claude_to_copilot = NewEvent::new(
        committee("senate"),
        Kind::Request,
        addr("senator::claude"),
        "fix",
    )
    .to(addr("senator::copilot"))
    .into_event(Seq(13), now);
    assert!(authorize_event(&claude_to_copilot, &fold2, &roster, &seated, now).is_none());

    // 9. Ownership change fails closed immediately!
    let mut changed_roster = roster.clone();
    changed_roster.unseat(&seat("claude"));
    changed_roster.seat(seat("claude"), &name("carol")).unwrap();
    assert!(authorize_event(&direct, &fold, &changed_roster, &seated, now).is_none());

    // 10. Unseated from committee fails closed immediately!
    let seated_without_claude = vec![seat("codex"), seat("copilot")];
    assert!(authorize_event(&direct, &fold, &roster, &seated_without_claude, now).is_none());
}

#[test]
fn permanent_grant_never_expires_and_still_respects_revoke_owner_and_unseat() {
    let roster = base_roster();
    let people = roster.people();
    let seated = vec![seat("claude"), seat("codex"), seat("copilot")];
    let t0 = Utc::now();

    let perm = SeatGrant {
        expires_at: None,
        ..make_grant("claude", "alice", "bob", true, t0 + Duration::hours(1))
    };
    assert!(perm.check_bounds(t0).is_ok());
    // JSON omits expires_at when None, and deserializes cleanly without it.
    let encoded = serde_json::to_value(&perm).unwrap();
    assert!(encoded.get("expires_at").is_none(), "{encoded}");
    let decoded: SeatGrant = serde_json::from_value(encoded).unwrap();
    assert_eq!(decoded, perm);

    let e_grant = grant_event(1, "senator::alice", &perm, t0);
    let mut fold = SeatGrantFold::fold([&e_grant], people.clone());
    let far_future = t0 + Duration::days(3650);
    assert_eq!(
        fold.get(&e_grant.id).unwrap().status(far_future),
        SeatGrantStatus::Active
    );

    let direct = NewEvent::new(
        committee("senate"),
        Kind::Request,
        addr("senator::bob"),
        "run",
    )
    .to(addr("senator::claude"))
    .into_event(Seq(2), far_future);
    assert!(authorize_event(&direct, &fold, &roster, &seated, far_future).is_some());

    // Ownership change invalidates permanent grant immediately.
    let mut changed_roster = roster.clone();
    changed_roster.unseat(&seat("claude"));
    changed_roster.seat(seat("claude"), &name("carol")).unwrap();
    assert!(authorize_event(&direct, &fold, &changed_roster, &seated, far_future).is_none());

    // Unseating invalidates permanent grant immediately.
    let seated_without_claude = vec![seat("codex"), seat("copilot")];
    assert!(authorize_event(&direct, &fold, &roster, &seated_without_claude, far_future).is_none());

    // Revocation invalidates permanent grant immediately.
    let e_rev = revoke_event(
        3,
        "senate",
        "senator::alice",
        e_grant.id.clone(),
        Some("done"),
        far_future,
    );
    fold.observe(&e_rev);
    assert_eq!(
        fold.get(&e_grant.id).unwrap().status(far_future),
        SeatGrantStatus::Revoked
    );
    assert!(authorize_event(&direct, &fold, &roster, &seated, far_future).is_none());
}

#[test]
fn agent_evidence_matches_each_recipient_and_rechecks_only_its_live_grant() {
    let now = Utc::now();
    let expires = now + Duration::hours(1);
    let roster = base_roster();
    let people = roster.people();
    let a = grant_event(
        1,
        "senator::alice",
        &make_grant("claude", "alice", "bob", true, expires),
        now,
    );
    let b = grant_event(
        2,
        "senator::carol",
        &make_grant("gemini", "carol", "bob", true, expires),
        now,
    );
    let fold = SeatGrantFold::fold([&a, &b], people.clone());
    let req = NewEvent::new(
        committee("senate"),
        Kind::Request,
        addr("senator::copilot"),
        "fix",
    )
    .to(addr("senator::claude"))
    .to(addr("senator::gemini"))
    .into_event(Seq(3), now);
    let matches =
        authorize_event(&req, &fold, &roster, &[seat("claude"), seat("gemini")], now).unwrap();
    let mut page = SeatGrantsPage {
        committee: req.committee.clone(),
        head: b.seq,
        grants: fold.records(),
    };
    let allows = |page: &SeatGrantsPage, t: &TriagePayload, s: &str, owner: &str, at| {
        page.allows_delivery(&req, &seat(s), &name(owner), &people, Some(t), at)
    };
    let issued = seat_grant_triage(&matches, Locale::En);
    // Even a correct legacy reason must never rescue conflicting evidence.
    let mut duplicate_id = matches.clone();
    duplicate_id[1].grant_id = matches[0].grant_id.clone();
    let mut wrong_owner = matches.clone();
    wrong_owner[0].granted_by = name("carol");
    let mut wrong_grantee = matches.clone();
    wrong_grantee[1].grantee = name("alice");
    let mut duplicate_target = matches.clone();
    duplicate_target[1].target_seat = seat("claude");
    for bad in [
        vec![],
        vec![matches[0].clone()],
        duplicate_target,
        duplicate_id,
        wrong_owner,
        wrong_grantee,
    ] {
        let mut note = issued.clone();
        note.seat_grants = Some(bad);
        assert!(!allows(&page, &note, "claude", "alice", now));
    }
    let mut note = issued;
    note.reason = None;
    note.seat_grants.as_mut().unwrap().reverse();
    assert!(allows(&page, &note, "claude", "alice", now));
    assert!(!allows(&page, &note, "claude", "alice", expires));
    page.grants.retain(|g| g.grant_id != a.id);
    assert!(!allows(&page, &note, "claude", "alice", now));
    assert!(allows(&page, &note, "gemini", "carol", now));
}
