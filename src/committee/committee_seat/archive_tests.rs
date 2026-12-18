use super::*;

#[test]
fn the_latest_change_says_whether_it_is_archived() {
    let committee = CommitteeId::new("api-test").unwrap();
    let change = |archived, seq| {
        CommitteeArchive {
            archived,
            by: Name::new("wendell").unwrap(),
        }
        .event(committee.clone(), EventId::new(), String::new())
        .into_event(Seq(seq), chrono::Utc::now())
    };
    let mut fold = ArchiveFold::default();
    assert_eq!(fold.archived(), None);
    fold.observe(&change(true, 4));
    assert_eq!(fold.archived(), Some(Seq(4)));
    fold.observe(&change(false, 9));
    assert_eq!(fold.archived(), None);
    // The same meta from anyone but the server is no change.
    let mut forged = change(true, 12);
    forged.from = Address::Speaker;
    fold.observe(&forged);
    assert_eq!(fold.archived(), None);
}

#[test]
fn visibility_fold_tracks_private_owner_members_and_ignores_forgeries() {
    let committee = CommitteeId::new("stealth").unwrap();
    let wendell = Name::new("wendell").unwrap();
    let alice = Name::new("alice").unwrap();
    let bob = Name::new("bob").unwrap();

    let make = |private, owner, members: Vec<Name>, seq| {
        CommitteeVisibility {
            private,
            owner,
            members,
            by: wendell.clone(),
        }
        .event(committee.clone(), EventId::new(), String::new())
        .into_event(Seq(seq), chrono::Utc::now())
    };

    let mut fold = VisibilityFold::default();
    assert!(!fold.is_private());
    assert!(fold.allows_person(&bob));

    fold.observe(&make(true, Some(wendell.clone()), vec![alice.clone()], 1));
    assert!(fold.is_private());
    assert_eq!(fold.owner(), Some(&wendell));
    assert!(fold.allows_person(&wendell), "owner is always allowed");
    assert!(fold.allows_person(&alice));
    assert!(!fold.allows_person(&bob));
    assert_eq!(fold.changed_at(), Some(Seq(1)));

    // Forged visibility event from non-committee sender is ignored.
    let mut forged = make(false, None, vec![], 2);
    forged.from = Address::Speaker;
    fold.observe(&forged);
    assert!(fold.is_private());

    // Switching back to public restores open access and clears members.
    fold.observe(&make(false, Some(wendell.clone()), vec![], 3));
    assert!(!fold.is_private());
    assert!(fold.allows_person(&bob));
    assert_eq!(fold.changed_at(), Some(Seq(3)));
}

#[test]
fn workspace_alias_separators_come_only_from_the_template() {
    let policy = CommitteeSeatPolicy {
        default_alias_template: Some("{owner}·{dir}·{branch}".into()),
        ..Default::default()
    };
    let mut ctx = SeatNamingContext {
        owner: Some("李小明"),
        dir: Some("Senate"),
        branch: Some("feat/native-commons-cli"),
        runtime: None,
    };
    assert_eq!(
        policy.render_default_alias(&ctx).unwrap(),
        "李小明·senate·feat-native-commons-cli"
    );
    ctx.dir = None;
    ctx.branch = Some("fix/·42");
    assert_eq!(policy.render_default_alias(&ctx).unwrap(), "李小明·fix-42");
    ctx.branch = None;
    assert_eq!(policy.render_default_alias(&ctx).unwrap(), "李小明");
}

#[test]
fn labels_preserve_case_and_do_not_change_addresses() {
    let ctx = SeatNamingContext {
        owner: Some("wendell"),
        dir: Some("Senate"),
        branch: Some("main"),
        runtime: None,
    };
    let policy = CommitteeSeatPolicy {
        default_alias_template: Some(WORKSPACE_ALIAS.into()),
        ..Default::default()
    };
    assert_eq!(
        policy.render_default_alias(&ctx).as_deref(),
        Some("wendell-senate-main")
    );
    assert_eq!(
        ctx.render_display(None, Some("Wendell")).as_deref(),
        Some("Wendell Senate main")
    );
    for (pattern, expected) in [
        ("{display_name}·{dir}·{branch}", "Wendell·Senate·main"),
        ("{dir} / {runtime} / {owner}", "Senate / wendell"),
        ("{runtime} - {branch} · {display_name}", "main · Wendell"),
    ] {
        let template = WorkspaceDisplayTemplate::try_from(pattern.to_owned()).unwrap();
        assert_eq!(
            ctx.render_display(Some(&template), Some("Wendell"))
                .as_deref(),
            Some(expected)
        );
        let json = serde_json::to_string(&template).unwrap();
        assert_eq!(
            serde_json::from_str::<WorkspaceDisplayTemplate>(&json).unwrap(),
            template
        );
    }
    for invalid in [
        "",
        "{unknown}",
        "{dir}\n{owner}",
        "{dir}[{owner}]",
        "{dir} / ",
    ] {
        assert!(WorkspaceDisplayTemplate::try_from(invalid.to_owned()).is_err());
    }
    let detached = SeatNamingContext {
        branch: None,
        ..ctx
    };
    assert_eq!(
        detached.render_display(None, None).as_deref(),
        Some("wendell Senate")
    );
}

#[test]
fn alias_fields_are_independent_of_punctuation() {
    let ctx = SeatNamingContext {
        owner: Some("alice"),
        dir: Some("Repo"),
        ..Default::default()
    };
    let render = |template: &str, display: Option<&str>| {
        CommitteeSeatPolicy {
            default_alias_template: Some(template.into()),
            ..Default::default()
        }
        .render_default_alias_with_display(&ctx, display)
        .unwrap()
    };
    for sep in ["-", "·"] {
        let template = format!("{{owner}}{sep}{{display_name}}{sep}{{dir}}");
        assert_eq!(
            render(&template, Some("李明")),
            format!("alice{sep}李明{sep}repo")
        );
        for display in [None, Some("Alice Smith"), Some("a·b")] {
            assert_eq!(
                render(&template, display),
                format!("alice{sep}alice{sep}repo")
            );
        }
    }
}

#[test]
fn default_alias_is_optional_normalized_and_inherited() {
    let base = CommitteeSeatPolicy {
        default_alias_template: Some("  {dir}-{branch}-{owner}-{runtime}  ".into()),
        ..Default::default()
    };
    let blank = CommitteeSeatPolicy {
        default_alias_template: Some("  ".into()),
        ..Default::default()
    };
    assert!(blank.is_empty());
    assert_eq!(blank.normalized(), CommitteeSeatPolicy::default());
    assert_eq!(blank.merge_over(&base), base.normalized());
    assert!(!base.is_empty());
    let mut ctx = SeatNamingContext {
        dir: Some("My_App"),
        branch: Some("feat/前端_🚀É"),
        owner: Some("Alice"),
        runtime: Some("ACP"),
    };
    assert_eq!(
        base.render_default_alias(&ctx).as_deref(),
        Some("my-app-feat-前端-alice-acp")
    );
    ctx.branch = None;
    ctx.runtime = None;
    assert_eq!(
        base.render_default_alias(&ctx).as_deref(),
        Some("my-app-alice")
    );
    ctx.dir = None;
    assert_eq!(base.render_default_alias(&ctx).as_deref(), Some("alice"));
    assert_eq!(
        base.render_default_alias(&SeatNamingContext::default()),
        None
    );
    assert_eq!(blank.render_default_alias(&ctx), None);
}

#[test]
fn default_alias_validates_names_and_truncates_by_bytes() {
    let render = |dir: &str| {
        CommitteeSeatPolicy {
            default_alias_template: Some("{dir}".into()),
            ..Default::default()
        }
        .render_default_alias(&SeatNamingContext {
            dir: Some(dir),
            owner: Some("alice"),
            ..Default::default()
        })
    };
    assert_eq!(render("🚀 / É---"), None);
    assert_eq!(render("Speaker"), None);
    assert_eq!(render("{owner}").as_deref(), Some("owner"));
    assert_eq!(render(&"中".repeat(25)), Some("中".repeat(21)));
    assert_eq!(
        render(&format!("{}-中", "a".repeat(62))),
        Some("a".repeat(62))
    );
}

#[test]
fn seat_policy_fold_merges_checks_allowlists_and_ignores_forgeries() {
    let committee = CommitteeId::new("commons").unwrap();
    let wendell = Name::new("wendell").unwrap();
    let alice = Name::new("alice").unwrap();
    let bob = Name::new("bob").unwrap();
    let claude = SenatorName::new(Name::new("claude").unwrap()).unwrap();
    let bot = SenatorName::new(Name::new("a2a-bot").unwrap()).unwrap();

    let base = CommitteeSeatPolicy {
        default_alias_template: None,
        owners: None,
        allowed_principals: None,
        allowed_senators: None,
        max_seats_per_owner: Some(2),
        duplicate_duty: Some(crate::DuplicateDutyPolicy::ReplaceOwn),
    };
    let over = CommitteeSeatPolicy {
        default_alias_template: None,
        owners: Some(vec![wendell.clone()]),
        allowed_principals: Some(vec![alice.clone(), wendell.clone(), alice.clone()]),
        allowed_senators: Some(vec![bot.clone()]),
        max_seats_per_owner: None,
        duplicate_duty: Some(crate::DuplicateDutyPolicy::Reject),
    };
    let eff = over.merge_over(&base);
    assert_eq!(eff.max_seats_per_owner, Some(2));
    assert_eq!(eff.duplicate_duty, Some(crate::DuplicateDutyPolicy::Reject));
    assert!(eff.allows_agent(Some(&alice), &claude));
    assert!(eff.allows_agent(Some(&bob), &bot));
    assert!(!eff.allows_agent(Some(&bob), &claude));

    let make = |policy: Option<CommitteeSeatPolicy>, seq| {
        CommitteeSeatPolicyChange {
            policy,
            by: wendell.clone(),
        }
        .event(committee.clone(), EventId::new(), String::new())
        .into_event(Seq(seq), chrono::Utc::now())
    };
    let mut fold = SeatPolicyFold::default();
    assert!(fold.override_policy().is_none());
    fold.observe(&make(Some(over.clone()), 4));
    assert_eq!(fold.override_policy(), Some(&over.normalized()));
    assert_eq!(fold.changed_at(), Some(Seq(4)));
    assert_eq!(fold.updated_by(), Some(&wendell));

    let mut forged = make(None, 5);
    forged.from = Address::Speaker;
    fold.observe(&forged);
    assert!(fold.override_policy().is_some());

    fold.observe(&make(None, 6));
    assert!(fold.override_policy().is_none());
    assert_eq!(fold.changed_at(), Some(Seq(6)));
}
