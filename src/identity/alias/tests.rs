use super::*;

fn c(s: &str) -> CommitteeId {
    CommitteeId::new(s).unwrap()
}
fn n(s: &str) -> SenatorName {
    s.parse().unwrap()
}
fn table(rows: &[(&str, &str, &str)]) -> CommitteeAliases {
    let mut t = CommitteeAliases::new();
    for (committee, alias, primary) in rows {
        t.set(&c(committee), n(alias), n(primary)).unwrap();
    }
    t
}

#[test]
fn display_uses_an_alias_then_the_legacy_runtime_prefix() {
    let primary = n("claude-bff528a7-9e17-4dbd-a831-abe023295d10");
    let here = c("nous");
    let elsewhere = c("nous-ios");
    let alias = n("reviewer");
    let mut aliases = CommitteeAliases::new();
    assert_eq!(
        aliases.display_name(Some(&here), &primary),
        "claude-bff528a7"
    );
    assert_eq!(short_name(&n("alice")), "alice");
    aliases.set(&here, alias.clone(), primary.clone()).unwrap();
    assert_eq!(aliases.display_name(Some(&here), &primary), "reviewer");
    aliases
        .set(&elsewhere, alias.clone(), n("codex-peer"))
        .unwrap();
    assert_eq!(
        aliases.display_name(Some(&here), &primary),
        "nous::reviewer"
    );
    aliases.remove(&elsewhere, &alias);
    assert_eq!(aliases.display_name(Some(&here), &primary), "reviewer");
    aliases.remove(&here, &alias);
    assert_eq!(
        aliases.display_name(Some(&here), &primary),
        "claude-bff528a7"
    );
}

#[test]
fn pushed_headers_use_aliases_and_keep_the_quoted_body() {
    let primary = "claude-bff528a7-9e17-4dbd-a831-abe023295d10";
    let aliases = KnownAliases::Scoped(table(&[("nous", "reviewer", primary)]));
    let text = format!("[senate · from [senator::{primary}]]\n│ [senator::{primary}]");
    assert_eq!(
        display_event_bylines(&text, Some(&aliases), &c("nous")),
        format!("[senate · from reviewer]\n│ [senator::{primary}]")
    );
    assert_eq!(
        display_event_bylines(&text, None, &c("nous")),
        format!("[senate · from claude-bff528a7]\n│ [senator::{primary}]")
    );
}

#[test]
fn the_same_alias_lives_on_several_committees() {
    let t = table(&[
        ("nous", "main", "claude-a"),
        ("nous-ios", "main", "claude-b"),
    ]);
    assert_eq!(t.get(&c("nous"), &n("main")), Some(&n("claude-a")));
    assert_eq!(t.get(&c("nous-ios"), &n("main")), Some(&n("claude-b")));
    assert!(t.is_alias(&n("main")));
}

#[test]
fn an_alias_is_unique_on_its_committee_and_replaces_the_agents_old_one() {
    let mut t = table(&[("nous", "main", "claude-a")]);
    assert_eq!(
        t.set(&c("nous"), n("main"), n("claude-b")),
        Err(AliasError::Taken {
            committee: c("nous"),
            alias: n("main")
        })
    );
    t.set(&c("nous"), n("lead"), n("claude-a")).unwrap();
    assert_eq!(t.get(&c("nous"), &n("main")), None);
    assert_eq!(t.alias_of(&c("nous"), &n("claude-a")), Some(&n("lead")));
}

#[test]
fn a_single_match_resolves_from_any_committee() {
    let t = table(&[("nous", "main", "claude-a")]);
    let main = AliasName::bare(n("main"));
    assert_eq!(t.resolve(&main, None), AliasMatch::One(n("claude-a")));
    assert_eq!(
        t.resolve(&main, Some(&c("elsewhere"))),
        AliasMatch::One(n("claude-a"))
    );
    assert_eq!(t.resolve_bare(&n("other"), None), AliasMatch::NotAlias);
}

#[test]
fn matches_of_one_agent_count_as_one() {
    let t = table(&[
        ("nous", "main", "claude-a"),
        ("nous-ios", "main", "claude-a"),
    ]);
    assert_eq!(
        t.resolve_bare(&n("main"), None),
        AliasMatch::One(n("claude-a"))
    );
}

#[test]
fn several_agents_give_candidates_and_the_writers_own_match() {
    let t = table(&[
        ("nous", "main", "claude-a"),
        ("nous-ios", "main", "claude-b"),
    ]);
    let from_ios = t.resolve_bare(&n("main"), Some(&c("nous-ios")));
    let AliasMatch::Ambiguous { candidates, own } = from_ios.clone() else {
        panic!("expected candidates");
    };
    let shown: Vec<String> = candidates.iter().map(ToString::to_string).collect();
    assert_eq!(shown, ["nous::main", "nous-ios::main"]);
    assert_eq!(own, Some(n("claude-b")));
    // A caller that cannot ask takes the writer's committee's match.
    assert_eq!(from_ios.non_interactive(&n("main")), Ok(n("claude-b")));
    // From a committee with no match, it is refused with the candidates.
    let err = t
        .resolve_bare(&n("main"), Some(&c("senate")))
        .non_interactive(&n("main"))
        .unwrap_err();
    assert!(
        err.to_string().contains("nous::main, nous-ios::main"),
        "{err}"
    );
    assert_eq!(
        t.resolve_bare(&n("other"), None)
            .non_interactive(&n("other")),
        Ok(n("other"))
    );
}

#[test]
fn a_qualified_name_looks_on_its_committee_only() {
    let t = table(&[
        ("nous", "main", "claude-a"),
        ("nous-ios", "main", "claude-b"),
    ]);
    let q: AliasName = "nous-ios::main".parse().unwrap();
    assert_eq!(
        t.resolve(&q, Some(&c("nous"))),
        AliasMatch::One(n("claude-b"))
    );
    let missing: AliasName = "senate::main".parse().unwrap();
    assert_eq!(t.resolve(&missing, None), AliasMatch::NotAlias);
    assert!("Bad::main".parse::<AliasName>().is_err());
    assert_eq!(q.to_string(), "nous-ios::main");
    assert_eq!(serde_json::to_value(&q).unwrap(), "nous-ios::main");
    let bare: AliasName = serde_json::from_value("main".into()).unwrap();
    assert_eq!(bare, AliasName::bare(n("main")));
}

#[test]
fn a_unicode_alias_resolves_and_displays_like_any_other() {
    let primary = "claude-bff528a7-9e17-4dbd-a831-abe023295d10";
    let t = table(&[
        ("senate", "架构师", primary),
        ("nous", "前端-1", "claude-b"),
    ]);
    let q: AliasName = "senate::架构师".parse().unwrap();
    assert_eq!(q.alias, n("架构师"));
    assert_eq!(t.resolve(&q, None), AliasMatch::One(n(primary)));
    assert_eq!(
        t.resolve_bare(&n("前端-1"), None),
        AliasMatch::One(n("claude-b"))
    );
    assert_eq!(serde_json::to_value(&q).unwrap(), "senate::架构师");
    assert!("架构::师".parse::<AliasName>().is_err());
    let known = KnownAliases::Scoped(t);
    assert_eq!(
        display_mentions(&format!("ask [senator::{primary}]"), Some(&known), None),
        "ask 架构师"
    );
    let text = format!("[senate · from [senator::{primary}]]\n│ [senator::{primary}]");
    assert_eq!(
        display_event_bylines(&text, Some(&known), &c("senate")),
        format!("[senate · from 架构师]\n│ [senator::{primary}]")
    );
}

#[test]
fn the_flat_view_leaves_out_aliases_of_several_agents() {
    let t = table(&[
        ("nous", "main", "claude-a"),
        ("nous-ios", "main", "claude-b"),
        ("nous", "lead", "claude-c"),
        ("senate", "lead", "claude-c"),
    ]);
    assert_eq!(t.flat(), BTreeMap::from([(n("lead"), n("claude-c"))]));
}

#[test]
fn an_older_servers_map_resolves_senate_wide() {
    let known = KnownAliases::Unscoped(BTreeMap::from([(n("main"), n("claude-a"))]));
    let qualified: AliasName = "nous::main".parse().unwrap();
    assert_eq!(
        known.resolve(&qualified, None),
        AliasMatch::One(n("claude-a"))
    );
    assert_eq!(known.resolve_bare_for_test("other"), AliasMatch::NotAlias);
    assert_eq!(known.alias_of(&c("x"), &n("claude-a")), Some(&n("main")));
    assert!(known.is_unscoped());
}

impl KnownAliases {
    fn resolve_bare_for_test(&self, name: &str) -> AliasMatch {
        self.resolve(&AliasName::bare(n(name)), None)
    }
}

#[test]
fn removing_the_last_alias_drops_the_committee() {
    let mut t = table(&[("nous", "main", "claude-a")]);
    assert_eq!(t.remove(&c("nous"), &n("main")), Some(n("claude-a")));
    assert!(t.is_empty());
    assert_eq!(t, CommitteeAliases::new());
}

#[test]
fn global_aliases_go_to_every_committee_their_agent_sits_in() {
    let global = BTreeMap::from([
        (n("main"), n("claude-a")),
        (n("review"), n("codex-b")),
        (n("smoke"), n("claude-gone")),
    ]);
    let (t, dropped) = CommitteeAliases::from_global(&global, |primary| match primary.as_str() {
        "claude-a" => vec![c("nous"), c("nous-ios")],
        "codex-b" => vec![c("senate")],
        _ => vec![],
    });
    assert_eq!(
        t,
        table(&[
            ("nous", "main", "claude-a"),
            ("nous-ios", "main", "claude-a"),
            ("senate", "review", "codex-b"),
        ])
    );
    assert_eq!(dropped, [(n("smoke"), n("claude-gone"))]);
}

#[test]
fn the_table_round_trips_as_nested_maps() {
    let t = table(&[("nous", "main", "claude-a")]);
    let json = serde_json::to_value(&t).unwrap();
    assert_eq!(json, serde_json::json!({"nous": {"main": "claude-a"}}));
    assert_eq!(serde_json::from_value::<CommitteeAliases>(json).unwrap(), t);
}
