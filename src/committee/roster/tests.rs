use super::*;

fn name(s: &str) -> Name {
    Name::new(s).unwrap()
}

fn senator(s: &str) -> SenatorName {
    s.parse().unwrap()
}

fn addr(s: &str) -> Address {
    s.parse().unwrap()
}

fn named(handle: &str, names: &[&str]) -> Principal {
    Principal {
        names: names.iter().map(|n| (*n).to_owned()).collect(),
        ..Principal::new(name(handle))
    }
}

#[test]
fn a_principal_is_called_by_its_first_name_when_that_is_not_its_handle() {
    assert_eq!(
        named("weidehong", &["魏德宏", "德宏"]).display_name(),
        Some("魏德宏")
    );
    assert_eq!(
        named("alice", &[" Alice Liddell "]).display_name(),
        Some("Alice Liddell")
    );
    assert_eq!(named("alice", &[]).display_name(), None, "no names");
    assert_eq!(
        named("alice", &["ALICE"]).display_name(),
        None,
        "the handle itself"
    );
    assert_eq!(named("alice", &["  "]).display_name(), None, "blank");
    // A name that could pass for markup in a line of text is not shown.
    for unsafe_name in [
        "[senator::bob]",
        "Al]ice",
        "Ali\nce",
        "Ali\u{202e}ce",
        "a │ b",
        "Alice · question",
    ] {
        assert_eq!(
            named("alice", &[unsafe_name]).display_name(),
            None,
            "{unsafe_name:?}"
        );
    }
    // A transliterated name keeps its middle dot.
    assert_eq!(
        named("mj", &["迈克尔·乔丹"]).display_name(),
        Some("迈克尔·乔丹")
    );
}

#[test]
fn person_names_lists_the_principals_called_otherwise() {
    let roster = Roster::new(
        vec![
            named("weidehong", &["魏德宏"]),
            named("alice", &["alice"]),
            Principal::new(name("bob")),
        ],
        vec![],
    )
    .unwrap();
    let names = roster.person_names();
    assert_eq!(names.get(&name("weidehong")), Some("魏德宏"));
    assert_eq!(names.of(&senator("weidehong")), Some("魏德宏"));
    assert_eq!(names.get(&name("alice")), None);
    assert_eq!(names.get(&name("bob")), None);
    assert_eq!(names.names().collect::<Vec<_>>(), ["魏德宏"]);
    assert_eq!(
        serde_json::to_value(&names).unwrap(),
        serde_json::json!({ "weidehong": "魏德宏" })
    );
}

fn principals(handles: &[&str]) -> Vec<Principal> {
    handles.iter().map(|h| Principal::new(name(h))).collect()
}

fn agent(s: &str, owner: &str) -> SeatedAgent {
    SeatedAgent::new(senator(s), name(owner))
}

/// wendell runs claude and codex; alice runs gemini; carol runs none.
fn team() -> Roster {
    Roster::new(
        principals(&["wendell", "alice", "carol"]),
        vec![
            agent("claude", "wendell"),
            agent("codex", "wendell"),
            agent("gemini", "alice"),
        ],
    )
    .unwrap()
}

#[test]
fn a_senator_is_a_flat_name_and_the_roster_says_person_or_agent() {
    let roster = team();
    assert!(roster.is_person(&senator("wendell")));
    assert!(roster.is_agent(&senator("claude")));
    assert!(!roster.is_person(&senator("claude")));
    assert!(roster.knows(&senator("gemini")));
    assert!(!roster.knows(&senator("bob")));
    assert!(roster.is_agent_address(&addr("senator::copilot")));
    assert!(!roster.is_agent_address(&addr("senator::alice")));
    assert!(roster.is_person_address(&addr("senator::carol")));
    assert_eq!(roster.owner_of(&senator("gemini")), Some(&name("alice")));
    assert_eq!(roster.owner_of(&senator("wendell")), None);
}

#[test]
fn a_name_like_an_unknown_one_starts_with_it_or_contains_it() {
    let roster = Roster::new(
        principals(&["wendell", "alice"]),
        vec![
            agent("claude-7ddea704-5624", "wendell"),
            agent("codex", "wendell"),
            agent("my-claude", "alice"),
        ],
    )
    .unwrap();
    assert_eq!(
        roster.named_like("claude-7ddea704", 5),
        [senator("claude-7ddea704-5624")]
    );
    assert_eq!(
        roster.named_like("CLAUDE", 5),
        [senator("claude-7ddea704-5624"), senator("my-claude")],
        "starting with it first, ignoring case"
    );
    assert_eq!(roster.named_like("w", 5), [senator("wendell")]);
    assert_eq!(roster.named_like("c", 1).len(), 1, "at most the limit");
    assert!(roster.named_like("zzz", 5).is_empty());
    assert!(roster.named_like("", 5).is_empty());
}

#[test]
fn people_and_agents_share_one_namespace() {
    let mut roster = team();
    assert_eq!(
        roster.seat(senator("alice"), &name("wendell")),
        Err(RosterError::NotAnAgent(senator("alice")))
    );
    assert!(matches!(
        roster.name_is_free(&name("claude")),
        Err(RosterError::NameTaken { .. })
    ));
    let err = roster.name_is_free(&name("carol")).unwrap_err();
    assert!(err.to_string().contains("one namespace"), "{err}");
    assert!(roster.name_is_free(&name("copilot")).is_ok());
    assert!(matches!(
        Roster::new(principals(&["alice"]), vec![agent("alice", "alice")]),
        Err(RosterError::NotAnAgent(_))
    ));
}

#[test]
fn no_agent_without_a_person_and_no_duplicates() {
    assert!(matches!(
        Roster::new(principals(&["alice"]), vec![agent("claude", "wendell")]),
        Err(RosterError::NoSenior { .. })
    ));
    assert_eq!(
        Roster::new(
            principals(&["wendell"]),
            vec![agent("claude", "wendell"), agent("claude", "wendell")]
        ),
        Err(RosterError::Duplicate(name("claude")))
    );
    assert_eq!(
        Roster::new(principals(&["wendell", "wendell"]), vec![]),
        Err(RosterError::Duplicate(name("wendell")))
    );
    assert!(matches!(
        Roster::new(principals(&["speaker"]), vec![]),
        Err(RosterError::Keyword(_))
    ));
}

#[test]
fn seating_holds_an_agent_to_its_person() {
    let mut roster = Roster::of_person(name("wendell"));
    assert_eq!(roster.seat(senator("claude"), &name("wendell")), Ok(true));
    // First contact seats; every later contact finds it seated.
    assert_eq!(roster.seat(senator("claude"), &name("wendell")), Ok(false));
    assert_eq!(roster.seat(senator("codex"), &name("wendell")), Ok(true));
    assert_eq!(roster.agents(), [senator("claude"), senator("codex")]);
    assert!(matches!(
        roster.seat(senator("gemini"), &name("alice")),
        Err(RosterError::NoSenior { .. })
    ));

    let mut two = team();
    assert!(matches!(
        two.seat(senator("claude"), &name("alice")),
        Err(RosterError::NotYours { .. })
    ));
}

#[test]
fn a_replayed_agent_needs_an_owner_even_with_one_principal() {
    let mut one = Roster::of_person(name("wendell"));
    assert_eq!(one.seat_again(senator("claude")), Ok(true));
    assert_eq!(one.owner_of(&senator("claude")), None);
    assert!(matches!(
        one.name_speaker(Some(senator("claude").into())),
        Err(RosterError::SpeakerWithoutOwner(_))
    ));
    assert!(
        one.may_act_as(&name("wendell"), &senator("claude"))
            .is_err()
    );
    let mut several = Roster::new(principals(&["wendell", "alice"]), vec![]).unwrap();
    assert_eq!(several.seat_again(senator("claude")), Ok(true));
    assert_eq!(several.owner_of(&senator("claude")), None);
    assert!(
        several
            .may_act_as(&name("alice"), &senator("claude"))
            .is_err()
    );
    assert_eq!(several.seat(senator("claude"), &name("alice")), Ok(false));
    assert_eq!(several.owner_of(&senator("claude")), Some(&name("alice")));
    assert!(
        several
            .may_act_as(&name("alice"), &senator("claude"))
            .is_ok()
    );
    assert!(
        several
            .may_act_as(&name("wendell"), &senator("claude"))
            .is_err()
    );
}

#[test]
fn speaker_defaults_remain_implicit_across_configuration_round_trips() {
    let mut roster = Roster::of_person(name("alice"));
    roster.name_speaker(Some(senator("clerk").into())).unwrap();
    assert_eq!(roster.owner_of(&senator("clerk")), Some(&name("alice")));
    assert!(roster.to_config().agents.is_empty());
    let mut round_trip: Roster =
        serde_json::from_value(serde_json::to_value(&roster).unwrap()).unwrap();
    assert_eq!(round_trip, roster);
    assert_eq!(
        round_trip.defer_inferred_speaker(),
        Some((senator("clerk"), name("alice")))
    );
    assert_eq!(round_trip.named_speaker(), Some(&senator("clerk")));
    assert!(!round_trip.knows(&senator("clerk")));
    round_trip.seat(senator("clerk"), &name("alice")).unwrap();
    let mut explicit = Roster::try_from(round_trip.to_config()).unwrap();
    assert_eq!(explicit.defer_inferred_speaker(), None);
    assert_eq!(explicit.owner_of(&senator("clerk")), Some(&name("alice")));
}

#[test]
fn unseating_removes_the_agent_and_keeps_the_person() {
    let mut roster = team();
    assert!(roster.unseat(&senator("codex")));
    assert!(!roster.unseat(&senator("codex")));
    assert!(!roster.knows(&senator("codex")));
    assert!(!roster.unseat(&senator("wendell")));
    assert!(roster.knows(&senator("wendell")));
}

#[test]
fn a_person_acts_as_themselves_and_as_the_agents_they_answer_for() {
    let roster = team();
    let wendell = name("wendell");
    assert_eq!(roster.may_act_as(&wendell, &senator("wendell")), Ok(()));
    assert_eq!(roster.may_act_as(&wendell, &senator("claude")), Ok(()));
    // Not seated yet: allowed, and seated on first contact.
    assert!(!roster.knows(&senator("copilot")));
    assert_eq!(roster.may_act_as(&wendell, &senator("copilot")), Ok(()));
    assert!(matches!(
        roster.may_act_as(&wendell, &senator("gemini")),
        Err(RosterError::NotYours { .. })
    ));
    assert!(matches!(
        roster.may_act_as(&wendell, &senator("alice")),
        Err(RosterError::NotYours { .. })
    ));
    assert_eq!(
        roster.may_act_as(&name("bob"), &senator("bob")),
        Err(RosterError::UnknownSenior(name("bob")))
    );
}

#[test]
fn whichever_agent_resolves_by_how_many_are_on_the_committee() {
    let roster = team();
    assert_eq!(
        roster.resolve_address_among(&addr("senator::*"), &[senator("gemini")]),
        Ok(addr("senator::gemini"))
    );
    let err = roster
        .resolve_address_among(&addr("senator::*"), &[senator("claude"), senator("codex")])
        .unwrap_err();
    assert_eq!(
        err,
        ResolveError::Ambiguous {
            candidates: vec![senator("claude"), senator("codex")],
        }
    );
    // The refusal reads as something a sender can act on.
    assert_eq!(
        err.to_string(),
        "several agents could get this; name one of: senator::claude, senator::codex"
    );
    // None on the committee: the person, when the Senate has one.
    let alone = Roster::of_person(name("wendell"));
    assert_eq!(
        alone.resolve_address_among(&addr("senator::*"), &[]),
        Ok(addr("senator::wendell"))
    );
    assert_eq!(
        roster.resolve_address_among(&addr("senator::*"), &[]),
        Err(ResolveError::NoAgent)
    );
}

#[test]
fn resolving_recipients_leaves_concrete_addresses_alone_and_drops_repeats() {
    let roster = team();
    let to = [
        addr("senator::gemini"),
        addr("senator::*"),
        addr("speaker"),
        addr("guest::chat/u_1"),
        Address::Other("role:reviewer".into()),
        // Not seated here, and not this function's business.
        addr("senator::copilot"),
    ];
    let resolved = roster
        .resolve_recipients_among(&to, &[senator("gemini")])
        .unwrap();
    assert_eq!(
        resolved,
        vec![
            addr("senator::gemini"),
            addr("speaker"),
            addr("guest::chat/u_1"),
            Address::Other("role:reviewer".into()),
            addr("senator::copilot"),
        ]
    );
    assert!(matches!(
        roster.resolve_recipients(&[addr("speaker"), addr("senator::*")]),
        Err(ResolveError::Ambiguous { .. })
    ));
}

#[test]
fn a_persons_agents_are_present_while_any_one_is() {
    let roster = team();
    let only_codex = |p: &SenatorName| p == &senator("codex");
    assert_eq!(
        roster.delegation_presence(&name("wendell"), only_codex),
        DelegationPresence::Present
    );
    assert_eq!(
        roster.delegation_presence(&name("alice"), only_codex),
        DelegationPresence::Absent
    );
    assert_eq!(
        roster.delegation_presence(&name("carol"), only_codex),
        DelegationPresence::NoAgents
    );
}

#[test]
fn people_are_found_by_name_and_by_account() {
    let mut alice = Principal::new(name("alice"));
    alice.names = vec!["Alice".into(), "爱丽丝".into()];
    alice.accounts = vec![Account {
        platform: "chat".into(),
        id: "u_1".into(),
    }];
    let roster = Roster::new(vec![alice, Principal::new(name("wendell"))], vec![]).unwrap();
    assert_eq!(roster.resolve("@ALICE").unwrap().handle, name("alice"));
    assert_eq!(roster.resolve("爱丽丝").unwrap().handle, name("alice"));
    assert!(roster.resolve("bob").is_none());
    assert_eq!(
        roster.by_account("chat", "u_1").unwrap().handle,
        name("alice")
    );
    assert!(roster.by_account("other", "u_1").is_none());
}

#[test]
fn the_speaker_is_named_by_id_and_its_desk_is_worked_in_order() {
    // Replaces "a Senate has the built-in Speaker, a named agent or
    // none": the Speaker is any senator named by id; the built-in
    // session and agents work its desk as secretaries.
    let id = |s: &str| SpeakerName::id(s.parse().unwrap());
    let plain = Roster::of_person(name("wendell"));
    assert_eq!(plain.office(), None);

    // A person is the Speaker; claude and the built-in session work
    // the desk, in order.
    let mut desk = plain
        .clone()
        .with_built_in(senator("clerk"))
        .unwrap()
        .with_speaker(id("senator::wendell"))
        .unwrap();
    desk.set_secretaries(
        senator("wendell"),
        vec![senator("claude"), senator("clerk")],
    )
    .unwrap();
    let office = desk.office().unwrap();
    assert_eq!(office.kind, SenatorKind::Person);
    assert_eq!(office.speaker_here(), Some(&senator("wendell")));
    assert_eq!(office.desk, [senator("claude"), senator("clerk")]);
    assert!(office.triages());
    assert_eq!(
        office.agent_workers().collect::<Vec<_>>(),
        [&senator("claude")]
    );
    assert_eq!(desk.owner_of(&senator("clerk")), Some(&name("wendell")));
    assert!(desk.may_act_for_office(&name("wendell"), &senator("wendell")));
    assert!(desk.may_act_for_office(&name("wendell"), &senator("claude")));
    assert!(!desk.may_act_for_office(&name("wendell"), &senator("codex")));

    // An unattended root: an agent is the Speaker and works its own desk.
    let agent = plain.clone().with_speaker(id("senator::claude")).unwrap();
    let office = agent.office().unwrap();
    assert_eq!(office.kind, SenatorKind::Agent);
    assert_eq!(office.desk, [senator("claude")]);
    assert!(!office.triages());
    assert_eq!(
        agent.speaker_seat(false),
        Ok(Some(SpeakerSeat::Senator(senator("claude"))))
    );
    // The built-in session as the Speaker itself.
    let built_in = plain
        .clone()
        .with_built_in(senator("clerk"))
        .unwrap()
        .with_speaker(id("senator::clerk"))
        .unwrap();
    let office = built_in.office().unwrap();
    assert_eq!(office.kind, SenatorKind::BuiltIn);
    assert!(office.triages());
    assert_eq!(built_in.speaker_seat(true), Ok(Some(SpeakerSeat::BuiltIn)));

    // A child's Speaker: the parent's senator, the person of this
    // machine.
    let child = plain
        .clone()
        .with_speaker(id("/acme::senator::wendell"))
        .unwrap();
    let office = child.office().unwrap();
    assert_eq!(office.kind, SenatorKind::Person);
    assert_eq!(office.speaker_here(), None);
    assert!(
        office.desk.is_empty(),
        "no secretary: the desk waits on the Speaker"
    );
    // Its desk is kept here, under the person's handle, and the agents
    // appointed to it work it.
    assert_eq!(office.desk_owner(), Some(&senator("wendell")));
    let mut staffed = child.clone();
    staffed.seat(senator("claude"), &name("wendell")).unwrap();
    staffed
        .set_secretaries(senator("wendell"), vec![senator("claude")])
        .unwrap();
    let office = staffed.office().unwrap();
    assert_eq!(office.desk, [senator("claude")]);
    assert!(staffed.may_act_for_office(&name("wendell"), &senator("claude")));
    // A senator above that is no person here (an agent of the Senate
    // above): its desk is not kept here.
    let above_agent = plain
        .clone()
        .with_speaker(id("/acme::senator::claude-up"))
        .unwrap();
    let office = above_agent.office().unwrap();
    assert_eq!(office.kind, SenatorKind::Agent);
    assert_eq!(office.desk_owner(), None);
    // A senator of this Senate keeps its desk here, whatever its kind.
    assert_eq!(
        agent.office().unwrap().desk_owner(),
        Some(&senator("claude"))
    );

    // A configuration written before Speakers were ids: a bare name.
    let bare: SpeakerName = "claude".parse().unwrap();
    assert!(bare.bare);
    assert_eq!(bare.id, "senator::claude".parse().unwrap());
    assert_eq!(bare.to_string(), "claude");
    // One that names the built-in Speaker only by running it.
    assert_eq!(plain.speaker_seat(true), Ok(Some(SpeakerSeat::BuiltIn)));
    assert_eq!(plain.speaker_seat(false), Ok(None));
}

#[test]
fn a_secretary_is_an_agent_never_its_own_principal() {
    let mut roster = Roster::of_person(name("wendell"));
    assert_eq!(
        roster.set_secretaries(senator("claude"), vec![senator("claude")]),
        Err(RosterError::OwnSecretary(senator("claude")))
    );
    assert_eq!(
        roster.set_secretaries(senator("claude"), vec![senator("wendell")]),
        Err(RosterError::SecretaryIsAPrincipal(senator("wendell")))
    );
    roster
        .set_secretaries(senator("claude"), vec![senator("codex"), senator("gemini")])
        .unwrap();
    assert_eq!(
        roster.secretaries_of(&senator("claude")),
        [senator("codex"), senator("gemini")]
    );
    roster.set_secretaries(senator("claude"), vec![]).unwrap();
    assert!(roster.secretaries_of(&senator("claude")).is_empty());
}

#[test]
fn a_seat_held_by_a_senator_is_held_by_its_person() {
    let roster = team();
    let seat = SpeakerSeat::Senator(senator("claude"));
    assert!(roster.seat_held_by(&seat, &name("wendell")));
    assert!(!roster.seat_held_by(&seat, &name("alice")));
    assert!(!seat.triages(), "a senator-held seat holds no root back");
    assert!(!roster.seat_held_by(&SpeakerSeat::BuiltIn, &name("wendell")));
    assert!(SpeakerSeat::BuiltIn.triages());
    assert_eq!(
        serde_json::to_value(&seat).unwrap(),
        serde_json::json!({ "senator": "claude" })
    );
    assert_eq!(
        serde_json::to_value(SpeakerSeat::BuiltIn).unwrap(),
        serde_json::json!("built_in")
    );
    let back: SpeakerSeat =
        serde_json::from_value(serde_json::json!({ "senator": "claude" })).unwrap();
    assert_eq!(back, seat);
}

#[test]
fn a_roster_is_configured_and_serialized_in_one_checked_form() {
    let json = serde_json::json!({
        "speaker": "claude",
        "principals": [
            {
                "handle": "wendell",
                "names": ["Wendell"],
                "accounts": [
                    { "platform": "chat", "id": "u_1" },
                    { "platform": "chat", "id": "u_2" },
                    { "platform": "sso", "id": "w@example.com" }
                ]
            },
            { "handle": "alice" }
        ],
        "agents": [{ "name": "claude", "owner": "wendell" }]
    });
    let roster: Roster = serde_json::from_value(json).unwrap();
    assert_eq!(roster.agents(), [senator("claude")]);
    assert_eq!(roster.named_speaker(), Some(&senator("claude")));
    let wendell = roster.principal(&name("wendell")).unwrap();
    assert_eq!(
        wendell.account_ids("chat").collect::<Vec<_>>(),
        ["u_1", "u_2"]
    );
    assert_eq!(roster.by_account("sso", "w@example.com"), Some(wendell));

    let back: Roster = serde_json::from_value(serde_json::to_value(&roster).unwrap()).unwrap();
    assert_eq!(back, roster);
    assert_eq!(Roster::try_from(roster.to_config()), Ok(roster));

    // People alone are a roster; agents are seated as they connect.
    let people: Roster =
        serde_json::from_value(serde_json::json!({ "principals": [{ "handle": "alice" }] }))
            .unwrap();
    assert!(people.agents().is_empty());
}

#[test]
fn a_configured_roster_that_breaks_a_rule_does_not_decode() {
    for bad in [
        serde_json::json!({ "principals": [{ "handle": "alice" }], "agents": [{ "name": "claude", "owner": "wendell" }] }),
        serde_json::json!({ "principals": [{ "handle": "alice" }], "agents": [{ "name": "alice", "owner": "alice" }] }),
        serde_json::json!({ "principals": [{ "handle": "alice" }], "agents": [{ "name": "alice/claude", "owner": "alice" }] }),
        serde_json::json!({ "principals": [{ "handle": "alice" }], "agents": ["alice/claude"] }),
        serde_json::json!({ "principals": [{ "handle": "alice" }, { "handle": "alice" }] }),
        serde_json::json!({ "principals": [{ "handle": "alice" }], "secretaries": { "alice": ["alice"] } }),
        serde_json::json!({
            "principals": [{ "handle": "alice" }, { "handle": "bob" }],
            "secretaries": { "alice": ["bob"] }
        }),
        serde_json::json!({ "principals": [{ "handle": "alice" }], "speaker": "acme::senator::alice" }),
        serde_json::json!({
            "principals": [{ "handle": "alice" }],
            "agents": [
                { "name": "claude", "owner": "alice" },
                { "name": "claude", "owner": "alice" }
            ]
        }),
    ] {
        assert!(
            serde_json::from_value::<Roster>(bad.clone()).is_err(),
            "{bad}"
        );
    }
}
