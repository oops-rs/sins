//! Whom somebody may ask, tell or wait for: whoever is right above, and whoever
//! spoke in the thread themselves.
use sins::{
    ConferenceCreateKey, ExecutionAuthMode, ExecutionAuthPayload, Origin, Redirected,
    api::{
        PendingQuery, RegisterChild, SetCommitteeVisibility, SetSecretaryScope, ThreadOperation,
    },
    attention,
    engine::{
        host::ops::{
            conference, mandates,
            roles::{put_child, set_secretary_scope},
        },
        procedure::{ReplaceSecretaries, SetVisibility},
    },
};

use super::*;

const PEOPLE: [&str; 2] = ["alice", "bob"];

/// Who has somebody above them on `ios`, and whom, while `lead` is appointed
/// there: an executor, one of another person, a team, a service, the chair, a
/// secretary of the committee, the office of a child Senate, a bot, and what the
/// Senate above sent.
const BELOW: [(&str, &str); 9] = [
    ("senator::worker", "chair"),
    ("senator::bobs", "chair"),
    ("senator::ops", "chair"),
    ("senator::ci", "chair"),
    ("senator::lead", "speaker"),
    ("senator::codex-clerk", "speaker"),
    ("north::ios::speaker", "speaker"),
    ("guest::im/helper", "speaker"),
    ("committee", "speaker"),
];
/// None of them reports on a thread.
const NO_AGENTS: [&str; 3] = ["senator::ops", "senator::ci", "guest::im/helper"];

pub(super) fn address(s: &str) -> Address {
    s.parse().unwrap()
}

/// `from` writes on `ios`.
pub(super) fn by(from: &str, kind: Kind) -> NewEvent {
    let event = NewEvent::new(at("ios"), kind, address(from), "A or B?");
    if from != "committee" {
        return event;
    }
    let above = Origin {
        locator: "/acme::ios::senator::boss".parse().unwrap(),
        thread: Seq(7),
    };
    event.with_meta(meta::ORIGIN, above.value())
}

pub(super) fn report(from: &str, root: Seq, status: &StatusPayload) -> NewEvent {
    let event = by(from, Kind::Status).in_thread(root);
    event.with_meta(meta::STATUS, status.value())
}

/// A status in `state`, changed by `with`.
pub(super) fn says(state: StatusState, with: impl FnOnce(&mut StatusPayload)) -> StatusPayload {
    let mut status = StatusPayload::new(state);
    with(&mut status);
    status
}

impl World {
    /// `lead` is appointed on `ios`, `codex-clerk` is a secretary there, and
    /// `north` is a child Senate.
    pub(super) async fn staffed(log: Arc<dyn LogStore>, speaker: &str) -> Result<Self> {
        let w = Self::commanded(log, speaker, Some("lead")).await?;
        w.cover("codex-clerk", "ios").await?;
        let speaker = "/senate::senator::bob".parse()?;
        let (ctx, bob) = (w.host.requests.clone(), w.in_person("bob"));
        let body = Ok(RegisterChild { speaker });
        Box::pin(put_child(ctx, bob, Ok("north".into()), body)).await?;
        Ok(w)
    }

    /// The Speaker makes `secretary` one of `committee`.
    async fn cover(&self, secretary: &str, committee: &str) -> Result {
        let roster = self.admin.roster().await?;
        let speaker = roster.named_speaker().filter(|s| roster.is_agent(s));
        let change = SetSecretaryScope {
            id: EventId::new(),
            secretary: seat(secretary),
            committees: vec![at(committee)],
            acted_by: speaker.cloned(),
            expected: None,
            unverified: false,
        };
        let local = self.host.local.as_ref().unwrap();
        let local = local.identify(&self.host.requests).unwrap();
        Box::pin(set_secretary_scope(&self.host.requests, &local, change)).await?;
        Ok(())
    }

    /// Store `event`. Only the host writes what comes from outside this Senate.
    pub(super) async fn write(&self, event: NewEvent) -> Result<Event> {
        Ok(match event.from {
            Address::Committee | Address::Guest(_) => self.admin.append(event).await?.event,
            _ => self.send(event).await?,
        })
    }

    /// `other` asks whoever writes as `from`.
    async fn asked(&self, from: &str) -> Result<Event> {
        let to = match from {
            "committee" | "guest::im/helper" => "senator::worker",
            from => from,
        };
        let ask = event("ios", Kind::Question, "other", "how far is it?");
        self.write(ask.to(address(to))).await
    }

    async fn thread_of(&self, root: &Event) -> Result<Vec<Event>> {
        Ok(self.log.thread(&root.committee, root.seq).await?)
    }

    /// Whether `person` has to do something because of `event`, by the one list of
    /// what waits.
    async fn makes_wait(&self, person: &Address, event: &Event) -> Result<bool> {
        let who = person.as_senator().cloned();
        let query = PendingQuery {
            who,
            ..Default::default()
        };
        let items = self.pending("ios", query).await?;
        Ok(items.iter().any(|p| p.seq == event.seq))
    }

    /// Who the thread at `root` waits for, unless that is the agents on it.
    pub(super) async fn waits(&self, root: &Event) -> Result<Option<WaitsOn>> {
        let waits = self.task(root).await?.waits();
        Ok(waits.filter(|on| *on != WaitsOn::Agents))
    }
}

/// What an inbox of a person shows of `event`.
fn told(event: &Event) -> Vec<&'static str> {
    let told = |who: &&str| attention(event, &name(who)).is_some();
    PEOPLE.into_iter().filter(told).collect()
}

/// Whoever writes, whatever they write and wherever a person can be named: that
/// person learns nothing of it and nothing waits for them, unless they are the
/// Speaker and right above. The one right above is asked instead.
#[tokio::test]
async fn only_the_speaker_makes_a_person_wait() {
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        every_way_to_name_a_person(&w, None).await
    })
    .await;
}

#[tokio::test]
async fn a_person_who_is_speaker_is_asked_by_those_right_below() {
    on_both(async |log| {
        let w = World::staffed(log, "alice").await?;
        every_way_to_name_a_person(&w, Some("alice")).await
    })
    .await;
}

async fn every_way_to_name_a_person(w: &World, speaker: Option<&str>) -> Result {
    for (from, above) in BELOW {
        for person in PEOPLE {
            let stays = above == "speaker" && speaker == Some(person);
            let (person, above) = (senator(person), address(above));
            let expected = if stays { &person } else { &above };
            let what = |what: &dyn std::fmt::Debug| format!("{from} names {person} in {what:?}");
            messages(w, from, &person, expected, &what).await?;
            if !NO_AGENTS.contains(&from) {
                statuses(w, from, &person, expected, &what).await?;
            }
        }
    }
    Ok(())
}

type What<'a> = dyn Fn(&dyn std::fmt::Debug) -> String + 'a;

async fn messages(
    w: &World,
    from: &str,
    person: &Address,
    expected: &Address,
    what: &What<'_>,
) -> Result {
    let kinds = [
        Kind::Question,
        Kind::Request,
        Kind::Note,
        Kind::Chat,
        Kind::Answer,
    ];
    let stays = expected == person;
    for kind in kinds {
        for in_thread in [false, true] {
            // Only the server writes a chat, a service sends work by its policy,
            // and a bot asks questions.
            let refused = kind == Kind::Chat && from != "committee"
                || kind == Kind::Request && from == "senator::ci"
                || kind != Kind::Question && from == "guest::im/helper";
            if refused || kind == Kind::Answer && !in_thread {
                continue;
            }
            let what = what(&(&kind, in_thread));
            let mut event = by(from, kind.clone()).to(person.clone());
            if in_thread {
                event.thread = Some(w.asked(from).await?.seq);
            }
            let stored = w.write(event).await.map_err(|e| format!("{what}: {e}"))?;
            // A chair is handed a new request itself.
            let to = match expected {
                Address::Chair if kind == Kind::Request && !in_thread => senator("lead"),
                expected => expected.clone(),
            };
            assert_eq!(stored.to, [to], "{what}");
            let wrote = Redirected::of(&stored).map(|was| was.to);
            assert_eq!(wrote, (!stays).then(|| vec![person.clone()]), "{what}");
            if !stays {
                assert_eq!(told(&stored), [""; 0], "{what}");
            }
            let asks = matches!(kind, Kind::Question | Kind::Request);
            let waits = w.makes_wait(person, &stored).await?;
            assert_eq!(waits, stays && asks, "{what}");
        }
    }
    Ok(())
}

async fn statuses(
    w: &World,
    from: &str,
    person: &Address,
    expected: &Address,
    what: &What<'_>,
) -> Result {
    use StatusState::{Processing, Suspended};
    let who = person.as_senator().unwrap().name().clone();
    let stays = expected == person;
    let owner = expected.clone();
    let decides = if stays {
        WaitsOn::Person
    } else {
        WaitsOn::Decision { owner }
    };
    let owner = expected.clone();
    let accepts = WaitsOn::Acceptance { owner };
    let escalated = says(Suspended, |s| s.escalated_to = Some(who.clone()));
    let next = says(Processing, |s| s.next_owner = Some(person.clone()));
    let delivered = says(Processing, |s| {
        s.next_owner = Some(person.clone());
        s.awaiting_acceptance = true;
    });
    let cases = [
        ("escalated_to", escalated, Some(decides)),
        ("next_owner", next, None),
        ("acceptance", delivered, Some(accepts)),
    ];
    for (field, status, waits) in cases {
        let what = what(&field);
        let root = w.asked(from).await?;
        let stored = w.write(report(from, root.seq, &status)).await;
        let stored = stored.map_err(|e| format!("{what}: {e}"))?;
        assert_eq!(w.waits(&root).await?, waits, "{what}");
        let task = w.task(&root).await?;
        let owner = status.next_owner.is_some().then(|| expected.clone());
        assert_eq!(task.next_owner, owner, "{what}");
        let was = Redirected::of(&stored).map(|was| (was.escalated_to, was.next_owner));
        let wrote = (status.escalated_to, status.next_owner);
        assert_eq!(was, (!stays).then_some(wrote), "{what}");
        if !stays {
            let asked = field == "escalated_to";
            assert_eq!(stored.to.contains(expected), asked, "{what}");
            assert_eq!(told(&stored), [""; 0], "{what}");
            assert!(task.waits_on_person(&who, Seq::ZERO).is_none(), "{what}");
        }
        let decides = stays && waits.is_some();
        assert_eq!(w.makes_wait(person, &stored).await?, decides, "{what}");
    }

    // It says only that it waits. That would be for a person whom nobody tells.
    let root = w.asked(from).await?;
    let paused = report(from, root.seq, &StatusPayload::new(Suspended));
    let paused = w.write(paused).await?;
    let above = BELOW.iter().find(|(who, _)| *who == from).unwrap().1;
    let owner = address(above);
    let waits = Some(WaitsOn::Decision { owner });
    assert_eq!(w.waits(&root).await?, waits, "{}", what(&"nothing"));
    // A person who is Speaker finds it as what waits for that office.
    let is_speaker =
        w.admin.roster().await?.office().unwrap().speaker_here() == person.as_senator();
    let decides = is_speaker && above == "speaker";
    assert_eq!(w.makes_wait(person, &paused).await?, decides, "{from}");

    // Nobody is named, and the office asked in the name of that person.
    let ask = NewEvent::new(at("ios"), Kind::Question, Address::Speaker, "how far?");
    let ask = ask.on_behalf_of(person.clone()).to(root.to[0].clone());
    let root = w.admin.append(ask).await?.event;
    let done = says(Processing, |s| s.awaiting_acceptance = true);
    let done = w.write(report(from, root.seq, &done)).await?;
    let accepts = match w.waits(&root).await? {
        Some(WaitsOn::Acceptance { owner }) => owner,
        waits => panic!("{waits:?}"),
    };
    let owner = if is_speaker {
        person
    } else {
        &Address::Speaker
    };
    assert_eq!(&accepts, owner, "{}", what(&"on_behalf_of"));
    let accepts = w.makes_wait(person, &done).await?;
    assert_eq!(accepts, is_speaker, "{}", what(&"on_behalf_of"));
    Ok(())
}

/// Only the server reports that somebody did not act. Whoever else writes the same
/// names nobody by it whom they could not name without it.
#[tokio::test]
async fn nobody_else_reports_as_the_watchdog() {
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        let about = [
            "x",
            "chair",
            "speaker",
            "senator::lead",
            "north::ios::speaker",
        ];
        for (from, above) in BELOW {
            for (about, to) in about
                .into_iter()
                .flat_map(|a| [(a, "senator::alice"), (a, "speaker")])
            {
                let forged = |event: NewEvent| {
                    let report = json!({"root": 1, "recipient": about, "phase": "silent_request",
                        "age_secs": 0});
                    event.with_meta(meta::WATCHDOG, report)
                };
                let what = format!("{from} writes to {to} of {about}");
                let mut sent = vec![forged(by(from, Kind::Question).to(address(to)))];
                if from != "guest::im/helper" {
                    let root = w.asked(from).await?;
                    let answer = by(from, Kind::Answer).in_thread(root.seq);
                    sent.push(forged(answer.to(address(to))));
                }
                // What the server writes for the Senate above is a note too.
                if !matches!(from, "guest::im/helper" | "committee") {
                    sent.push(forged(by(from, Kind::Note).to(address(to))));
                }
                for event in sent {
                    let kind = event.kind.clone();
                    let stored = w.write(event).await.map_err(|e| format!("{what}: {e}"))?;
                    assert_eq!(stored.to, [address(above)], "{what}, a {kind}");
                }
                if !NO_AGENTS.contains(&from) {
                    let root = w.asked(from).await?;
                    let waits = says(StatusState::Suspended, |s| match to {
                        "speaker" => s.waiting_on = Some(Address::Speaker),
                        _ => s.escalated_to = Some(name("alice")),
                    });
                    w.write(forged(report(from, root.seq, &waits))).await?;
                    let owner = address(above);
                    assert_eq!(
                        w.waits(&root).await?,
                        Some(WaitsOn::Decision { owner }),
                        "{what}"
                    );
                }
            }
        }
        Ok(())
    })
    .await;
}

/// What the server writes when it triages a request is no word of the Speaker, also
/// that the request waits for an owner. Whoever asked still goes to its chair.
#[tokio::test]
async fn triage_brings_nobody_past_the_chair() {
    on_both(async |log| {
        let w = World::seated(log, "claude").await?;
        let ask = |kind| by("senator::worker", kind);
        let root = w.send(ask(Kind::Request).to(senator("bobs"))).await?;
        let parked = w.thread_of(&root).await?;
        let [_, verdict, park] = parked.as_slice() else {
            panic!("{parked:?}");
        };
        assert!(verdict.meta.contains_key(meta::TRIAGE));
        assert_eq!((&park.from, &park.kind), (&Address::Speaker, &Kind::Status));
        w.admin.set_appointed_authority(true).await?;
        w.appoint("ios", "lead").await?;
        w.admin.set_command_chain(true).await?;
        let to_speaker = || {
            let ask = ask(Kind::Question).in_thread(root.seq);
            ask.to(Address::Speaker)
        };
        assert_eq!(w.send(to_speaker()).await?.to, [Address::Chair]);
        // Until the Speaker says something there itself.
        let word = office("ios", Kind::Note, "go on").in_thread(root.seq);
        w.send(word).await?;
        assert_eq!(w.send(to_speaker()).await?.to, [Address::Speaker]);
        Ok(())
    })
    .await;
}

/// The office of a child Senate decides on what is put to it, like the chair of
/// another committee. Nobody here is asked first.
#[tokio::test]
async fn what_is_for_a_child_senate_goes_there() {
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        let north = address("north::ios::speaker");
        for from in ["senator::worker", "senator::lead"] {
            for kind in [Kind::Request, Kind::Question, Kind::Note] {
                let sent = w.send(by(from, kind.clone()).to(north.clone())).await?;
                assert_eq!(sent.to, std::slice::from_ref(&north), "{from}: {kind}");
                assert_eq!(Redirected::of(&sent), None, "{from}: {kind}");
                assert!(!sent.meta.contains_key(meta::HANDOFF), "{from}: {kind}");
            }
        }
        for role in [DocketRole::Chair, DocketRole::Speaker] {
            assert_eq!(w.docket("ios", role).await?, []);
        }
        Ok(())
    })
    .await;
}

/// An executor asks its chair before the Speaker, by whatever name. Beside it
/// everybody can be asked.
#[tokio::test]
async fn a_question_goes_up_one_level_at_a_time() {
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        let ask = |from: &str, to: &[&str]| {
            let mut event = by(from, Kind::Question);
            event.to = to.iter().map(|to| address(to)).collect();
            event
        };
        let (claude, bob) = ("senator::claude", "senator::bob");
        let (lead, other) = ("senator::lead", "senator::other");
        for (from, to, stored) in [
            ("senator::worker", &["speaker"][..], &["chair"][..]),
            ("senator::worker", &[claude], &["chair"]),
            ("senator::worker", &[other], &[other]),
            ("senator::worker", &["senator::bobs"], &["senator::bobs"]),
            (
                "senator::worker",
                &["senator::codex-clerk"],
                &["senator::codex-clerk"],
            ),
            // Nobody is asked twice.
            ("senator::worker", &[bob, "speaker"], &["chair"]),
            ("senator::worker", &[bob, other], &[other, "chair"]),
            ("senator::worker", &[bob, lead], &[lead]),
            (lead, &[claude], &[claude]),
            (lead, &["speaker", bob], &["speaker"]),
            ("senator::codex-clerk", &["speaker"], &["speaker"]),
            ("senator::codex-clerk", &[lead], &[lead]),
        ] {
            let sent = w.send(ask(from, to)).await?;
            let expected: Vec<Address> = stored.iter().map(|to| address(to)).collect();
            assert_eq!(sent.to, expected, "{from} asks {to:?}");
            let wrote: Vec<Address> = to.iter().map(|to| address(to)).collect();
            let was = Redirected::of(&sent).map(|was| was.to);
            assert_eq!(was, (to != stored).then_some(wrote), "{from} asks {to:?}");
        }

        // The office finds it on its docket, with whom it was meant for.
        for (from, role) in [("worker", DocketRole::Chair), ("lead", DocketRole::Speaker)] {
            let sent = w.send(ask(&format!("senator::{from}"), &[bob])).await?;
            let items = w.docket("ios", role).await?;
            let item = items.iter().find(|item| item.event.seq == sent.seq);
            let meant = item.expect("on the docket").intended.clone();
            assert_eq!(meant, Some(format!("ios::{bob}").parse()?));
        }

        let root = w.asked("senator::worker").await?;
        for on in ["speaker", claude] {
            w.send(status("ios", "worker", root.seq, &waits_for(on)))
                .await?;
            let owner = Address::Chair;
            assert_eq!(w.waits(&root).await?, Some(WaitsOn::Decision { owner }));
        }
        // A wait for the chair is no use to the chair itself, nor without one.
        let root = w.asked(lead).await?;
        let speaker = || {
            Some(WaitsOn::Decision {
                owner: Address::Speaker,
            })
        };
        w.send(status("ios", "lead", root.seq, &waits_for("chair")))
            .await?;
        assert_eq!(w.waits(&root).await?, speaker());
        w.unseat("ios", "lead").await?;
        w.chaired("ios", "other").await?;
        let root = w.asked("senator::worker").await?;
        w.send(status("ios", "worker", root.seq, &waits_for("chair")))
            .await?;
        assert_eq!(w.waits(&root).await?, speaker());
        let told = w.send(ask("senator::worker", &["chair"])).await?;
        assert_eq!(
            told.to,
            [Address::Chair],
            "a message is for whoever sits there"
        );
        let asked = w.send(ask("senator::worker", &["speaker"])).await?;
        assert_eq!(asked.to, [Address::Speaker]);
        Ok(())
    })
    .await;
}

/// Whoever spoke in a thread themselves can be answered and asked there.
#[tokio::test]
async fn whoever_spoke_in_a_thread_is_answered_there() {
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        let alice = || senator("alice");
        let source = |simulated: bool| {
            let source = json!({"platform": "im", "group_id": "g", "simulated": simulated});
            Some(serde_json::from_value(source).unwrap())
        };
        let relayed = |simulated: bool| {
            let mut note = office("ios", Kind::Note, "in the chat").on_behalf_of(alice());
            note.source = source(simulated);
            note
        };
        let mut above = by("committee", Kind::Note).on_behalf_of(alice());
        above.source = source(false);
        let given = |mode| {
            let stamp = ExecutionAuthPayload {
                authorized_by: name("alice"),
                mode,
                note: None,
                target_event_id: None,
            };
            let given = office("ios", Kind::Note, "from the desk");
            given.with_meta(meta::EXECUTION_AUTH, stamp.value())
        };
        let mandate = ExecutionAuthMode::Joint { name: at("apps") };
        let mut unfinished = relayed(false);
        unfinished.kind = Kind::Answer;
        let desk = || office("ios", Kind::Note, "from the desk");
        let verdict = json!({"verdict": "agent"});
        let outcome = json!({"kind": "answered"});
        for (how, word, spoke) in [
            ("herself", by("senator::alice", Kind::Note), true),
            ("in a chat", relayed(false), true),
            ("in a chat above", above, true),
            (
                "at the desk",
                desk().with_meta(meta::DESK_PERSON, json!("alice")),
                true,
            ),
            ("by her approval", given(ExecutionAuthMode::Direct), true),
            ("under her mandate", given(mandate), false),
            ("somebody else", by("senator::bob", Kind::Note), false),
            ("in a simulated chat", relayed(true), false),
            ("the office for her", desk().on_behalf_of(alice()), false),
            (
                "not for good",
                unfinished.with_meta(meta::PROVISIONAL, json!(true)),
                false,
            ),
        ] {
            let root = w.asked("senator::worker").await?;
            w.admin.append(word.in_thread(root.seq)).await?;
            let answer = by("senator::worker", Kind::Answer).in_thread(root.seq);
            let answer = w.send(answer.to(alice())).await?;
            assert_eq!(answer.to == [alice()], spoke, "{how}: {answer:?}");
            let up = says(StatusState::Suspended, |s| {
                s.escalated_to = Some(name("alice"))
            });
            w.send(report("senator::worker", root.seq, &up)).await?;
            let waits = w.task(&root).await?.escalation.map(|e| e.to);
            assert_eq!(waits, spoke.then(|| name("alice")), "{how}");
        }

        // What the office only records in a thread is not said to anybody.
        for (how, word, spoke) in [
            ("the office", desk(), true),
            (
                "the Speaker by name",
                by("senator::claude", Kind::Note),
                true,
            ),
            ("a verdict", desk().with_meta(meta::TRIAGE, verdict), false),
            (
                "an outcome",
                desk().with_meta(meta::DESK_OUTCOME, outcome),
                false,
            ),
        ] {
            for speaker in [Address::Speaker, senator("claude")] {
                let root = w.asked("senator::worker").await?;
                let word = word.clone().with_id(EventId::new());
                w.admin.append(word.in_thread(root.seq)).await?;
                let answer = by("senator::worker", Kind::Answer).in_thread(root.seq);
                let answer = w.send(answer.to(speaker.clone())).await?;
                assert_eq!(answer.to == [speaker], spoke, "{how}: {answer:?}");
            }
        }

        // A wait that names nobody stays one for the person who takes part.
        let root = by("senator::alice", Kind::Question).to(senator("worker"));
        let root = w.send(root).await?;
        let pause = StatusPayload::new(StatusState::Suspended);
        w.send(report("senator::worker", root.seq, &pause)).await?;
        assert_eq!(w.waits(&root).await?, Some(WaitsOn::Person));
        // One in a thread that waits already changes nothing.
        let root = w.asked("senator::worker").await?;
        let other = status("ios", "worker", root.seq, &waits_for("senator::other"));
        w.send(other).await?;
        let paused = w.send(report("senator::worker", root.seq, &pause)).await?;
        assert_eq!(Redirected::of(&paused), None);
        let owner = senator("other");
        assert_eq!(w.waits(&root).await?, Some(WaitsOn::Decision { owner }));
        Ok(())
    })
    .await;
}

/// The Speaker's office asks whom it likes. Nobody waits for an answer in a
/// thread that is closed, whomever that names.
#[tokio::test]
async fn the_speaker_asks_any_person() {
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        let up = |state, to| says(state, |s| s.escalated_to = Some(name(to)));
        for person in PEOPLE {
            for ask in [
                office("ios", Kind::Question, "A or B?"),
                event("ios", Kind::Question, "claude", "A or B?"),
            ] {
                let ask = w.send(ask.to(senator(person))).await?;
                assert_eq!(
                    (&ask.to[..], told(&ask)),
                    (&[senator(person)][..], vec![person])
                );
            }
            let root = w.asked("senator::worker").await?;
            let parked = up(StatusState::Suspended, person);
            let parked = office("ios", Kind::Status, "").with_meta(meta::STATUS, parked.value());
            let parked = w.send(parked.in_thread(root.seq)).await?;
            assert_eq!(
                (Redirected::of(&parked), told(&parked)),
                (None, vec![person])
            );
            assert_eq!(w.waits(&root).await?, Some(WaitsOn::Person));
            // The agent says that it waits. That is for the same person.
            let paused = StatusPayload::new(StatusState::Suspended);
            let paused = report("senator::worker", root.seq, &paused);
            assert_eq!(Redirected::of(&w.send(paused).await?), None);
            assert_eq!(w.waits(&root).await?, Some(WaitsOn::Person));

            let done = up(StatusState::Archived, person);
            let done = w.send(report("senator::worker", root.seq, &done)).await?;
            assert_eq!((Redirected::of(&done), told(&done)), (None, vec![]));
        }
        // Only a person can be escalated to.
        let root = w.asked("senator::worker").await?;
        let up = up(StatusState::Suspended, "other");
        w.send(report("senator::worker", root.seq, &up)).await?;
        let owner = Address::Chair;
        assert_eq!(w.waits(&root).await?, Some(WaitsOn::Decision { owner }));
        Ok(())
    })
    .await;
}

/// What is said to a person in whose name somebody asked is for that one.
#[tokio::test]
async fn an_answer_for_somebody_goes_to_whoever_asked_in_their_name() {
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        let bob = || senator("bob");
        let answer = |root: &Event| {
            let answer = by("senator::worker", Kind::Answer).in_thread(root.seq);
            answer.to(bob())
        };
        let ask = office("ios", Kind::Question, "how far?").on_behalf_of(bob());
        let root = w.send(ask.to(senator("worker"))).await?;
        assert_eq!(w.send(answer(&root)).await?.to, [Address::Speaker]);

        let secretary = serde_json::from_value(json!({"secretaries": ["bobs"]}))?;
        let set = ReplaceSecretaries(seat("bob"), secretary);
        w.call("bob", set).await?;
        let root = w.asked("senator::worker").await?;
        let word = by("senator::bobs", Kind::Answer).on_behalf_of(bob());
        w.send(word.in_thread(root.seq).to(senator("worker")))
            .await?;
        assert_eq!(w.send(answer(&root)).await?.to, [senator("bobs")]);
        // It can decide nothing for the agent of somebody else.
        let up = says(StatusState::Suspended, |s| {
            s.escalated_to = Some(name("bob"))
        });
        w.send(report("senator::worker", root.seq, &up)).await?;
        let owner = Address::Chair;
        assert_eq!(w.waits(&root).await?, Some(WaitsOn::Decision { owner }));
        // Who is gone gets nothing, and nobody answers itself.
        let by_bobs = by("senator::bobs", Kind::Note).in_thread(root.seq);
        assert_eq!(w.send(by_bobs.to(bob())).await?.to, [Address::Chair]);
        w.unseat("ios", "bobs").await?;
        assert_eq!(w.send(answer(&root)).await?.to, [Address::Chair]);
        Ok(())
    })
    .await;
}

fn assign(from: &str, root: &Event, to: &str) -> NewEvent {
    let to = format!("ios::senator::{to}").parse().unwrap();
    let event = event("ios", Kind::Status, from, "").in_thread(root.seq);
    let assign = json!(ThreadOperation::Assign { to });
    event.with_meta(ThreadOperation::META_KEY, assign)
}

/// A thread is the work of an agent. Handed to a person, it goes back to the
/// agent that decides.
#[tokio::test]
async fn a_thread_that_an_agent_assigns_to_a_person_goes_to_whoever_decides() {
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        for (from, decides) in [("worker", "lead"), ("lead", "claude")] {
            let root = w.asked(&format!("senator::{from}")).await?;
            let sent = w.send(assign(from, &root, "bob")).await?;
            assert_eq!(sent.to, [senator(decides)]);
            assert_eq!(sent.meta[meta::THREAD_ASSIGNEE], json!(senator(decides)));
            let was = Redirected::of(&sent).unwrap();
            assert_eq!(was.next_owner, Some(senator("bob")));
            let task = w.task(&root).await?;
            assert_eq!(task.agents, [seat(decides)]);
            assert_eq!(task.next_owner, Some(senator(decides)));
        }
        let root = w.asked("senator::worker").await?;
        let sent = w.send(assign("worker", &root, "other")).await?;
        assert_eq!(sent.to, [senator("other")]);
        let sent = w.send(assign("alice", &root, "bob")).await?;
        assert_eq!(sent.to, [senator("bob")], "a person may");
        // Nobody who decides has a seat there.
        w.unseat("ios", "claude").await?;
        let root = w.asked("senator::lead").await?;
        let refused = w.send(assign("lead", &root, "bob")).await.unwrap_err();
        assert_eq!(refused.status(), 400, "{refused}");
        assert!(refused.message().contains("`speaker` decides"), "{refused}");
        assert_eq!(w.thread_of(&root).await?.len(), 1);
        // Bob takes part there.
        w.send(by("senator::bob", Kind::Note).in_thread(root.seq))
            .await?;
        let sent = w.send(assign("lead", &root, "bob")).await?;
        assert_eq!(sent.to, [senator("bob")]);
        Ok(())
    })
    .await;
}

/// Where nobody above can read it, a person is asked directly.
#[tokio::test]
async fn a_person_is_asked_where_nobody_above_can_read_it() {
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        let hide = SetCommitteeVisibility {
            private: true,
            members: None,
            id: EventId::new(),
        };
        w.call("bob", SetVisibility(at("vault"), hide)).await?;
        w.join("vault", "bobs").await?;
        let note = event("vault", Kind::Note, "bobs", "A or B?").to(senator("bob"));
        let note = w.send(note).await?;
        assert_eq!(
            (&note.to[..], told(&note)),
            (&[senator("bob")][..], vec!["bob"])
        );
        Ok(())
    })
    .await;
}

/// The Speaker can be an agent of the Senate above: what is for it is brought
/// there from its desk.
#[tokio::test]
async fn an_agent_of_the_senate_above_is_asked_at_its_desk() {
    on_both(async |log| {
        let w = World::commanded(log, "/acme::senator::boss", None).await?;
        for kind in [Kind::Question, Kind::Request, Kind::Note] {
            let sent = w
                .send(by("senator::worker", kind).to(senator("alice")))
                .await?;
            assert_eq!(
                (&sent.to[..], told(&sent)),
                (&[Address::Speaker][..], vec![])
            );
        }
        let root = w.asked("senator::worker").await?;
        let up = says(StatusState::Suspended, |s| {
            s.escalated_to = Some(name("alice"))
        });
        w.send(report("senator::worker", root.seq, &up)).await?;
        let owner = Address::Speaker;
        assert_eq!(w.waits(&root).await?, Some(WaitsOn::Decision { owner }));
        Ok(())
    })
    .await;
}

/// A repeat gets the first answer, whoever decides by then, and also when
/// nothing but the log knows that it is one.
#[tokio::test]
async fn a_repeat_of_what_went_to_somebody_else_gets_the_first_answer() {
    on_both(async |log| {
        let w = World::staffed(log.clone(), "claude").await?;
        let (root, paused) = (w.asked("senator::worker"), w.asked("senator::worker"));
        let (root, paused) = (root.await?.seq, paused.await?.seq);
        let bob = || senator("bob");
        let up = says(StatusState::Suspended, |s| {
            s.escalated_to = Some(name("bob"))
        });
        let next = says(StatusState::Processing, |s| s.next_owner = Some(bob()));
        let worker = "senator::worker";
        let sent = [
            by(worker, Kind::Note).to(bob()),
            report(worker, root, &up).to(bob()),
            report(worker, paused, &StatusPayload::new(StatusState::Suspended)),
            report(worker, paused, &next),
        ];
        let mut first = Vec::new();
        for event in &sent {
            let stored = w.send(event.clone()).await?;
            assert!(Redirected::of(&stored).is_some(), "{stored:?}");
            first.push(stored);
        }
        let above = by("committee", Kind::Question).to(bob());
        let brought = w.write(above.clone()).await?;
        assert_eq!(brought.to, [Address::Speaker]);

        w.unseat("ios", "lead").await?;
        w.appoint("ios", "next").await?;
        for is_bound in [true, false] {
            for on in [true, false] {
                w.admin.set_command_chain(on).await?;
                for (event, first) in sent.iter().zip(&first) {
                    assert_eq!(&w.send(event.clone()).await?, first);
                    let mut other = event.clone();
                    other.to = vec![senator("codex-clerk")];
                    assert_eq!(w.send(other).await.unwrap_err().status(), 409);
                }
                assert_eq!(w.write(above.clone()).await?, brought);
            }
            let other = says(StatusState::Suspended, |s| {
                s.escalated_to = Some(name("alice"));
            });
            let other = report(worker, root, &other).to(bob());
            let other = other.with_id(sent[1].id.clone());
            assert_eq!(w.send(other).await.unwrap_err().status(), 409);
            for event in sent.iter().filter(|_| is_bound) {
                let key = format!("append-receipt:ios:{}", event.id);
                log.put_registry(&key, None).await?;
            }
        }
        Ok(())
    })
    .await;
}

/// A request that no rule had judged when the chain was switched on waits for
/// whoever decides now.
#[tokio::test]
async fn an_older_request_waits_for_whoever_decides_now() {
    on_both(async |log| {
        let w = World::staffed(log.clone(), "claude").await?;
        w.host.runtime.shutdown().await?;
        let ask = |from: &str| event("ios", Kind::Request, from, "build it").to(senator("bobs"));
        let mut roots = Vec::new();
        for (from, waits) in [("worker", "chair"), ("lead", "speaker")] {
            let owner = address(waits);
            let waits = WaitsOn::Decision { owner };
            roots.push((log.append(ask(from)).await?.event, waits));
        }
        roots.push((log.append(ask("alice")).await?.event, WaitsOn::Person));
        let w = World::open(log.clone(), "claude").await?;
        for (root, waits) in roots {
            w.admin.triage_deterministic_root(&root).await?;
            assert_eq!(w.waits(&root).await?, Some(waits), "{root:?}");
        }
        Ok(())
    })
    .await;
}

/// The office sends the invitations, but it is the convener who asks.
#[tokio::test]
async fn an_agent_invites_a_person_to_a_conference_by_whoever_is_above() {
    on_both(async |log| {
        let w = World::staffed(log.clone(), "claude").await?;
        let who = |who: &str| {
            w.host.managed[&name(who)]
                .identify(&w.host.requests)
                .unwrap()
        };
        let ctx = || w.host.requests.clone();
        for (convener, stored) in [
            ("worker", Address::Chair),
            ("lead", Address::Speaker),
            ("alice", senator("bob")),
        ] {
            let seats = [json!({"target": format!("ios::{}", senator("bob"))})];
            let create = serde_json::from_value(json!({"topic": "plan", "seats": seats,
                "from": senator(convener), "origin": "ios"}))?;
            let head = log.head(&at("ios")).await?;
            let key = ConferenceCreateKey::new(convener)?;
            let made = conference::create_by_key(ctx(), who("alice"), None, key, create);
            let room = Box::pin(made).await?.summary.id.to_string();
            Box::pin(conference::start(ctx(), who("alice"), Ok(room))).await?;
            let sent = log.read(&at("ios"), head, 100).await?;
            let invites = sent
                .iter()
                .filter(|e| e.meta.contains_key(meta::CONFERENCE_INVITE));
            let to: Vec<_> = invites.flat_map(|invite| invite.to.clone()).collect();
            assert_eq!(to, [stored], "{convener}");
        }
        Ok(())
    })
    .await;
}

/// Between committees an agent writes to the other chair itself, under a mandate
/// or without one, unless that is a person.
#[tokio::test]
async fn a_person_who_chairs_another_committee_is_asked_by_the_speaker() {
    on_both(async |log| {
        let w = World::staffed(log.clone(), "claude").await?;
        let ask = |from: &str| {
            let ask = event("ios", Kind::Question, from, "A or B?");
            ask.with_meta(meta::INTENDED, json!("web::chair"))
        };
        for way in [meta::CHAIR_DISCUSSION, meta::JOINT] {
            if way == meta::JOINT {
                let local = w.host.local.as_ref().unwrap();
                let local = local.identify(&w.host.requests).unwrap();
                let mandate = serde_json::from_value(json!({"name": "apps",
                    "committees": ["ios", "web"], "participants": "all"}))?;
                mandates::open(w.host.requests.clone(), local, mandate).await?;
            }
            w.admin.set_command_chain(true).await?;
            w.chaired("web", "web-lead").await?;
            assert!(w.send(ask("lead")).await?.meta.contains_key(way));
            w.chaired("web", "bob").await?;
            let head = log.head(&at("web")).await?;
            for (from, to) in [("lead", Address::Speaker), ("worker", Address::Chair)] {
                let sent = w.send(ask(from)).await?;
                assert_eq!((&sent.to[..], sent.meta.get(way)), (&[to][..], None));
            }
            assert_eq!(log.head(&at("web")).await?, head);
            w.admin.set_command_chain(false).await?;
            let begun = w.send(ask("lead")).await?;
            assert!(begun.meta.contains_key(way));
            // What began without the chain goes on between the two.
            if way == meta::CHAIR_DISCUSSION {
                w.admin.set_command_chain(true).await?;
                w.send(by("senator::lead", Kind::Note).in_thread(begun.seq))
                    .await?;
                let there = log.read(&at("web"), head, 100).await?;
                assert_eq!(there.last().unwrap().to, [senator("bob")]);
            }
        }
        Ok(())
    })
    .await;
}

/// A terminal that waits for a permission is a question too. It is on the docket
/// of the one right above until somebody attended to it.
#[tokio::test]
async fn a_terminal_prompt_is_for_the_one_right_above() {
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        for from in ["senator::worker", "senator::lead"] {
            let role = || match from {
                "senator::worker" => DocketRole::Chair,
                _ => DocketRole::Speaker,
            };
            let root = w.asked(from).await?;
            let prompt = by(from, Kind::Question).with_meta(meta::HOSTED_APPROVAL, json!(true));
            let prompt = prompt.to(senator("alice"));
            let wait = json!({"thread": root.seq, "label": "Bash"});
            let inside = prompt.clone().with_id(EventId::new()).in_thread(root.seq);
            let inside = w.send(inside.with_meta(meta::APPROVAL_WAIT, wait)).await?;
            let alone = w.send(prompt).await?;
            for notice in [&inside, &alone] {
                assert_eq!(told(notice), [""; 0]);
                assert!(w.is_on_docket(role(), notice).await?, "{notice:?}");
            }
            let done = StatusPayload::new(StatusState::Archived);
            let done = report(from, alone.seq, &done);
            w.send(done.with_meta(meta::HOSTED_APPROVAL, json!(alone.id)))
                .await?;
            assert!(!w.is_on_docket(role(), &alone).await?);
        }
        Ok(())
    })
    .await;
}

/// Without the chain everybody is told and asked as written.
#[tokio::test]
async fn without_the_chain_everybody_is_named_as_written() {
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        w.admin.set_command_chain(false).await?;
        for (from, _) in BELOW {
            let to = || senator("bob");
            let note = w.write(by(from, Kind::Question).to(to())).await?;
            assert_eq!((&note.to[..], told(&note)), (&[to()][..], vec!["bob"]));
            assert_eq!(Redirected::of(&note), None);
            if NO_AGENTS.contains(&from) {
                continue;
            }
            let root = w.asked(from).await?;
            let up = says(StatusState::Suspended, |s| {
                s.escalated_to = Some(name("bob"))
            });
            w.write(report(from, root.seq, &up)).await?;
            assert_eq!(w.waits(&root).await?, Some(WaitsOn::Person));
        }
        Ok(())
    })
    .await;
}
