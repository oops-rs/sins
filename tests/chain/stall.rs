//! Who learns that somebody did not act: the one right above them.
use chrono::{DateTime, Duration, Utc};
use sins::{
    PendingReason,
    api::SetCommitteeVisibility,
    attention,
    engine::{
        WatchdogConfig,
        procedure::{ReplaceSecretaries, SetVisibility},
    },
    task::{WatchdogPayload, WatchdogPhase},
};

use super::{ask::*, pending::Row, *};

impl World {
    /// What the watchdog reports `after` this long from now, and to whom.
    async fn watch(&self, after: Duration) -> Result<Vec<Event>> {
        self.watch_at(Utc::now() + after).await
    }

    async fn watch_at(&self, now: DateTime<Utc>) -> Result<Vec<Event>> {
        let config = WatchdogConfig::default();
        let report = self.admin.run_watchdog(&config, now).await?;
        assert!(report.errors.is_empty(), "{report:?}");
        let mut notes = Vec::new();
        for note in report.emitted {
            let note = self.log.get(&note.committee, note.seq).await?;
            notes.push(note.expect("the note"));
        }
        Ok(notes)
    }

    /// `agent` stops for now, wherever it has a seat. The ID of a note has the
    /// millisecond of what it tells: here a day passes in less than one.
    async fn leaves(&self, agent: &str) -> Result {
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        let (_, person, committees) = AGENTS.iter().find(|(a, ..)| *a == agent).unwrap();
        for committee in *committees {
            let beat = json!({"agent": agent, "sessions": 0, "cursor": 0, "left": true,
                "paused": true});
            let beat = SendHeartbeat(at(committee), serde_json::from_value(beat)?);
            self.call(person, beat).await?;
        }
        Ok(())
    }
}

/// The thread, who did not act and how, and who is told.
fn reported(notes: &[Event]) -> Vec<(Option<Seq>, String, WatchdogPhase, Vec<Address>)> {
    let reported = |note: &Event| {
        let report = WatchdogPayload::of(note).unwrap();
        assert_eq!(report.root, note.thread.unwrap_or(Seq::ZERO));
        (note.thread, report.recipient, report.phase, note.to.clone())
    };
    notes.iter().map(reported).collect()
}

/// Whoever is right above the one that did not act is told, and a person only
/// about a thread it takes part in.
#[tokio::test]
async fn a_stall_is_reported_to_the_one_right_above() {
    use WatchdogPhase::{SilentRequest, StaleAcceptance};
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        let ask = |from: &str, to: &str| {
            let ask = by(from, Kind::Request);
            ask.to(address(to))
        };
        let (worker, lead) = ("senator::worker", "senator::lead");
        let told = |to: &[&str]| to.iter().map(|to| address(to)).collect::<Vec<_>>();
        let mut expected = Vec::new();
        for (from, to, stalled, tells) in [
            (lead, worker, worker, &["chair"][..]),
            ("senator::claude", lead, lead, &["chair", "speaker"]),
            // It waits for the chair to take it on.
            (worker, "senator::other", lead, &["chair", "speaker"]),
            // She asked for it herself.
            (
                "senator::alice",
                worker,
                worker,
                &["chair", "senator::alice"],
            ),
        ] {
            let root = w.send(ask(from, to)).await?;
            expected.push((root.seq, SilentRequest, stalled, told(tells)));
            if !tells.contains(&"speaker") {
                // By the second look the chair did nothing about that either.
                let tells = told(&["chair", "speaker"]);
                expected.push((root.seq, SilentRequest, "chair", tells));
            }
        }
        let minutes = w.watch(Duration::minutes(31)).await?;

        // Delivered work waits to be accepted.
        let mut deliver = async |root: NewEvent, owner, tells: &[&str]| -> Result {
            let root = w.send(root).await?;
            let done = says(StatusState::Active, |s| s.awaiting_acceptance = true);
            w.send(report(worker, root.seq, &done)).await?;
            let accepts = Some(WaitsOn::Acceptance {
                owner: address(owner),
            });
            assert_eq!(w.waits(&root).await?, accepts);
            expected.push((root.seq, StaleAcceptance, owner, told(tells)));
            Ok(())
        };
        deliver(ask(lead, worker), lead, &["chair", lead, "speaker"]).await?;
        let asked = by("senator::alice", Kind::Question).to(senator("worker"));
        deliver(asked, "senator::alice", &["chair", "senator::alice"]).await?;
        let asked = office("ios", Kind::Question, "how far?").on_behalf_of(senator("bob"));
        deliver(
            asked.to(senator("worker")),
            "speaker",
            &["chair", "speaker"],
        )
        .await?;
        let days = w.watch(Duration::days(2)).await?;

        let mut reported = Vec::new();
        for note in minutes.iter().chain(&days) {
            let report = WatchdogPayload::of(note).unwrap();
            reported.push((report.root, report.phase, report.recipient, note.to.clone()));
        }
        reported.sort_by_key(|(root, ..)| *root);
        let expected = expected.into_iter();
        let expected = expected.map(|(root, phase, who, to)| (root, phase, who.to_owned(), to));
        assert_eq!(reported, expected.collect::<Vec<_>>());
        assert_eq!(w.watch(Duration::days(2)).await?.len(), 0);
        Ok(())
    })
    .await;
}

/// What waits for a chair that does nothing about it is reported to the Speaker,
/// once, and stays with the chair until one of them deals with it.
#[tokio::test]
async fn what_a_chair_leaves_is_reported_to_the_speaker() {
    use WatchdogPhase::{OrphanedRecipient, SilentRequest};
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        let _worker = w.there("ios", "worker").await?;
        let chair = w.there("ios", "lead").await?;
        let worker = "senator::worker";
        let asked = w.put(worker, Kind::Question, "chair").await?;
        let given = w.put("senator::alice", Kind::Question, worker).await?;
        let wait = status("ios", "worker", given.seq, &waits_for("chair"));
        w.send(wait).await?;
        let proposal = json!({"v": 1, "title": "Two spaces", "resolution": "r",
            "effect": {"kind": "decision"}});
        let proposal = event("ios", Kind::Note, "worker", "please").with_meta("proposal", proposal);
        let proposal = w.send(proposal).await?;
        assert_eq!(w.watch(Duration::minutes(29)).await?, []);

        let told = |root: &Event, phase| {
            let to = vec![Address::Chair, Address::Speaker];
            (Some(root.seq), "chair".to_owned(), phase, to)
        };
        let notes = w.watch(Duration::minutes(31)).await?;
        let all = [&asked, &given, &proposal];
        let expected = all.map(|root| told(root, SilentRequest));
        assert_eq!(reported(&notes), expected);
        assert!(notes[2].body.contains("Two spaces"), "{}", notes[2].body);
        assert!(notes[2].body.contains("senator::lead"), "{}", notes[2].body);
        let waits = |root: &Event, on: &str| {
            use PendingReason::{Answer, Decision};
            let is_question = root.seq == asked.seq && on == "chair";
            let reason = if is_question { Answer } else { Decision };
            (root.seq, on.to_owned(), reason, vec![])
        };
        let on = |on: &'static str| all.map(|root| waits(root, on));
        assert_eq!(w.waiting(Some("lead")).await?, on("chair"));
        assert_eq!(w.waiting(Some("claude")).await?, on("speaker"));
        assert_eq!(w.watch(Duration::days(2)).await?, []);

        // The chair acts after all, or the Speaker does for it.
        let answer = |from: &str, root: &Event| by(from, Kind::Answer).in_thread(root.seq);
        w.send(answer("senator::lead", &asked).to(address(worker)))
            .await?;
        w.send(office("ios", Kind::Answer, "B").in_thread(given.seq))
            .await?;
        let rows = w.waiting(None).await?;
        let rows: Vec<_> = rows.into_iter().filter(|row| row.1 != worker).collect();
        assert_eq!(rows, [on("chair")[2].clone(), on("speaker")[2].clone()]);

        // It is there for two minutes less than it takes.
        let asked = w.put(worker, Kind::Question, "chair").await?;
        drop(chair);
        w.leaves("lead").await?;
        assert_eq!(w.watch(Duration::seconds(110)).await?, []);
        let notes = w.watch(Duration::seconds(130)).await?;
        assert_eq!(reported(&notes), [told(&asked, OrphanedRecipient)]);
        assert_eq!(w.watch(Duration::days(2)).await?, []);
        // What comes in later counts from then.
        let pause = std::time::Duration::from_millis(5);
        tokio::time::sleep(pause).await;
        let late = w.put(worker, Kind::Question, "chair").await?;
        let grace = Duration::minutes(2);
        let early = late.ts + grace - Duration::milliseconds(1);
        assert_eq!(w.watch_at(early).await?, []);
        let notes = w.watch_at(late.ts + grace).await?;
        assert_eq!(reported(&notes), [told(&late, OrphanedRecipient)]);

        // The next chair has as long as the first.
        tokio::time::sleep(pause).await;
        w.appoint("ios", "next").await?;
        let term = w.log.head(&at("ios")).await?;
        let since = w.log.get(&at("ios"), term).await?.unwrap().ts;
        let silent = Duration::minutes(30);
        let early = since + silent - Duration::milliseconds(1);
        assert_eq!(w.watch_at(early).await?, []);
        let notes = w.watch_at(since + silent).await?;
        let expected = [&proposal, &asked, &late].map(|root| told(root, SilentRequest));
        assert_eq!(reported(&notes), expected);
        Ok(())
    })
    .await;
}

/// The Speaker sees the prompt of a terminal itself while the chair is away.
#[tokio::test]
async fn a_prompt_is_reported_only_of_a_chair_that_is_there() {
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        let prompt = by("senator::worker", Kind::Question).to(senator("alice"));
        let prompt = prompt.with_meta(meta::HOSTED_APPROVAL, json!(true));
        let prompt = w.send(prompt).await?;
        let day = Duration::days(1);
        let waits = |on: &str, instead_of| {
            let decides = PendingReason::Decision;
            (prompt.seq, on.to_owned(), decides, instead_of)
        };
        let chair = waits("chair", vec![]);
        let speaker = waits("speaker", vec!["chair".to_owned()]);
        assert_eq!(w.waiting(None).await?, [speaker, chair.clone()]);
        assert_eq!(w.watch(day).await?, []);

        let _chair = w.there("ios", "lead").await?;
        assert_eq!(w.waiting(None).await?, [chair]);
        let to = vec![Address::Chair, Address::Speaker];
        let phase = WatchdogPhase::SilentRequest;
        let left = (Some(prompt.seq), "chair".to_owned(), phase, to);
        assert_eq!(reported(&w.watch(day).await?), [left]);
        Ok(())
    })
    .await;
}

/// Nothing is reported of a chair that has the Speaker for a chair or is a person,
/// nor of what it does for somebody else, nor without the chain.
#[tokio::test]
async fn only_what_was_put_to_an_agent_in_the_chair_is_reported() {
    on_both(async |log| {
        let w = World::commanded(log, "claude", Some("lead")).await?;
        let _lead = w.there("ios", "lead").await?;
        let worker = "senator::worker";
        let away = w.put("senator::alice", Kind::Question, worker).await?;
        let covers = (away.seq, "chair".to_owned());
        let on = |rows: Vec<Row>| {
            rows.into_iter()
                .map(|row| (row.0, row.1))
                .collect::<Vec<_>>()
        };
        assert!(on(w.waiting(Some("lead")).await?).contains(&covers));
        let days = Duration::days(2);
        assert_eq!(w.watch(days).await?, []);
        w.send(by(worker, Kind::Answer).in_thread(away.seq)).await?;

        w.unseat("ios", "lead").await?;
        for chair in ["claude", "bob"] {
            w.chaired("ios", chair).await?;
            let asked = w.put("senator::alice", Kind::Question, "chair").await?;
            assert!(on(w.waiting(None).await?).contains(&(asked.seq, "chair".to_owned())));
            assert_eq!(w.watch(days).await?, [], "{chair} chairs");
        }
        w.chaired("ios", "next").await?;
        w.admin.set_command_chain(false).await?;
        let ask = || by(worker, Kind::Question).in_thread(away.seq);
        w.send(ask().to(Address::Chair)).await?;
        assert_eq!(w.watch(days).await?, []);
        // What was put to it before is not taken up when the chain is on again.
        w.admin.set_command_chain(true).await?;
        assert_eq!(w.watch(days).await?, []);
        let asked = w.put("senator::alice", Kind::Question, "chair").await?;
        w.send(ask().to(Address::Chair)).await?;
        let notes = w.watch(days).await?;
        let threads: Vec<_> = notes.iter().filter_map(|note| note.thread).collect();
        assert_eq!(threads, [asked.seq, away.seq]);
        Ok(())
    })
    .await;
}

/// What waits for a Speaker that is away stays where it is. Whoever runs the
/// Speaker learns that once, whatever comes in and wherever.
#[tokio::test]
async fn a_person_is_told_once_that_the_speaker_is_away() {
    on_both(async |log| {
        let w = World::staffed(log.clone(), "claude").await?;
        let lead = "senator::lead";
        let day = Duration::days(1);
        w.leaves("claude").await?;
        assert_eq!(w.watch(day).await?, [], "nothing waits for it");

        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let asked = w.put(lead, Kind::Question, "speaker").await?;
        let due = asked.ts + Duration::minutes(2);
        let early = due - Duration::milliseconds(1);
        assert_eq!(w.watch_at(early).await?, []);
        let notes = w.watch_at(due).await?;
        let expected = || {
            let phase = WatchdogPhase::OrphanedRecipient;
            [(
                None,
                "senator::claude".to_owned(),
                phase,
                vec![senator("alice")],
            )]
        };
        assert_eq!(reported(&notes), expected());
        let note = &notes[0];
        assert_eq!(note.committee, at("office"));
        assert!(note.body.contains("claude") && note.body.contains("`ios`"));
        assert!(attention(note, &name("alice")).is_some());
        assert_eq!(
            w.log.head(&at("office")).await?,
            note.seq,
            "and nothing else"
        );
        // She has nothing to do about the question itself.
        assert_eq!(w.waiting(Some("alice")).await?, []);
        let waits = (
            asked.seq,
            "speaker".to_owned(),
            PendingReason::Answer,
            vec![],
        );
        assert_eq!(w.waiting(None).await?, [waits]);

        w.put(lead, Kind::Question, "speaker").await?;
        let web = event("web", Kind::Question, "web-lead", "A or B?").to(Address::Speaker);
        w.send(web).await?;
        assert_eq!(w.watch(day).await?, [], "more of it");
        let w = w.restart("claude").await?;
        assert_eq!(w.watch(day).await?, [], "after a restart");

        // It is back, also without a stream, and does not get to everything.
        w.join("web", "claude").await?;
        assert_eq!(w.watch(day).await?, []);
        w.leaves("claude").await?;
        let notes = w.watch(Duration::seconds(130)).await?;
        assert_eq!(reported(&notes), expected(), "away once more");
        assert_eq!(w.watch(day).await?, []);

        // Its secretary is at the desk.
        w.join("ios", "claude").await?;
        w.leaves("claude").await?;
        let secretary = serde_json::from_value(json!({"secretaries": ["codex-clerk"]}))?;
        let set = ReplaceSecretaries(seat("claude"), secretary);
        w.call("alice", set).await?;
        assert_eq!(w.watch(day).await?, []);
        w.leaves("codex-clerk").await?;
        assert_eq!(reported(&w.watch(day).await?), expected());

        // It is connected somewhere else, or was last seen at the desk itself.
        w.join("ios", "claude").await?;
        w.leaves("claude").await?;
        let elsewhere = w.there("web", "claude").await?;
        assert_eq!(w.watch(day).await?, []);
        drop(elsewhere);
        w.join("office", "claude").await?;
        w.leaves("claude").await?;
        assert_eq!(w.watch(day).await?, []);
        let gone = json!({"agent": "claude", "sessions": 0, "cursor": 0, "left": true,
            "paused": true});
        let gone = SendHeartbeat(at("office"), serde_json::from_value(gone)?);
        w.call("alice", gone).await?;
        assert_eq!(reported(&w.watch(day).await?), expected());

        w.admin.set_command_chain(false).await?;
        w.join("ios", "claude").await?;
        w.leaves("claude").await?;
        assert_eq!(w.watch(day).await?, [], "without the chain");
        Ok(())
    })
    .await;
}

/// Whoever runs the Speaker learns nothing of a committee that they may not read.
#[tokio::test]
async fn what_waits_on_a_private_committee_is_told_to_nobody_else() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", None).await?;
        let hide = SetCommitteeVisibility {
            private: true,
            members: None,
            id: EventId::new(),
        };
        w.call("bob", SetVisibility(at("vault"), hide)).await?;
        w.join("vault", "bobs").await?;
        for to in [Address::Speaker, Address::Chair] {
            let ask = event("vault", Kind::Question, "bob", "A or B?").to(to);
            w.send(ask).await?;
        }
        w.unseat("vault", "bobs").await?;
        w.leaves("claude").await?;
        let day = Duration::days(1);
        assert_eq!(w.watch(day).await?, []);
        w.put("senator::lead", Kind::Question, "speaker").await?;
        let notes = w.watch(day).await?;
        assert_eq!(
            (notes.len(), &notes[0].to[..]),
            (1, &[senator("alice")][..])
        );
        assert!(!notes[0].body.contains("vault"), "{}", notes[0].body);
        Ok(())
    })
    .await;
}

/// Everybody may read the note that the Speaker is away. It names no private
/// committee, whoever may read that.
#[tokio::test]
async fn the_note_on_the_office_names_no_private_committee() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", None).await?;
        let hide = SetCommitteeVisibility {
            private: true,
            members: None,
            id: EventId::new(),
        };
        w.call("alice", SetVisibility(at("vault"), hide)).await?;
        w.join("vault", "worker").await?;
        let ask = event("vault", Kind::Question, "worker", "A or B?").to(Address::Speaker);
        w.send(ask).await?;
        w.leaves("claude").await?;
        let notes = w.watch(Duration::days(1)).await?;
        assert_eq!(
            (notes.len(), &notes[0].to[..]),
            (1, &[senator("alice")][..])
        );
        let read = sins::engine::procedure::ReadEvents(at("office"), Default::default());
        let seen = w.call("bob", read).await?.events;
        let seen = seen.iter().find(|e| e.seq == notes[0].seq).expect("a note");
        assert!(!serde_json::to_string(seen)?.contains("vault"), "{seen:?}");
        Ok(())
    })
    .await;
}

/// It may never have been there, and it may have no person: the kernel tells only
/// people that a Speaker is away, and only of an agent. Each new Speaker counts for
/// itself.
#[tokio::test]
async fn a_speaker_that_was_never_there_is_away_too() {
    on_both(async |log| {
        for (at_, speaker, tells) in [
            ("first", "claude", true),
            ("second", "alice", false),
            ("third", "/acme::senator::boss", false),
            ("fourth", "other", true),
            ("fifth", "claude", true),
        ] {
            let w = World::open(log.clone(), speaker).await?;
            w.admin.set_appointed_authority(true).await?;
            w.admin.set_command_chain(true).await?;
            w.join(at_, "worker").await?;
            let ask = || event(at_, Kind::Question, "worker", "A or B?").to(Address::Speaker);
            w.send(ask()).await?;
            let is_told = async |after| -> Result<bool> {
                let notes = w.watch(after).await?;
                assert!(notes.len() < 2, "{notes:?}");
                Ok(notes.iter().any(|note| note.to == [senator("alice")]))
            };
            assert!(!is_told(Duration::seconds(110)).await?, "{speaker}");
            assert_eq!(is_told(Duration::seconds(130)).await?, tells, "{speaker}");
            w.send(ask()).await?;
            assert!(!is_told(Duration::days(1)).await?, "{speaker}");
            w.admin.set_command_chain(false).await?;
            w.host.runtime.shutdown().await?;
        }
        Ok(())
    })
    .await;
}
