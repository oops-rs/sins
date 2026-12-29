//! Who learns that somebody did not act: the one right above them.
use sins::{
    engine::WatchdogConfig,
    task::{WatchdogPayload, WatchdogPhase},
};

use super::{ask::*, *};

impl World {
    /// What the watchdog reports `after` this long from now, and to whom.
    async fn watch(&self, after: chrono::Duration) -> Result<Vec<Event>> {
        let now = chrono::Utc::now() + after;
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
        }
        let minutes = w.watch(chrono::Duration::minutes(31)).await?;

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
        let days = w.watch(chrono::Duration::days(2)).await?;

        let mut reported = Vec::new();
        for note in minutes.iter().chain(&days) {
            let report = WatchdogPayload::of(note).unwrap();
            reported.push((report.root, report.phase, report.recipient, note.to.clone()));
        }
        reported.sort_by_key(|(root, ..)| *root);
        let expected = expected.into_iter();
        let expected = expected.map(|(root, phase, who, to)| (root, phase, who.to_owned(), to));
        assert_eq!(reported, expected.collect::<Vec<_>>());
        assert_eq!(w.watch(chrono::Duration::days(2)).await?.len(), 0);
        Ok(())
    })
    .await;
}
