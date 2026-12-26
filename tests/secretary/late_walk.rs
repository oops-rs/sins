//! Random walks over changes, faults, seats and restarts.
use std::collections::BTreeMap;

use super::*;

/// A small fixed generator, so a failure names its seed.
pub(super) struct Dice(pub(super) u64);

impl Dice {
    pub(super) fn roll(&mut self, sides: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % sides
    }
}

const ALL: [&str; 3] = ["ios", "web", "ops"];

/// Random changes, alone or two at once, with appointments held, failed or with
/// their reply lost, seats removed and given back, and restarts. The last
/// change the server names stands. What a removed seat ended after that change
/// had settled there is not made again.
async fn walk(seed: u64) -> Result<Vec<String>> {
    let mut dice = Dice(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) + 1);
    let store = Faulty::over(memory());
    let mut s = Senate::ready(store.clone()).await?;
    let mut sets: BTreeMap<EventId, Vec<&str>> = BTreeMap::new();
    let (mut last, mut ended, mut open) = (None::<EventId>, BTreeSet::new(), BTreeSet::new());
    let (mut armed, mut story, mut wrong) = (false, Vec::new(), Vec::new());
    for _ in 0..7 {
        let step = dice.roll(10);
        let held = armed && store.spent();
        if held && (step > 6 || dice.roll(2) == 0) && step != 9 {
            release(&s, &store).await?;
            armed = false;
            story.push("release".into());
        }
        let held = armed && store.spent();
        match step {
            0..=6 => {
                if !held {
                    let act =
                        [Act::Hold, Act::Hold, Act::Fail, Act::LoseReply][dice.roll(4) as usize];
                    let (times, nth) = (dice.roll(3).min(1) as usize, dice.roll(2) as usize);
                    armed = matches!(act, Act::Hold) && times > 0;
                    let on = if armed {
                        "ios"
                    } else {
                        ALL[dice.roll(3) as usize]
                    };
                    let seen = AtomicUsize::new(0);
                    store.next(times, act, move |w| {
                        appointment(w, on) && seen.fetch_add(1, Relaxed) == nth
                    });
                    let act = ["hold", "hold", "fail", "lose reply"][match act {
                        Act::Hold => 0,
                        Act::Fail => 2,
                        _ => 3,
                    }];
                    if times > 0 {
                        story.push(format!("{act} write {nth} on {on}"));
                    }
                }
                let mut change = || {
                    let bits = dice.roll(8);
                    let to: Vec<_> = (0..3)
                        .filter(|n| bits >> n & 1 == 1)
                        .map(|n| ALL[n])
                        .collect();
                    let id = EventId::new();
                    sets.insert(id.clone(), to.clone());
                    (id, to)
                };
                let (a, b) = (change(), change());
                if step < 4 {
                    let done = s.set(&a.0, "clerk", &a.1).await;
                    story.push(format!("set {:?}: {}", a.1, answer(&done)));
                } else {
                    let (x, y) =
                        tokio::join!(s.set(&a.0, "clerk", &a.1), s.set(&b.0, "clerk", &b.1));
                    story.push(format!(
                        "both {:?}: {} and {:?}: {}",
                        a.1,
                        answer(&x),
                        b.1,
                        answer(&y)
                    ));
                }
            }
            7 | 8 => {
                let on = ALL[dice.roll(3) as usize];
                let before = holds(&s, on).await?;
                let waits = match &last {
                    Some(_) => pending(&listed(&s).await?).iter().any(|(c, _)| *c == on),
                    None => false,
                };
                store.next(0, Act::Fail, |_| false);
                armed = false;
                reseat(&s, on).await?;
                match (before, waits) {
                    (true, false) => drop(ended.insert(on)),
                    // Pending, so the change may still make one or have made it.
                    (_, true) => drop(open.insert(on)),
                    _ => {}
                }
                story.push(format!("reseat {on} (in office {before}, pending {waits})"));
            }
            _ => {
                if held {
                    stop_and_release(s, &store).await?;
                } else {
                    s.stop().await?;
                }
                store.next(0, Act::Fail, |_| false);
                armed = false;
                s = Senate::open(store.clone(), "alice").await?;
                story.push("restart".into());
            }
        }
        let now = list_secretary_scopes(&s.0.requests, &s.local(), None).await?;
        let now = now.first().map(|l| l.change.clone());
        if now != last {
            last = now;
            ended.clear();
            open.clear();
        }
    }
    let complete = last.is_some() && listed(&s).await?.pending.is_empty();
    if armed && store.spent() {
        release(&s, &store).await?;
    }
    store.next(0, Act::Fail, |_| false);
    if let Some(last) = last {
        for when in ["complete", "settled", "restarted"] {
            if when == "complete" {
                // Whatever was still on its way changes nothing any more.
                if !complete {
                    continue;
                }
            } else {
                let scope = s.set(&last, "clerk", &sets[&last]).await?;
                if !scope.pending.is_empty() {
                    wrong.push(format!("{when}: pending {:?}", pending(&scope)));
                }
            }
            for on in ALL {
                let wanted = sets[&last].contains(&on) && !ended.contains(on);
                if holds(&s, on).await? != wanted && !(wanted && open.contains(on)) {
                    wrong.push(format!("{when}: {on} should be {wanted}"));
                }
            }
            if when != "complete" {
                s.stop().await?;
                s = Senate::open(store.clone(), "alice").await?;
            }
        }
    }
    s.stop().await?;
    if !wrong.is_empty() {
        wrong.insert(0, format!("seed {seed}: {story:?}"));
    }
    Ok(wrong)
}

fn answer(reply: &Reply<SecretaryScope>) -> String {
    match reply {
        Ok(scope) => format!("pending {:?}", pending(scope)),
        Err(refused) => refused.status().to_string(),
    }
}

#[tokio::test(start_paused = true)]
async fn the_last_change_stands_after_any_walk() -> Result {
    let seeds = std::env::var("WALKS").map_or(300, |n| n.parse().unwrap());
    let mut failed = Vec::new();
    for seed in 0..seeds {
        let wrong = Box::pin(walk(seed))
            .await
            .map_err(|e| format!("seed {seed}: {e}"))?;
        if !wrong.is_empty() {
            failed.push(wrong);
        }
    }
    println!("{} of {seeds} walks failed", failed.len());
    failed.truncate(4);
    assert!(failed.is_empty(), "{failed:#?}");
    Ok(())
}
