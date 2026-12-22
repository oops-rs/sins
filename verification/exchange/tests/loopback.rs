//! S6.3: two independent host processes exchange a task over loopback TCP and
//! recover it. The hosts are reached only through the contract in HOST.md.
mod support;

use serde_json::json;
use std::sync::Barrier;
use support::*;

const RACERS: usize = 16;

/// Release every sender at once and collect the ticket each one settles on.
fn race(peer: &Peer, intent: &serde_json::Value) -> Vec<String> {
    let start = Barrier::new(RACERS);
    std::thread::scope(|scope| {
        let racers: Vec<_> = (0..RACERS)
            .map(|_| {
                scope.spawn(|| {
                    start.wait();
                    peer.submit_and_settle(intent)
                })
            })
            .collect();
        racers.into_iter().map(|r| r.join().unwrap()).collect()
    })
}

#[test]
fn lost_reply_rotation_replay_and_revocation_in_both_directions() {
    let orgs = [Org::new("alpha"), Org::new("beta")];
    for org in &orgs {
        let ((), created) = org.session(&[], |_| ());
        assert_eq!(created.roots, 0);
    }
    let mut tickets = Vec::new();
    for (receiver, sender) in [(&orgs[0], &orgs[1]), (&orgs[1], &orgs[0])] {
        let (empty, untouched) = (receiver.audit(), sender.audit());
        assert_eq!(empty.roots, 0);
        assert_ne!(empty.senate, untouched.senate);
        assert_ne!(empty.epoch, untouched.epoch);
        // The other organization's own process runs throughout.
        let bystander = sender.start(&[]);
        let old_token = token();
        receiver.grant(&old_token, &sender.name, "review");
        let host = receiver.start(&["--crash-after-commit"]);
        assert_eq!((&*host.senate, &*host.epoch), empty.identity());
        let peer = host.peer(&old_token);

        // Discover, negotiate and persist the intent before sending it.
        let offer = peer.discover();
        assert_eq!(offer["epoch"], host.epoch);
        let profile = negotiate(&offer, &[DURABLE]).expect("durable profile");
        save(
            &sender.intent_path(),
            &intent(&offer, &profile, "case-19-r2"),
        );

        // The receiver commits, then dies before it writes one byte.
        let first = load(&sender.intent_path());
        let submit = json!({"jsonrpc":"2.0","id":"lost","method":"task.submit","params":first});
        assert_eq!(peer.lost_reply(&submit), b"");
        assert_eq!(host.exit_code(), Some(42));
        let crashed = receiver.audit();
        assert_eq!(crashed.roots, 1);
        assert_eq!(crashed.identity(), empty.identity());

        // Same store, new process, rotated token. Only the persisted intent
        // is needed to recover the receipt.
        receiver.revoke(&old_token);
        let new_token = token();
        receiver.grant(&new_token, &sender.name, "review");
        let first = load(&sender.intent_path());
        let recovered = receiver.quiet(&[], |host| {
            let retired = host.peer(&old_token);
            assert_eq!(retired.call("sins.discover", &json!({})), refusal());
            assert_eq!(retired.submit(&first), refusal());
            assert_eq!(retired.resolve(&first), refusal());
            ticket(&host.peer(&new_token).resolve(&first), &first)
        });

        // Concurrent duplicates return the original receipt and append nothing.
        receiver.quiet(&[], |host| {
            let peer = host.peer(&new_token);
            assert_eq!(race(&peer, &first), vec![recovered.clone(); RACERS]);
            assert_eq!(ticket(&peer.read(&first, &recovered), &first), recovered);
        });

        // A duplicate is not a commit, so it cannot trigger the crash either.
        receiver.quiet(&["--crash-after-commit"], |host| {
            let reply = host.peer(&new_token).submit(&first);
            assert_eq!(ticket(&reply, &first), recovered);
        });

        // Racing for a new key costs exactly as much as submitting one once.
        let start = receiver.audit();
        let once = intent(&offer, &profile, "case-20");
        let (_, single) = receiver.session(&[], |host| {
            ticket(&host.peer(&new_token).submit(&once), &once)
        });
        let contested = intent(&offer, &profile, "case-21");
        let (won, raced) = receiver.session(&[], |host| race(&host.peer(&new_token), &contested));
        assert_eq!(won, vec![won[0].clone(); RACERS]);
        assert_ne!(won[0], recovered);
        assert_eq!([start.roots, single.roots, raced.roots], [1, 2, 3]);
        assert_eq!(raced.events - single.events, single.events - start.events);

        // Withdrawal applies to old receipts and new work alike, without a
        // restart: the same process accepts the token first.
        receiver.quiet(&[], |host| {
            let peer = host.peer(&new_token);
            assert_eq!(ticket(&peer.resolve(&first), &first), recovered);
            receiver.revoke(&new_token);
            for reply in [
                peer.submit(&first),
                peer.submit(&intent(&offer, &profile, "case-22")),
                peer.resolve(&first),
                peer.read(&first, &recovered),
            ] {
                assert_eq!(reply, refusal());
            }
        });
        assert_eq!(receiver.audit().roots, 3);

        bystander.stop();
        assert_eq!(sender.audit().roots, untouched.roots);
        assert_eq!(sender.audit().identity(), untouched.identity());
        tickets.push(recovered);
    }
    assert_ne!(tickets[0], tickets[1]);
}
