//! What only the server knows: which child Senate is offline.
use super::*;
use crate::engine::{Server, ServerConfig};
use crate::storage::MemoryStore;
use crate::{Principal, RosterConfig, SenatorName};

fn name(s: &str) -> Name {
    Name::new(s).unwrap()
}

/// What nobody answers for a child Senate is the Speaker's, once the child was there
/// and is not any more.
#[tokio::test]
async fn a_question_to_a_child_that_is_offline_is_for_the_speaker() {
    let alice = SenatorName::new(name("alice")).unwrap();
    let roster = RosterConfig {
        principals: vec![Principal::new(name("alice"))],
        speaker: Some("senator::alice".parse().unwrap()),
        ..Default::default()
    };
    let config = ServerConfig::new(roster, Vec::new());
    let server = Server::builder(config, Arc::new(MemoryStore::new()));
    let running = server.start_embedded().await.unwrap();
    let hub = running.test_hub();
    let committee = CommitteeId::new("ios").unwrap();
    let desk: Address = "north::ios::speaker".parse().unwrap();
    let ask = NewEvent::new(
        committee.clone(),
        Kind::Question,
        Address::Speaker,
        "how far?",
    );
    let asked = hub.append(ask.to(desk.clone())).await.unwrap().event;

    let long = chrono::Duration::hours(1);
    let ago = |ago| Some(Utc::now() - ago);
    for (north, south, is_offline) in [
        (None, None, false),
        (ago(chrono::Duration::zero()), ago(long), false),
        (ago(long), ago(chrono::Duration::zero()), true),
    ] {
        for (child, last_seen) in [("north", north), ("south", south)] {
            let mut children = hub.children.write().unwrap();
            let known = ChildSenate::new(name(child), alice.clone());
            children.insert(name(child), ChildSenate { last_seen, ..known });
        }
        let page = hub.pending(&committee, &PendingQuery::default()).await;
        let of_speaker = page.unwrap().items.into_iter();
        let of_speaker = of_speaker.filter(|p| p.on == Address::Speaker);
        let of_speaker: Vec<_> = of_speaker
            .map(|p| (p.seq, p.reason, p.instead_of))
            .collect();
        let expected = (asked.seq, PendingReason::Answer, vec![desk.clone()]);
        let expected: Vec<_> = is_offline.then_some(expected).into_iter().collect();
        assert_eq!(of_speaker, expected, "{north:?}");
        let items = hub.docket(&committee).await.unwrap().items.into_iter();
        let why: Vec<_> = items.map(|item| item.awaiting).collect();
        let child = name("north");
        let expected = is_offline.then_some(Awaiting::ChildOffline { child });
        assert_eq!(why, expected.into_iter().collect::<Vec<_>>());
    }
    running.shutdown().await.unwrap();
}
