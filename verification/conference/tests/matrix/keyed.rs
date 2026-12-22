//! Compile the real keyed call into the candidate consumer. No plain
//! create route is reachable in this build.
use super::*;
use sins::conference::{ConferenceCreateKey, KeyedOutcome};

impl App {
    pub(super) async fn call(
        &self,
        who: &str,
        body: CreateConferenceRequest,
    ) -> Result<Receipt, ApiFailure> {
        self.by_key("attempt-1", who, body).await
    }

    async fn by_key(
        &self,
        key: &str,
        who: &str,
        body: CreateConferenceRequest,
    ) -> Result<Receipt, ApiFailure> {
        let reply = conference::create_by_key(
            self.host.requests.clone(),
            self.person(who),
            body.review.origin.clone(),
            ConferenceCreateKey::new(key).unwrap(),
            body,
        )
        .await?;
        let created = match reply.outcome {
            KeyedOutcome::Created => true,
            KeyedOutcome::Replayed => false,
            other => panic!("unknown outcome {other:?}"),
        };
        assert_eq!(reply.delivery.len(), reply.summary.seats.len());
        for (entry, seat) in reply.delivery.iter().zip(&reply.summary.seats) {
            assert_eq!(entry.target, seat.target);
        }
        Ok(Receipt {
            summary: reply.summary,
            created,
            delivery: reply
                .delivery
                .into_iter()
                .map(|d| json!(d.invite))
                .collect(),
        })
    }
}

sample!(scope, |app| {
    let first = app.create().await;
    let mut origin = request();
    origin.review.origin = Some("beta".parse().unwrap());
    let mut session = request();
    session.from = Some("senator::alice".parse().unwrap());
    let mut person = request();
    person.from = Some("senator::eve".parse().unwrap());
    let mut ids = std::collections::BTreeSet::from([first.summary.id.to_string()]);
    for (key, who, body) in [
        ("attempt-2", "alice", request()),
        ("attempt-1", "alice", origin),
        ("attempt-1", "alice", session),
        ("attempt-1", "eve", person),
    ] {
        let made = app.by_key(key, who, body.clone()).await.unwrap();
        assert!(made.created && ids.insert(made.summary.id.to_string()));
        let replay = app.by_key(key, who, body).await.unwrap();
        assert!(!replay.created);
        assert_eq!(made.summary, replay.summary);
    }
    assert_eq!(app.create().await.summary, first.summary);
    app.counts("independent scopes", &[FULL; 5]).await;
});

// The host's calling committee and the requested origin are independent.
// Exercise each denial with the other check unable to reject the retry.
sample!(private_context, |app| {
    let id = app.interrupt(Point::Invite, PARTIAL).await;
    app.appoint("gamma", "eve").await;
    app.make_private("gamma").await;
    for caller in [Some("gamma".parse().unwrap()), None] {
        if caller.is_none() {
            app.make_private("alpha").await;
        }
        let before = app.log.writes();
        let error = conference::create_by_key(
            app.host.requests.clone(),
            app.person("alice"),
            caller,
            ConferenceCreateKey::new("attempt-1").unwrap(),
            request(),
        )
        .await
        .unwrap_err();
        redacted(error, 403, &id);
        assert_eq!(app.log.writes(), before);
        app.counts("private context", &[PARTIAL]).await;
    }
});
