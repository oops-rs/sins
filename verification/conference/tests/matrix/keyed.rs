//! Compile the real keyed call into the candidate consumer. Only
//! `settle_late_seat` calls plain create, to make an unkeyed room.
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

// A host that no longer has the key can still invite a late seat, in a keyed
// room and in an unkeyed one.
sample!(settle_late_seat, |app| {
    let keyed = app.call("alice", offline()).await.unwrap().summary.id;
    let body = offline();
    let origin = body.review.origin.clone();
    let ctx = &app.host.requests;
    let plain = conference::create(ctx.clone(), app.person("alice"), origin, Ok(body));
    let plain = plain.await.unwrap().id;
    let settle = async |who: &str, id: &sins::conference::ConferenceId| {
        let seats = conference::settle_invites(ctx.clone(), app.person(who), id.clone()).await?;
        Ok::<_, ApiFailure>(seats.iter().map(|s| json!(s.invite)).collect::<Vec<_>>())
    };
    let before = app.log.writes();
    for id in [&keyed, &plain] {
        let offline = settle("alice", id).await.unwrap();
        assert_eq!(offline, ["written", "awaiting_presence"]);
    }
    assert_eq!(app.log.writes(), before);
    app.counts("settled offline", &[PARTIAL; 2]).await;

    let _online = app.connect_late().await;
    let before = app.log.writes();
    for (id, status) in [(&keyed, 404), (&plain, 403)] {
        assert_eq!(settle("eve", id).await.unwrap_err().status(), status);
    }
    assert_eq!(app.log.writes(), before);
    for id in [&keyed, &plain] {
        assert_eq!(settle("alice", id).await.unwrap(), ["written", "written"]);
    }
    app.counts("settled online", &[FULL; 2]).await;
    let before = app.log.writes();
    for id in [&keyed, &plain] {
        assert_eq!(settle("alice", id).await.unwrap(), ["written", "written"]);
    }
    assert_eq!(app.log.writes(), before);
    // The keyed retry agrees that nothing is left to send.
    app.call("alice", offline()).await.unwrap().beta("written");
    app.counts("settled again", &[FULL; 2]).await;
});
