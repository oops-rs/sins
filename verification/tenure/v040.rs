#![cfg(feature = "host")]
//! Run against SINS 0.4.0 by `verification/tenure/downgrade.sh`. It opens logs
//! written by a version with tenure-bound grants and uses only the 0.4.0 API.
//!
//! 0.4.0 cannot read the reservation of a bound grant. Every use of that ID
//! is an error, in or out of its tenure, and nothing treats it as a default
//! grant. Default grants and the rest of the log work as before.
use sins::{
    Address, CommitteeId, EventId, Name, Principal, RosterConfig, SeatedAgent, Seq,
    api::ThreadOperation,
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig,
        host::{
            self,
            ops::secretary_work::{dispatch, issue_grant, put_session, revoke_grant},
            procedure::invoke,
        },
        procedure::{GetChair, ReadDelegation, TaskCommand},
    },
    secretary_work::{SecretaryGrant, SetSecretarySession},
};

type Host = host::Hosted<(), ()>;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

async fn open(url: &str) -> Result<Host> {
    let owner = Name::new("alice")?;
    let roster = RosterConfig {
        principals: vec![Principal::new(owner.clone())],
        agents: ["lead", "worker", "codex-assistant"]
            .map(|s| SeatedAgent::new(s.parse().unwrap(), owner.clone()))
            .into(),
        ..Default::default()
    };
    let mut config = ServerConfig::new(
        roster,
        vec![TokenConfig::with_token(owner.clone(), "test-only")],
    );
    config.database_url = url.to_string();
    let store = sins::storage::connect(url).await?;
    Ok(host::launch(
        Server::builder(config, store),
        Some(owner.clone()),
        [owner].into(),
        |_| Ok(()),
        async { Ok(()) },
    )
    .await?)
}

/// The refusal's status, printed for the lab's record.
#[track_caller]
fn refused<T: std::fmt::Debug>(what: &str, result: std::result::Result<T, ApiFailure>) -> u16 {
    let status = result.unwrap_err().status();
    println!("0.4.0 {what}: refused with {status}");
    status
}

#[tokio::test]
async fn a_bound_grant_is_unusable_and_the_rest_of_the_log_works() -> Result<()> {
    let dir = std::path::PathBuf::from(std::env::var_os("SINS_TENURE_STORES").unwrap());
    let record: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.join("grants.json"))?)?;
    let committee = CommitteeId::new("ios")?;
    for store in ["same", "returned"] {
        println!("0.4.0 opens {store}.db");
        let url = format!("sqlite:{}", dir.join(format!("{store}.db")).display());
        let h = open(&url).await?;
        let ctx = &h.requests;
        let owner = h.local.as_ref().unwrap().identify(ctx)?;
        let entry = &record[store];
        let bound: SecretaryGrant = serde_json::from_value(entry["bound"].clone())?;
        let plain: SecretaryGrant = serde_json::from_value(entry["plain"].clone())?;
        let root: Seq = serde_json::from_value(entry["root"].clone())?;
        let child: Seq = serde_json::from_value(entry["child"].clone())?;
        let plain_root: Seq = serde_json::from_value(entry["plain_root"].clone())?;
        let chair = invoke(ctx, &owner, None, GetChair(committee.clone())).await?;
        assert_eq!(chair.chair, Some(bound.chair.clone()));
        let submit = async |g: &SecretaryGrant, slot| {
            dispatch(ctx, &owner, &g.secretary, &g.id, slot, "review".into()).await
        };
        let permit =
            async |seq| invoke(ctx, &owner, None, ReadDelegation(committee.clone(), seq)).await;
        let delegate = async |root| {
            let command = TaskCommand {
                id: EventId::new(),
                committee: committee.clone(),
                from: Address::senator(&bound.chair),
                root,
                operation: ThreadOperation::Delegate {
                    worker: "worker".parse().unwrap(),
                    body: "check".into(),
                },
            };
            invoke(ctx, &owner, None, command).await
        };

        // The bound grant: every path that reads its reservation fails with
        // a storage error. After the Chair returned, the child allocation is
        // refused as lapsed before 0.4.0 reads the reservation.
        let returned = store == "returned";
        let seen = [
            refused("issue retry", issue_grant(ctx, &owner, bound.clone()).await),
            refused("used slot retry", submit(&bound, 0).await),
            refused("unused slot", submit(&bound, 1).await),
            refused("root permit", permit(root).await),
            refused("child permit", permit(child).await),
            refused("revoke", revoke_grant(ctx, &owner, &bound.id).await),
            refused("child allocation", delegate(root).await),
        ];
        let lapsed = if returned { 403 } else { 500 };
        assert_eq!(seen, [500, 500, 500, 500, 500, 500, lapsed]);

        // The default grant and new default grants keep their 0.4.0 meaning.
        assert_eq!(permit(plain_root).await?.is_some(), !returned);
        let next = submit(&plain, 1).await?;
        assert!(permit(next.seq).await?.is_some());
        if !returned {
            assert!(
                permit(delegate(plain_root).await?.event.seq)
                    .await?
                    .is_some()
            );
        }
        let fresh = SecretaryGrant {
            id: EventId::new(),
            ..plain.clone()
        };
        issue_grant(ctx, &owner, fresh.clone()).await?;
        assert!(permit(submit(&fresh, 0).await?.seq).await?.is_some());
        revoke_grant(ctx, &owner, &fresh.id).await?;
        assert_eq!(
            refused("revoked default grant", submit(&fresh, 1).await),
            403
        );
        assert_eq!(refused("unused slot, again", submit(&bound, 2).await), 500);
        h.runtime.shutdown().await?;

        // Under 0.4.0 a bound grant is retired by dismissing its session,
        // here on a copy so the log returns to the newer version unchanged.
        let copy = dir.join(format!("{store}-dismissed.db"));
        std::fs::copy(dir.join(format!("{store}.db")), &copy)?;
        let h = open(&format!("sqlite:{}", copy.display())).await?;
        let ctx = &h.requests;
        let owner = h.local.as_ref().unwrap().identify(ctx)?;
        let session = SetSecretarySession {
            senator: bound.secretary.clone(),
            appointed: false,
        };
        let dismisser = h.local.as_ref().unwrap().identify(ctx)?;
        put_session(ctx.clone(), dismisser, Ok("alice".into()), Ok(session)).await?;
        let gone = dispatch(ctx, &owner, &bound.secretary, &bound.id, 1, "review".into()).await;
        assert_eq!(refused("unused slot after dismissal", gone), 403);
        h.runtime.shutdown().await?;
    }
    Ok(())
}
