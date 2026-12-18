//! Three synthetic organizations. The host owns every signing handle.
#![cfg(feature = "federation")]

use chrono::{Duration, Utc};
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::{Value, json};
use sins::{
    Credentials, EventId, Kind, Senate, SenateId,
    federation::{Credential, Export, GreatSeal, Scope, SealError, Signer, Treaty},
    rpc::SESSION_EXCHANGE,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

struct HostKey(Ed25519KeyPair);

impl HostKey {
    fn fixture(byte: u8) -> Self {
        Self(Ed25519KeyPair::from_seed_unchecked(&[byte; 32]).unwrap())
    }

    fn seal(&self, peer: SenateId) -> GreatSeal {
        GreatSeal::new(peer, self.public_key())
    }

    fn issue(&self, seal: &GreatSeal, device: &HostKey) -> Result<Credential> {
        Ok(seal.accredit(
            self,
            device.public_key(),
            Utc::now().timestamp() as u64 + 3600,
        )?)
    }
}

impl Signer for HostKey {
    fn public_key(&self) -> [u8; 32] {
        self.0.public_key().as_ref().try_into().unwrap()
    }

    fn sign(&self, message: &[u8]) -> std::result::Result<Vec<u8>, SealError> {
        Ok(self.0.sign(message).as_ref().to_vec())
    }
}

fn agreement(sender: SenateId, receiver: SenateId) -> Result<Treaty> {
    let now = Utc::now();
    Ok(Treaty::new(
        EventId::new(),
        sender,
        receiver,
        Export {
            destination: "review".into(),
            committee: "ios".parse()?,
            agent: "lead".parse()?,
        },
        Scope::Submit,
        now - Duration::minutes(1),
        now + Duration::hours(1),
    )?)
}

fn charter(ci: &Credentials) -> sins::Charter {
    Senate::charter("personal")
        .service("ci", ci)
        .agent("lead", "ci")
        .appoint_speaker("ci")
        .authorize_dispatch("ios", "lead")
}

async fn submit(
    home: &Senate,
    ci: &Credentials,
    treaty: &Treaty,
    device: &HostKey,
    credential: &Credential,
    request_id: &str,
) -> Result<String> {
    let f = home.federation();
    let request = serde_json::to_vec(&json!({
        "jsonrpc":"2.0", "id": 1, "method":"task.submit", "params":{
            "epoch":home.client().me(ci).await?.epoch, "profile":treaty.profile(),
            "destination":"review", "request_id":request_id, "text":"Review approved summary"
        }
    }))?;
    let challenge = f.challenge(treaty.sender(), treaty.id()).await?;
    let prompt: sins::federation::Prompt =
        serde_json::from_slice(&serde_json::to_vec(challenge.prompt())?)?;
    assert_eq!(prompt.receiver, home.id());
    assert_eq!(prompt.sender, credential.senate());
    assert_eq!(prompt.terms, treaty.digest());
    let proof: sins::federation::Proof = serde_json::from_slice(&serde_json::to_vec(
        &treaty
            .reference()
            .sign(&prompt, credential, device, &request)?,
    )?)?;
    let reply = f
        .dispatch(ci, challenge, &proof, &request)
        .await?
        .ok_or("missing reply")?;
    let reply: Value = serde_json::from_slice(&reply)?;
    assert_eq!(reply["id"], 1);
    Ok(reply["result"]["ticket"]
        .as_str()
        .ok_or("no ticket")?
        .into())
}

#[tokio::test]
async fn recall_rotation_and_withdrawal_keep_other_peers_and_local_work_independent() -> Result<()>
{
    let ci = Credentials::generate()?;
    let home = charter(&ci).convene().await?;
    let client = home.client();
    client.join_as_chair(&ci, "ios", "lead").await?;
    let f = home.federation();
    let a_owner = Credentials::generate()?;
    let b_owner = Credentials::generate()?;
    let a_home = Senate::charter("commons")
        .person("alice", &a_owner)
        .convene()
        .await?;
    let b_home = Senate::charter("isentinel")
        .person("bob", &b_owner)
        .convene()
        .await?;
    let (commons, sentinel) = (a_home.id(), b_home.id());
    let a = agreement(commons, home.id())?.with_profile(SESSION_EXCHANGE)?;
    let b = agreement(sentinel, home.id())?.with_profile(SESSION_EXCHANGE)?;
    let (root, partner) = (HostKey::fixture(1), HostKey::fixture(2));
    let (seal, other) = (root.seal(commons), partner.seal(sentinel));
    let (old, new, worker) = (
        HostKey::fixture(3),
        HostKey::fixture(4),
        HostKey::fixture(5),
    );
    let (first, second) = (root.issue(&seal, &old)?, root.issue(&seal, &new)?);
    let third = partner.issue(&other, &worker)?;
    assert!(f.challenge(commons, a.id()).await.is_err());
    f.ratify(&seal, a.clone()).await?;
    f.ratify(&other, b.clone()).await?;
    assert!(
        f.ratify(
            &partner.seal(commons),
            agreement(commons, home.id())?.with_profile(SESSION_EXCHANGE)?
        )
        .await
        .is_err()
    );
    let original = submit(&home, &ci, &a, &old, &first, "same").await?;
    let theirs = submit(&home, &ci, &b, &worker, &third, "same").await?;
    assert_ne!(original, theirs);

    f.recall(commons, &seal.recall(&root, old.public_key())?)
        .await?;
    assert!(
        submit(&home, &ci, &a, &old, &first, "denied")
            .await
            .is_err()
    );
    assert_eq!(
        original,
        submit(&home, &ci, &a, &new, &second, "same").await?
    );

    let successor = HostKey::fixture(6);
    let rotation = seal.rotate(&root, &successor)?;
    f.rotate(commons, &rotation).await?;
    assert!(
        submit(&home, &ci, &a, &new, &second, "denied")
            .await
            .is_err()
    );
    let renewed = successor.issue(&seal.apply_rotation(&rotation)?, &new)?;
    assert_eq!(
        original,
        submit(&home, &ci, &a, &new, &renewed, "same").await?
    );
    // A proof signed while the agreement was active must not survive withdrawal.
    let pending = f.challenge(commons, a.id()).await?;
    let discover = br#"{"jsonrpc":"2.0","id":7,"method":"sins.discover"}"#;
    let proof = a
        .reference()
        .sign(pending.prompt(), &renewed, &new, discover)?;
    f.withdraw(commons, a.id()).await?;
    assert!(f.dispatch(&ci, pending, &proof, discover).await.is_err());
    assert!(f.challenge(commons, a.id()).await.is_err());
    assert_eq!(
        theirs,
        submit(&home, &ci, &b, &worker, &third, "same").await?
    );
    assert_ne!(
        theirs,
        submit(&home, &ci, &b, &worker, &third, "next").await?
    );
    // No external organization is needed for a native request.
    client
        .invoke(
            &ci,
            sins::procedure::SubmitTask(sins::procedure::RequestTask {
                committee: "ios".parse()?,
                id: EventId::new(),
                from: sins::Address::Speaker,
                to: sins::Address::Senator("lead".parse()?),
                body: "Local review".into(),
            }),
        )
        .await?;
    let page = client
        .events(&ci, &"ios".parse()?, Default::default())
        .await?;
    assert_eq!(
        page.events
            .iter()
            .filter(|e| e.kind == Kind::Request)
            .count(),
        4
    );
    home.adjourn().await?;
    Ok(())
}

#[cfg(feature = "log")]
#[tokio::test]
async fn recovery_requires_fresh_terms_and_survives_a_second_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let open = |who: &Credentials| {
        charter(who)
            .sqlite(dir.path().join("personal.db"))
            .convene()
    };
    let ci = Credentials::generate()?;
    let home = open(&ci).await?;
    home.client().join_as_chair(&ci, "ios", "lead").await?;
    let peer = SenateId::generate().unwrap();
    let id = home.id();
    let old = agreement(peer, id)?;
    let root = HostKey::fixture(7);
    let seal = root.seal(peer);
    let device = HostKey::fixture(8);
    let credential = root.issue(&seal, &device)?;
    home.federation().ratify(&seal, old.clone()).await?;
    let ticket = submit(&home, &ci, &old, &device, &credential, "case").await?;
    home.adjourn().await?;

    let ci = Credentials::generate()?;
    let home = open(&ci).await?;
    assert_eq!(home.id(), id);
    home.client().join_as_chair(&ci, "ios", "lead").await?;
    assert_eq!(
        ticket,
        submit(&home, &ci, &old, &device, &credential, "case").await?
    );
    let replacement = HostKey::fixture(9);
    let rebound = seal.rebind(replacement.public_key())?;
    home.federation()
        .rebind(peer, replacement.public_key())
        .await?;
    assert!(home.federation().challenge(peer, old.id()).await.is_err());
    home.adjourn().await?;

    let ci = Credentials::generate()?;
    let home = open(&ci).await?;
    home.client().join_as_chair(&ci, "ios", "lead").await?;
    let f = home.federation();
    assert!(f.challenge(peer, old.id()).await.is_err());
    assert!(f.ratify(&rebound, old.clone()).await.is_err());
    let fresh = agreement(peer, id)?;
    assert!(f.ratify(&seal, fresh.clone()).await.is_err());
    f.ratify(&rebound, fresh.clone()).await?;
    let fresh_device = HostKey::fixture(10);
    let fresh_credential = replacement.issue(&rebound, &fresh_device)?;
    assert!(
        submit(&home, &ci, &fresh, &device, &credential, "old")
            .await
            .is_err()
    );
    assert!(
        submit(&home, &ci, &fresh, &fresh_device, &fresh_credential, "case")
            .await
            .is_err()
    );
    let request = serde_json::to_vec(&json!({"jsonrpc":"2.0","id":"old","method":"task.read",
       "params":{"ticket":ticket,"epoch":home.client().me(&ci).await?.epoch,"profile":fresh.profile()}}))?;
    let challenge = f.challenge(peer, fresh.id()).await?;
    let proof = fresh.reference().sign(
        challenge.prompt(),
        &fresh_credential,
        &fresh_device,
        &request,
    )?;
    let answer = f.dispatch(&ci, challenge, &proof, &request).await?.unwrap();
    assert!(
        serde_json::from_slice::<Value>(&answer)?
            .get("error")
            .is_some()
    );
    submit(&home, &ci, &fresh, &fresh_device, &fresh_credential, "new").await?;
    f.withdraw(peer, fresh.id()).await?;
    home.adjourn().await?;
    let home = open(&ci).await?;
    assert!(home.federation().challenge(peer, fresh.id()).await.is_err());
    home.adjourn().await?;
    Ok(())
}

#[test]
fn a_valid_cache_never_opens_the_root_and_a_recalled_device_cannot_renew() -> Result<()> {
    let root = HostKey::fixture(11);
    let device = HostKey::fixture(12);
    let seal = root.seal(SenateId::generate().unwrap());
    let key = device.public_key();
    let first = seal.credential_for(key, None, 60, || {
        seal.accredit(&root, key, Utc::now().timestamp() as u64 + 3600)
    })?;
    let cached: Credential = serde_json::from_slice(&serde_json::to_vec(&first)?)?;
    assert_eq!(
        seal.credential_for(key, Some(&cached), 60, || panic!("unexpected root access"))?,
        first
    );
    let renewed = seal.credential_for(key, Some(&cached), 3601, || {
        seal.accredit(&root, key, Utc::now().timestamp() as u64 + 7200)
    })?;
    assert!(renewed.expires_at() > first.expires_at());
    let retired = seal.apply_recall(&seal.recall(&root, key)?)?;
    assert!(
        retired
            .credential_for(key, None, 60, || panic!("recalled"))
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn one_document_one_challenge_and_read_only_terms_do_not_admit_writes() -> Result<()> {
    use sins::federation::{Prompt, Proof};
    let ci = Credentials::generate()?;
    let s = charter(&ci).convene().await?;
    s.client().join_as_chair(&ci, "ios", "lead").await?;
    let peer = SenateId::generate().unwrap();
    let root = HostKey::fixture(13);
    let device = HostKey::fixture(14);
    let seal = root.seal(peer);
    let c = root.issue(&seal, &device)?;
    let now = Utc::now();
    let t = Treaty::new(
        EventId::new(),
        peer,
        s.id(),
        Export {
            destination: "review".into(),
            committee: "ios".parse()?,
            agent: "lead".parse()?,
        },
        Scope::ReadOnly,
        now - Duration::seconds(1),
        now + Duration::hours(1),
    )?
    .with_profile(SESSION_EXCHANGE)?;
    let f = s.federation();
    f.ratify(&seal, t.clone()).await?;
    let doc = br#"{"jsonrpc":"2.0","id":1,"method":"sins.discover"}"#;
    let challenge = f.challenge(peer, t.id()).await?;
    let prompt: Prompt = serde_json::from_slice(&serde_json::to_vec(challenge.prompt())?)?;
    assert_eq!(prompt.terms, t.digest());
    let proof: Proof = serde_json::from_slice(&serde_json::to_vec(
        &t.reference().sign(&prompt, &c, &device, doc)?,
    )?)?;
    let reply = f.dispatch(&ci, challenge, &proof, doc).await?.unwrap();
    assert!(serde_json::from_slice::<Value>(&reply)?["result"]["offers"].is_array());
    assert!(
        f.dispatch(&ci, f.challenge(peer, t.id()).await?, &proof, doc)
            .await
            .is_err()
    );
    assert!(submit(&s, &ci, &t, &device, &c, "blocked").await.is_err());
    let events = s
        .client()
        .events(&ci, &"ios".parse()?, Default::default())
        .await?;
    assert!(!events.events.iter().any(|e| e.kind == Kind::Request));
    s.adjourn().await?;
    Ok(())
}

#[tokio::test]
async fn withdrawing_during_authority_recheck_prevents_the_queued_write() -> Result<()> {
    use sins::{
        Name, Principal, RosterConfig, SeatedAgent,
        engine::{Authenticate, ServerConfig, ServiceSpeakerPolicy},
        roster::PrincipalKind,
        storage::MemoryStore,
    };
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use tokio::sync::Notify;
    #[derive(Default)]
    struct Directory {
        calls: AtomicUsize,
        entered: Notify,
        resume: Notify,
    }
    #[async_trait::async_trait]
    impl Authenticate for Directory {
        async fn authenticate(&self, token: &str) -> Option<Name> {
            if token == "hold" && self.calls.fetch_add(1, Ordering::SeqCst) == 1 {
                self.entered.notify_one();
                self.resume.notified().await;
            }
            Name::new("ci").ok()
        }
    }
    let verifier = Arc::new(Directory::default());
    let ci = Name::new("ci")?;
    let cfg = ServerConfig::new(
        RosterConfig {
            speaker: Some("senator::ci".parse()?),
            secretaries: Default::default(),
            execution_proxies: Default::default(),
            principals: vec![Principal::of_kind(ci.clone(), PrincipalKind::Service)],
            agents: vec![SeatedAgent::new("lead".parse()?, ci.clone())],
        },
        Vec::new(),
    );
    let home = Senate::builder(cfg, Arc::new(MemoryStore::new()))
        .auth(verifier.clone())
        .service_speaker(ServiceSpeakerPolicy::new(
            ci,
            [("ios".parse()?, "lead".parse()?)],
        ))
        .start_embedded()
        .await?;
    let normal = Credentials::bearer("setup");
    let client = home.client();
    client.join_as_chair(&normal, "ios", "lead").await?;
    let f = home.federation();
    let peer = SenateId::generate().unwrap();
    let t = agreement(peer, home.id())?.with_profile(SESSION_EXCHANGE)?;
    let root = HostKey::fixture(21);
    let device = HostKey::fixture(22);
    let seal = root.seal(peer);
    let c = root.issue(&seal, &device)?;
    f.ratify(&seal, t.clone()).await?;
    let bytes = serde_json::to_vec(
        &json!({"jsonrpc":"2.0","id":"1","method":"task.submit","params":{
        "epoch":client.me(&normal).await?.epoch,"profile":SESSION_EXCHANGE,"request_id":"hold",
        "destination":"review","text":"Review approved summary"}}),
    )?;
    let challenge = f.challenge(peer, t.id()).await?;
    let proof = t
        .reference()
        .sign(challenge.prompt(), &c, &device, &bytes)?;
    let token = Credentials::bearer("hold");
    let call = f.dispatch(&token, challenge, &proof, &bytes);
    tokio::pin!(call);
    tokio::select! {
        _=verifier.entered.notified()=>{},
        early=&mut call=>panic!("did not recheck: {early:?}")
    }
    f.withdraw(peer, t.id()).await?;
    verifier.resume.notify_one();
    assert!(call.await.is_err());
    assert!(
        !client
            .events(&normal, &"ios".parse()?, Default::default())
            .await?
            .events
            .iter()
            .any(|e| e.kind == Kind::Request)
    );
    Ok(())
}

#[tokio::test]
async fn short_path_pins_terms_before_accessing_the_device_and_reuses_the_draft() -> Result<()> {
    use sins::federation::TreatyRef;
    use std::time::Duration;
    let ci = Credentials::generate()?;
    let home = charter(&ci).convene().await?;
    home.client().join_as_chair(&ci, "ios", "lead").await?;
    let peer = SenateId::generate().unwrap();
    let root = HostKey::fixture(31);
    let device = HostKey::fixture(32);
    let lifetime = Duration::from_secs(3600);
    let seal = GreatSeal::from_signer(peer, &root);
    let credential = seal.credential(device.public_key(), None, lifetime, || Ok(&root))?;
    let f = home.federation();
    let draft = f.draft(
        &seal,
        Export::new("review", "ios", "lead")?,
        Scope::Submit,
        lifetime,
    )?;
    assert_eq!(draft.profile(), SESSION_EXCHANGE);
    let saved = serde_json::to_vec(&draft)?;
    let reference = f.ratify(&seal, draft).await?;
    assert_eq!(
        reference,
        f.ratify(&seal, serde_json::from_slice(&saved)?).await?
    );
    let wire = serde_json::to_string(&reference)?;
    assert!(!wire.contains("ios") && !wire.contains("lead"));
    let pinned: TreatyRef = serde_json::from_str(&wire)?;
    let challenge = f.challenge_for(&reference).await?;
    let doc = br#"{"jsonrpc":"2.0","id":1,"method":"sins.discover"}"#;
    let mut wrong = challenge.prompt().clone();
    wrong.terms[0] ^= 1;
    assert!(pinned.sign(&wrong, &credential, &device, doc).is_err());
    let signature = pinned.sign(challenge.prompt(), &credential, &device, doc)?;
    let result = f.dispatch(&ci, challenge, &signature, doc).await?.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&result)?["result"]["offers"][0]["profile"],
        SESSION_EXCHANGE
    );
    f.withdraw(reference.sender(), reference.id()).await?;
    assert!(f.challenge_for(&reference).await.is_err());
    home.adjourn().await?;
    Ok(())
}

#[tokio::test]
async fn incompatible_profile_does_not_pin_a_peer_or_reserve_the_id() -> Result<()> {
    let ci = Credentials::generate()?;
    let home = charter(&ci).convene().await?;
    let peer = SenateId::generate().unwrap();
    let seal = HostKey::fixture(42).seal(peer);
    let f = home.federation();
    let durable = agreement(peer, home.id())?;
    assert!(f.ratify(&seal, durable.clone()).await.is_err());
    assert!(f.trusted_seal(peer).await?.is_none());
    let reference = f
        .ratify(&seal, durable.with_profile(SESSION_EXCHANGE)?)
        .await?;
    f.challenge_for(&reference).await?;
    Ok(())
}
