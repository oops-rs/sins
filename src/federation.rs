//! Opt-in, receiver-controlled bilateral trust. Only the owning Senate can
//! change local trust. Private keys, enrollment and transport belong to the host.
mod seal;
mod treaty;
use crate::{Credentials, EventId, Senate, SenateId, engine::ServerHub, rpc::Dispatcher};
use chrono::Utc;
pub use seal::{Credential, GreatSeal, Recall, Rotation, SealError, Signer};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, Ordering},
    },
};
pub use treaty::{Export, Scope, Treaty, TreatyError};

#[derive(Debug, thiserror::Error)]
pub enum FederationError {
    #[error("no current agreement for this request")]
    Denied,
    #[error("invalid or conflicting trust record")]
    Conflict,
    #[error("federation storage unavailable")]
    Storage,
    #[error("challenge unavailable")]
    Challenge,
    #[error(transparent)]
    Seal(#[from] SealError),
    #[error(transparent)]
    Treaty(#[from] TreatyError),
}
use FederationError::{Conflict, Denied, Storage};
type Result<T> = std::result::Result<T, FederationError>;

// Serialize changes within one engine, without holding a lock across calls
// to a peer, the host's signer, a verifier or task execution.
pub(crate) type Gate = Arc<tokio::sync::Mutex<Vec<Weak<Permit>>>>;
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Peer {
    seal: GreatSeal,
    lineage: u64,
    treaties: BTreeMap<EventId, Treaty>,
}

fn key(id: SenateId) -> String {
    format!("sins:federation:v1:{id}")
}

async fn load(hub: &ServerHub, id: SenateId, receiver: SenateId) -> Result<Option<Peer>> {
    let Some(value) = hub
        .federation_store()
        .registry_value(&key(id))
        .await
        .map_err(|_| Storage)?
    else {
        return Ok(None);
    };
    let peer: Peer = serde_json::from_value(value).map_err(|_| Conflict)?;
    if peer.seal.senate() != id
        || peer.treaties.iter().any(|(k, t)| {
            t.id() != k || t.sender() != id || t.receiver() != receiver || t.validate().is_err()
        })
    {
        return Err(Conflict);
    }
    Ok(Some(peer))
}

/// Owner-only interface. Reopen it at any time without reading a key.
pub struct Federation<'a>(&'a Senate);

impl Senate {
    pub fn federation(&self) -> Federation<'_> {
        Federation(self)
    }
}

pub(crate) struct Permit {
    current: AtomicBool,
    device: [u8; 32],
    revision: u64,
    pub(crate) lineage: u64,
    deadline: std::time::Instant,
    treaty: Treaty,
    until: u64,
}
impl Permit {
    pub(crate) fn live(&self) -> bool {
        self.current.load(Ordering::Acquire)
            && std::time::Instant::now() < self.deadline
            && now() < self.until
            && self.treaty.permits("sins.discover", Utc::now())
    }
    pub(crate) fn allows(&self, method: &str, profile: &str) -> bool {
        self.live() && self.treaty.profile() == profile && self.treaty.permits(method, Utc::now())
    }
}
fn now() -> u64 {
    Utc::now().timestamp().try_into().unwrap_or(u64::MAX)
}

/// Public commitment to approved terms. Pin it via an authenticated channel.
/// No local committee, chair, key or authority is carried in this value.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TreatyRef {
    sender: SenateId,
    receiver: SenateId,
    id: EventId,
    terms: [u8; 32],
}

impl TreatyRef {
    pub fn id(&self) -> &EventId {
        &self.id
    }
    pub fn sender(&self) -> SenateId {
        self.sender
    }
    pub fn receiver(&self) -> SenateId {
        self.receiver
    }

    /// Match the expected peer and agreement before opening the signing path.
    pub fn sign(
        &self,
        prompt: &Prompt,
        credential: &Credential,
        device: &dyn Signer,
        bytes: &[u8],
    ) -> Result<Proof> {
        if self.sender != prompt.sender
            || self.receiver != prompt.receiver
            || self.id != prompt.treaty
            || self.terms != prompt.terms
        {
            return Err(Denied);
        }
        prompt.sign(credential, device, bytes)
    }
}

impl Treaty {
    pub fn reference(&self) -> TreatyRef {
        TreatyRef {
            sender: self.sender(),
            receiver: self.receiver(),
            id: self.id().clone(),
            terms: self.digest(),
        }
    }
}

/// Receiver-only, one-use state. Never deserialize a challenge supplied by
/// the sender. Send only its public prompt over the host's authenticated link.
pub struct Challenge {
    issuer: Weak<ServerHub>,
    deadline: std::time::Instant,
    prompt: Prompt,
}

/// Opaque challenge for a specific agreement and receiver. The sender should
/// check the pinned receiver and terms before invoking its operational signer.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Prompt {
    pub receiver: SenateId,
    pub sender: SenateId,
    pub treaty: EventId,
    pub terms: [u8; 32],
    nonce: [u8; 32],
    until: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Proof {
    credential: Credential,
    until: u64,
    signature: Vec<u8>,
}
impl Challenge {
    pub fn prompt(&self) -> &Prompt {
        &self.prompt
    }
    pub fn sign(&self, c: &Credential, signer: &dyn Signer, body: &[u8]) -> Result<Proof> {
        self.prompt.sign(c, signer, body)
    }
}
impl Prompt {
    fn digest(&self) -> [u8; 32] {
        let mut h = Sha256::new();
        h.update(b"sins/federation/challenge/1");
        h.update(self.nonce);
        h.update(self.terms);
        h.update(self.treaty.to_string().as_bytes());
        h.update(self.until.to_be_bytes());
        h.finalize().into()
    }
    pub fn sign(&self, c: &Credential, signer: &dyn Signer, body: &[u8]) -> Result<Proof> {
        let until = self.until.min(c.expires_at());
        if self.sender != c.senate() || now() >= until || body.len() > 262144 {
            return Err(Denied);
        }
        let signature = c.prove(signer, self.receiver, &self.digest(), body, until)?;
        Ok(Proof {
            credential: c.clone(),
            until,
            signature,
        })
    }
}

impl Federation<'_> {
    async fn update(
        &self,
        id: SenateId,
        initial: Option<GreatSeal>,
        edit: impl FnOnce(&mut Peer) -> Result<()>,
    ) -> Result<()> {
        let hub = self.0.federation_hub().clone();
        let receiver = self.0.id();
        if id == receiver || !hub.federation_store().supports_organization_id() {
            return Err(Denied);
        }
        let mut guard = hub.federation.clone().lock_owned().await;
        let mut peer = match load(&hub, id, receiver).await? {
            Some(peer) => peer,
            None => Peer {
                seal: initial.ok_or(Denied)?,
                lineage: 1,
                treaties: BTreeMap::new(),
            },
        };
        let original = serde_json::to_value(&peer).map_err(|_| Conflict)?;
        edit(&mut peer)?;
        let value = serde_json::to_value(&peer).map_err(|_| Conflict)?;
        if value == original {
            return Ok(());
        }
        guard.retain(|entry| {
            let Some(live) = entry.upgrade() else {
                return false;
            };
            if live.treaty.sender() == id
                && (live.revision != peer.seal.revision()
                    || peer.seal.is_retired(&live.device)
                    || !peer
                        .treaties
                        .get(live.treaty.id())
                        .is_some_and(|t| t == &live.treaty))
            {
                live.current.store(false, Ordering::Release);
            }
            live.live()
        });
        // SQLite work may outlive cancellation. Keep the ordering gate until
        // the write finishes even if the caller abandons the future.
        tokio::spawn(async move {
            let _guard = guard;
            hub.federation_store()
                .put_registry(&key(id), Some(value))
                .await
                .map_err(|_| Storage)
        })
        .await
        .map_err(|_| Storage)?
    }

    /// Inspect locally trusted public material for recovery and subsequent enrollment.
    pub async fn trusted_seal(&self, peer: SenateId) -> Result<Option<GreatSeal>> {
        let hub = self.0.federation_hub();
        let _guard = hub.federation.lock().await;
        Ok(load(hub, peer, self.0.id()).await?.map(|p| p.seal))
    }

    /// Draft terms for the current store. Review and save the draft before
    /// ratification. An in-memory log can only offer the session profile.
    pub fn draft(
        &self,
        peer: &GreatSeal,
        export: Export,
        scope: Scope,
        lifetime: std::time::Duration,
    ) -> Result<Treaty> {
        let profile = match self.0.federation_hub().receipt_support() {
            crate::storage::ReceiptSupport::Durable => crate::rpc::TASK_EXCHANGE,
            crate::storage::ReceiptSupport::Session => crate::rpc::SESSION_EXCHANGE,
            crate::storage::ReceiptSupport::Unsupported => return Err(Denied),
        };
        Ok(
            Treaty::for_duration(peer.senate(), self.0.id(), export, scope, lifetime)?
                .with_profile(profile)?,
        )
    }

    /// Pin a verified peer and accept a local one-way export in one write.
    /// Identical active terms are idempotent. Withdrawn IDs stay retired.
    pub async fn ratify(&self, seal: &GreatSeal, t: Treaty) -> Result<TreatyRef> {
        t.validate()?;
        let peer = t.sender();
        if t.receiver() != self.0.id() || seal.senate() != peer || t.is_revoked() {
            return Err(Denied);
        }
        let reference = t.reference();
        self.update(peer, Some(seal.clone()), |p| {
            if p.seal.key() != seal.key() || p.seal.revision() != seal.revision() {
                return Err(Conflict);
            }
            if let Some(old) = p.treaties.get(t.id())
                && old != &t
            {
                return Err(Conflict);
            }
            p.treaties.insert(t.id().clone(), t);
            Ok(())
        })
        .await?;
        Ok(reference)
    }

    /// Resolve an approved draft again after restart, without ratifying or
    /// extending anything. Withdrawn and expired records cannot be reused.
    pub async fn challenge_for(&self, reference: &TreatyRef) -> Result<Challenge> {
        if reference.receiver != self.0.id() {
            return Err(Denied);
        }
        let challenge = self.challenge(reference.sender, &reference.id).await?;
        if challenge.prompt.terms != reference.terms {
            return Err(Denied);
        }
        Ok(challenge)
    }

    pub async fn withdraw(&self, id: SenateId, treaty: &EventId) -> Result<()> {
        self.update(id, None, |p| {
            p.treaties.get_mut(treaty).ok_or(Denied)?.revoke();
            Ok(())
        })
        .await
    }
    pub async fn rotate(&self, id: SenateId, r: &Rotation) -> Result<()> {
        self.update(id, None, |p| {
            p.seal = p.seal.apply_rotation(r)?;
            Ok(())
        })
        .await
    }
    pub async fn recall(&self, id: SenateId, r: &Recall) -> Result<()> {
        self.update(id, None, |p| {
            p.seal = p.seal.apply_recall(r)?;
            Ok(())
        })
        .await
    }
    /// Only after independent operator verification of a lost root.
    /// Retire every existing agreement. No automatic reauthorization.
    pub async fn rebind(&self, id: SenateId, next: [u8; 32]) -> Result<()> {
        self.update(id, None, |p| {
            p.seal = p.seal.rebind(next)?;
            p.lineage = p.seal.revision();
            for t in p.treaties.values_mut() {
                t.revoke();
            }
            Ok(())
        })
        .await
    }

    pub async fn challenge(&self, id: SenateId, treaty: &EventId) -> Result<Challenge> {
        let hub = self.0.federation_hub();
        let _guard = hub.federation.lock().await;
        let peer = load(hub, id, self.0.id()).await?.ok_or(Denied)?;
        let t = peer.treaties.get(treaty).ok_or(Denied)?;
        if !t.permits("sins.discover", Utc::now()) {
            return Err(Denied);
        }
        let mut nonce = [0; 32];
        getrandom::fill(&mut nonce).map_err(|_| FederationError::Challenge)?;
        Ok(Challenge {
            issuer: Arc::downgrade(hub),
            deadline: std::time::Instant::now() + std::time::Duration::from_secs(60),
            prompt: Prompt {
                sender: id,
                receiver: self.0.id(),
                treaty: treaty.clone(),
                terms: t.digest(),
                nonce,
                until: now().checked_add(60).ok_or(Denied)?,
            },
        })
    }

    /// Verify one document, consume the challenge, then dispatch only
    /// through the bound local Service Speaker. No remote grants are imported.
    pub async fn dispatch(
        &self,
        local: &Credentials,
        challenge: Challenge,
        proof: &Proof,
        body: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        let hub = self.0.federation_hub();
        let c = challenge.prompt;
        if std::time::Instant::now() >= challenge.deadline
            || !challenge.issuer.ptr_eq(&Arc::downgrade(hub))
            || c.receiver != self.0.id()
            || proof.until > c.until
            || body.len() > 262144
        {
            return Err(Denied);
        }
        let permit = {
            let mut guard = hub.federation.lock().await;
            let mut peer = load(hub, c.sender, c.receiver).await?.ok_or(Denied)?;
            let treaty = peer.treaties.remove(&c.treaty).ok_or(Denied)?;
            if treaty.digest() != c.terms || !treaty.permits("sins.discover", Utc::now()) {
                return Err(Denied);
            }
            peer.seal.verify(
                &proof.credential,
                c.receiver,
                &c.digest(),
                body,
                (proof.until, &proof.signature),
                now(),
            )?;
            let permit = Arc::new(Permit {
                current: AtomicBool::new(true),
                treaty,
                device: proof.credential.key(),
                revision: peer.seal.revision(),
                lineage: peer.lineage,
                deadline: challenge.deadline,
                until: proof.until,
            });
            guard.retain(|weak| weak.strong_count() > 0);
            guard.push(Arc::downgrade(&permit));
            permit
        };
        let mut rpc = Dispatcher::new(self.0.client(), self.0.id().to_string());
        rpc.permit = Some(permit.clone());
        let reply = rpc.dispatch(local, &permit.treaty.route(), body).await;
        if !permit.live() {
            return Err(Denied);
        }
        Ok(reply)
    }
}
