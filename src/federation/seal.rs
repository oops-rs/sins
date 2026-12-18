//! Public trust bindings. The host pins the first seal out of band, protects
//! persisted state against rollback and consumes each challenge exactly once.
//! Times are exclusive expiry instants in Unix seconds.
use crate::SenateId;
use ring::signature::{ED25519, UnparsedPublicKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, time::Duration};

/// An Ed25519 key handle supplied by the host. SINS only sees public keys
/// and signatures. A signer must never export its private key.
pub trait Signer: Send + Sync {
    fn public_key(&self) -> [u8; 32];
    fn sign(&self, message: &[u8]) -> Result<Vec<u8>, SealError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SealError {
    #[error("host signing unavailable")]
    Signing,
    #[error("invalid signature or key")]
    Invalid,
    #[error("credential or challenge expired")]
    Expired,
    #[error("key retired")]
    Retired,
    #[error("different organization or authority revision")]
    Stale,
}

/// Trusted **local** state. Only accept serialized seals from the host's
/// trusted store. Peers can supply rotations and recalls, never replacement state.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GreatSeal {
    senate: SenateId,
    key: [u8; 32],
    revision: u64,
    retired: BTreeSet<[u8; 32]>,
}

/// A signed operational key binding. Carries no local execution rights.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Credential {
    senate: SenateId,
    revision: u64,
    key: [u8; 32],
    expires_at: u64,
    signature: Vec<u8>,
}

/// Both authorities approve the same transition from the current pin.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rotation {
    next: [u8; 32],
    outgoing: Vec<u8>,
    incoming: Vec<u8>,
}

/// Retire one operational key without interrupting unrelated representatives.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Recall {
    key: [u8; 32],
    signature: Vec<u8>,
}

fn verify_signature(key: &[u8; 32], message: &[u8], signature: &[u8]) -> Result<(), SealError> {
    UnparsedPublicKey::new(&ED25519, key)
        .verify(message, signature)
        .map_err(|_| SealError::Invalid)
}

fn sign(signer: &dyn Signer, key: &[u8; 32], message: &[u8]) -> Result<Vec<u8>, SealError> {
    if &signer.public_key() != key {
        return Err(SealError::Invalid);
    }
    let sig = signer.sign(message)?;
    verify_signature(key, message, &sig)?;
    Ok(sig)
}

impl GreatSeal {
    /// Create the issuing organization's initial public pin. Only the
    /// public key is read. Retain the current seal after rotation or recall.
    pub fn from_signer(senate: SenateId, root: &dyn Signer) -> Self {
        Self::new(senate, root.public_key())
    }

    /// Establish a pin for an independently verified organization and root.
    pub fn new(senate: SenateId, key: [u8; 32]) -> Self {
        Self {
            senate,
            key,
            revision: 1,
            retired: BTreeSet::new(),
        }
    }
    pub fn senate(&self) -> SenateId {
        self.senate
    }
    pub fn key(&self) -> [u8; 32] {
        self.key
    }
    pub fn revision(&self) -> u64 {
        self.revision
    }

    // Domain-separated fixed-width frames avoid dependence on JSON spelling.
    fn frame(&self, domain: &[u8], key: &[u8; 32]) -> Vec<u8> {
        [
            domain,
            self.senate.as_bytes(),
            &self.revision.to_be_bytes(),
            &self.key,
            key,
        ]
        .concat()
    }

    pub(super) fn is_retired(&self, key: &[u8; 32]) -> bool {
        self.retired.contains(key)
    }

    fn fresh(&self, key: &[u8; 32]) -> Result<(), SealError> {
        if *key == self.key {
            return Err(SealError::Invalid);
        }
        if self.retired.contains(key) {
            return Err(SealError::Retired);
        }
        Ok(())
    }

    /// Reuse a valid credential or issue one for an approved device.
    /// The host opens the root only for first use or expiry. Mismatched,
    /// invalid and retired credentials fail without requesting the root.
    /// Lifetime applies only to issuance and is rounded down to whole
    /// seconds. Use [Self::credential_for] for a custom renewal window.
    pub fn credential<'a>(
        &self,
        device: [u8; 32],
        cached: Option<&Credential>,
        lifetime: Duration,
        root: impl FnOnce() -> Result<&'a dyn Signer, SealError>,
    ) -> Result<Credential, SealError> {
        self.credential_for(device, cached, 0, || {
            let now = super::now();
            let expires_at = now
                .checked_add(lifetime.as_secs())
                .filter(|&until| until > now)
                .ok_or(SealError::Expired)?;
            self.accredit(root()?, device, expires_at)
        })
    }

    /// Use an existing public credential without opening the root key.
    /// The trusted host chooses the device and supplies the enrollment or
    /// renewal callback. Never call it for a recalled key or invalid cache.
    /// Persist the returned public credential in the host's own store.
    pub fn credential_for(
        &self,
        device: [u8; 32],
        cached: Option<&Credential>,
        renew_before: u64,
        issue: impl FnOnce() -> Result<Credential, SealError>,
    ) -> Result<Credential, SealError> {
        self.fresh(&device)?;
        let check = |c: &Credential| {
            if c.key != device || c.senate != self.senate || c.revision != self.revision {
                return Err(SealError::Stale);
            }
            verify_signature(&self.key, &c.frame(self), &c.signature)
        };
        // Opening a host signer can take longer than the renewal window.
        let threshold = || super::now().saturating_add(renew_before);
        if let Some(c) = cached {
            check(c)?;
            if c.expires_at > threshold() {
                return Ok(c.clone());
            }
        }
        let c = issue()?;
        check(&c)?;
        if c.expires_at <= threshold() {
            return Err(SealError::Expired);
        }
        Ok(c)
    }

    pub fn accredit(
        &self,
        root: &dyn Signer,
        key: [u8; 32],
        expires_at: u64,
    ) -> Result<Credential, SealError> {
        self.fresh(&key)?;
        let mut c = Credential {
            senate: self.senate,
            revision: self.revision,
            key,
            expires_at,
            signature: Vec::new(),
        };
        c.signature = sign(root, &self.key, &c.frame(self))?;
        Ok(c)
    }

    /// Issue a withdrawal. Apply it locally too, and propagate to each peer.
    pub fn recall(&self, root: &dyn Signer, key: [u8; 32]) -> Result<Recall, SealError> {
        self.fresh(&key)?;
        let signature = sign(root, &self.key, &self.frame(b"sins/recall/1", &key))?;
        Ok(Recall { key, signature })
    }

    /// Idempotent within a revision. Persist the returned seal before use.
    pub fn apply_recall(&self, recall: &Recall) -> Result<Self, SealError> {
        verify_signature(
            &self.key,
            &self.frame(b"sins/recall/1", &recall.key),
            &recall.signature,
        )?;
        if recall.key == self.key {
            return Err(SealError::Invalid);
        }
        let mut seal = self.clone();
        seal.retired.insert(recall.key);
        Ok(seal)
    }

    pub fn rotate(&self, old: &dyn Signer, new: &dyn Signer) -> Result<Rotation, SealError> {
        let next = new.public_key();
        self.fresh(&next)?;
        let msg = self.frame(b"sins/rotate/1", &next);
        Ok(Rotation {
            next,
            outgoing: sign(old, &self.key, &msg)?,
            incoming: sign(new, &next, &msg)?,
        })
    }

    pub fn apply_rotation(&self, rotation: &Rotation) -> Result<Self, SealError> {
        let msg = self.frame(b"sins/rotate/1", &rotation.next);
        verify_signature(&self.key, &msg, &rotation.outgoing)?;
        verify_signature(&rotation.next, &msg, &rotation.incoming)?;
        self.rebind(rotation.next)
    }

    /// Local recovery only. Require independent confirmation and fresh treaty
    /// approval. This function alone provides no evidence of continuity.
    pub fn rebind(&self, next: [u8; 32]) -> Result<Self, SealError> {
        self.fresh(&next)?;
        let mut seal = self.clone();
        seal.revision = self.revision.checked_add(1).ok_or(SealError::Stale)?;
        seal.retired.insert(self.key);
        seal.key = next;
        Ok(seal)
    }

    /// Verify against the current pin and host-issued challenge. The host
    /// binds the nonce to the treaty and must prevent its reuse.
    pub fn verify(
        &self,
        credential: &Credential,
        receiver: SenateId,
        nonce: &[u8; 32],
        request: &[u8],
        proof: (u64, &[u8]),
        now: u64,
    ) -> Result<(), SealError> {
        let (until, signature) = proof;
        if credential.senate != self.senate || credential.revision != self.revision {
            return Err(SealError::Stale);
        }
        self.fresh(&credential.key)?;
        if now >= until || until > credential.expires_at {
            return Err(SealError::Expired);
        }
        verify_signature(&self.key, &credential.frame(self), &credential.signature)?;
        verify_signature(
            &credential.key,
            &credential.challenge(receiver, nonce, request, until),
            signature,
        )
    }
}

impl Credential {
    pub fn senate(&self) -> SenateId {
        self.senate
    }
    pub fn key(&self) -> [u8; 32] {
        self.key
    }
    pub fn expires_at(&self) -> u64 {
        self.expires_at
    }

    fn frame(&self, seal: &GreatSeal) -> Vec<u8> {
        let mut msg = seal.frame(b"sins/accredit/1", &self.key);
        msg.extend_from_slice(&self.expires_at.to_be_bytes());
        msg
    }
    fn challenge(
        &self,
        receiver: SenateId,
        nonce: &[u8; 32],
        request: &[u8],
        until: u64,
    ) -> Vec<u8> {
        [
            b"sins/possession/1".as_slice(),
            self.senate.as_bytes(),
            &self.revision.to_be_bytes(),
            &self.key,
            &self.expires_at.to_be_bytes(),
            &Sha256::digest(&self.signature)[..],
            receiver.as_bytes(),
            nonce,
            &Sha256::digest(request)[..],
            &until.to_be_bytes(),
        ]
        .concat()
    }
    /// Sign the exact bytes to be sent, including the JSON-RPC correlation ID.
    pub fn prove(
        &self,
        signer: &dyn Signer,
        receiver: SenateId,
        nonce: &[u8; 32],
        request: &[u8],
        expires_at: u64,
    ) -> Result<Vec<u8>, SealError> {
        if expires_at > self.expires_at {
            return Err(SealError::Expired);
        }
        sign(
            signer,
            &self.key,
            &self.challenge(receiver, nonce, request, expires_at),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ring::signature::{Ed25519KeyPair, KeyPair};

    struct TestKey(Ed25519KeyPair);
    impl Signer for TestKey {
        fn public_key(&self) -> [u8; 32] {
            self.0.public_key().as_ref().try_into().unwrap()
        }
        fn sign(&self, message: &[u8]) -> Result<Vec<u8>, SealError> {
            Ok(self.0.sign(message).as_ref().to_vec())
        }
    }
    fn key(byte: u8) -> TestKey {
        TestKey(Ed25519KeyPair::from_seed_unchecked(&[byte; 32]).unwrap())
    }

    #[test]
    fn enrollment_opens_the_root_only_when_a_trusted_device_needs_issuance() -> Result<(), SealError>
    {
        let root = key(1);
        let seal = GreatSeal::from_signer(SenateId::generate().unwrap(), &root);
        let device = key(2).public_key();
        let ttl = Duration::from_secs(3600);
        let closed =
            || -> Result<&'static dyn Signer, SealError> { panic!("unexpected root access") };
        for invalid in [Duration::ZERO, Duration::from_millis(1), Duration::MAX] {
            assert_eq!(
                seal.credential(device, None, invalid, closed),
                Err(SealError::Expired)
            );
        }
        let cached = seal.credential(device, None, ttl, || Ok(&root))?;
        assert_eq!(seal.credential(device, Some(&cached), ttl, closed)?, cached);
        let expired = seal.accredit(&root, device, 1)?;
        assert_eq!(
            seal.credential(device, Some(&expired), ttl, || Err(SealError::Signing)),
            Err(SealError::Signing)
        );
        let renewed = seal.credential(device, Some(&expired), ttl, || Ok(&root))?;
        assert!(renewed.expires_at() > super::super::now());
        assert_eq!(
            seal.credential(key(3).public_key(), Some(&expired), ttl, closed),
            Err(SealError::Stale)
        );
        let mut corrupt = expired;
        corrupt.signature.clear();
        assert_eq!(
            seal.credential(device, Some(&corrupt), ttl, closed),
            Err(SealError::Invalid)
        );
        let retired = seal.apply_recall(&seal.recall(&root, device)?)?;
        assert_eq!(
            retired.credential(device, Some(&cached), ttl, closed),
            Err(SealError::Retired)
        );
        Ok(())
    }

    #[test]
    fn challenge_is_bound_to_receiver_nonce_payload_and_deadline() -> Result<(), SealError> {
        let (root, device) = (key(1), key(2));
        let sender = SenateId::generate().unwrap();
        let remote = SenateId::generate().unwrap();
        let seal = GreatSeal::new(sender, root.public_key());
        let c = seal.accredit(&root, device.public_key(), 100)?;
        let sig = c.prove(&device, remote, &[3; 32], b"hello", 80)?;
        let check = |receiver, nonce, bytes: &[u8], deadline, now| {
            seal.verify(&c, receiver, &[nonce; 32], bytes, (deadline, &sig), now)
        };
        check(remote, 3, b"hello", 80, 79)?;
        assert_eq!(check(sender, 3, b"hello", 80, 79), Err(SealError::Invalid));
        assert_eq!(check(remote, 4, b"hello", 80, 79), Err(SealError::Invalid));
        assert_eq!(check(remote, 3, b"Hello", 80, 79), Err(SealError::Invalid));
        assert_eq!(check(remote, 3, b"hello", 81, 79), Err(SealError::Invalid));
        assert_eq!(check(remote, 3, b"hello", 80, 80), Err(SealError::Expired));
        assert!(c.prove(&root, remote, &[3; 32], b"hello", 80).is_err());
        assert!(c.prove(&device, remote, &[3; 32], b"hello", 101).is_err());
        assert!(seal.accredit(&device, root.public_key(), 100).is_err());
        Ok(())
    }

    #[test]
    fn recalls_are_selective_and_rotation_needs_both_keys() -> Result<(), SealError> {
        let (root, next, a, b) = (key(1), key(2), key(3), key(4));
        let seal = GreatSeal::new(SenateId::generate().unwrap(), root.public_key());
        let receiver = SenateId::generate().unwrap();
        let ca = seal.accredit(&root, a.public_key(), 100)?;
        let cb = seal.accredit(&root, b.public_key(), 100)?;
        let verify = |s: &GreatSeal, c: &Credential, k: &TestKey| {
            let sig = c.prove(k, receiver, &[0; 32], b"call", 80)?;
            s.verify(c, receiver, &[0; 32], b"call", (80, &sig), 20)
        };
        let recall = seal.recall(&root, a.public_key())?;
        let seal = seal.apply_recall(&recall)?;
        assert_eq!(seal.apply_recall(&recall)?, seal);
        assert_eq!(verify(&seal, &ca, &a), Err(SealError::Retired));
        verify(&seal, &cb, &b)?;
        let rotation = seal.rotate(&root, &next)?;
        let mut altered = rotation.clone();
        altered.incoming.clear();
        assert!(seal.apply_rotation(&altered).is_err());
        altered = rotation.clone();
        altered.outgoing.clear();
        assert!(seal.apply_rotation(&altered).is_err());
        let changed = seal.apply_rotation(&rotation)?;
        assert!(changed.apply_rotation(&rotation).is_err());
        assert_eq!(verify(&changed, &cb, &b), Err(SealError::Stale));
        assert!(changed.rebind(root.public_key()).is_err());
        assert!(changed.accredit(&next, a.public_key(), 100).is_err());
        let restored: GreatSeal =
            serde_json::from_slice(&serde_json::to_vec(&changed).unwrap()).unwrap();
        verify(
            &restored,
            &restored.accredit(&next, b.public_key(), 100)?,
            &b,
        )?;
        Ok(())
    }
}
