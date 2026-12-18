//! Who sent a request.
//!
//! Every `/v1` request carries `Authorization: Bearer <token>`, and the token
//! names a **person** (a [`Name`]). Turning a token into a person is the
//! [`Authenticate`] seam: the server holds an `Arc<dyn Authenticate>`, and the
//! default, [`StaticTokens`], reads tokens from configuration. A private layer
//! that has its own identity system implements the trait and hands it to
//! [`ServerBuilder::auth`](crate::engine::ServerBuilder::auth).
//!
//! What the person may then do (act as themselves and as their own agents) is
//! the roster's rule, not the authenticator's; see
//! [`Roster::may_act_as`](crate::Roster::may_act_as).
//!
//! # Static tokens
//!
//! Tokens are never compared as strings. Each person's token is held as its
//! SHA-256 (computed from `token`, or decoded from `token_sha256`), the
//! presented token is hashed, and the digest is compared against every entry
//! in constant time without an early exit, so neither the match position nor
//! the token length leaks through timing.

use crate::Name;
use async_trait::async_trait;
use sha2::{Digest, Sha256};
use std::sync::{Arc, OnceLock};

use crate::engine::config::{ConfigError, TokenConfig};

/// Turns a bearer token into the person it names.
///
/// Bearer event appends and stream frames repeat this lookup before
/// admission. Implementations must support repeated checks, perform bounded
/// asynchronous work, and never wait on the same committee writer. Revocation
/// after the last successful lookup cannot withdraw a write or frame already
/// handed off. Internal Hub calls and private bridges have separate authority.
///
/// An implementation must not reveal through timing which part of a token
/// was wrong: compare secrets in constant time, as [`StaticTokens`] does.
/// `None` is "not a valid token", answered 401; the server never learns why.
#[async_trait]
pub trait Authenticate: Send + Sync + 'static {
    /// The person `token` (the bare token, without the `Bearer ` scheme)
    /// belongs to.
    async fn authenticate(&self, token: &str) -> Option<Name>;
}

pub(crate) fn sha256(token: &str) -> [u8; 32] {
    Sha256::digest(token.as_bytes()).into()
}

fn constant_time_eq(a: &[u8; 32], b: &[u8; 32]) -> bool {
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// The token inside an `Authorization` header value (`Bearer <token>`, scheme
/// case-insensitive). `None` for another scheme or an empty token.
pub fn bearer_token(header_value: &str) -> Option<&str> {
    let (scheme, token) = header_value.trim().split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    let token = token.trim();
    (!token.is_empty()).then_some(token)
}

/// The default [`Authenticate`]: the tokens in configuration, each naming one
/// person. Several tokens may name one person (a laptop and a server); two
/// people may not share a token.
#[derive(Clone)]
pub struct StaticTokens {
    tokens: Vec<(Name, [u8; 32])>,
}

impl StaticTokens {
    pub fn new(tokens: &[TokenConfig]) -> Result<Self, ConfigError> {
        let mut digests: Vec<(Name, [u8; 32])> = Vec::with_capacity(tokens.len());
        for token in tokens {
            let digest = token.digest()?;
            if let Some((other, _)) = digests
                .iter()
                .find(|(person, d)| d == &digest && *person != token.person)
            {
                return Err(ConfigError::Invalid(format!(
                    "people {other} and {} share a token",
                    token.person
                )));
            }
            digests.push((token.person.clone(), digest));
        }
        Ok(Self { tokens: digests })
    }

    /// The person a bearer token names. Synchronous: nothing here waits.
    pub fn lookup(&self, token: &str) -> Option<Name> {
        let presented = sha256(token);
        let mut found = None;
        for (person, digest) in &self.tokens {
            if constant_time_eq(&presented, digest) {
                found = Some(person.clone());
            }
        }
        found
    }

    /// The person an `Authorization` header value names.
    pub fn lookup_header(&self, value: &str) -> Option<Name> {
        self.lookup(bearer_token(value)?)
    }
}

#[async_trait]
impl Authenticate for StaticTokens {
    async fn authenticate(&self, token: &str) -> Option<Name> {
        self.lookup(token)
    }
}

// A bearer proof lives only as long as the request, queued append or feed.
// Keep it out of events, tracing and Debug. Local bridge identities do not
// use bearer authentication.

pub(crate) struct Proof {
    verifier: Arc<dyn Authenticate>,
    token: String,
    person: Name,
    kind: Option<crate::roster::PrincipalKind>,
    committees: Option<std::collections::BTreeSet<crate::CommitteeId>>,
    /// Grants beyond the principal that this request was admitted on.
    relied: std::sync::Mutex<Vec<Grant>>,
}

/// A grant an authenticated operation was admitted on, besides the
/// principal itself. Recorded where the HTTP layer checks it, rechecked
/// wherever the bearer is: the writer, a guarded command, a direct write.
#[derive(Clone, PartialEq, Eq)]
pub(crate) enum Grant {
    /// Acting for the Speaker's office as this senator.
    Office(crate::SenatorName),
    Delegation {
        owner: Name,
        chair: crate::SenatorName,
        worker: Option<crate::SenatorName>,
        expires_at: chrono::DateTime<chrono::Utc>,
    },
    /// A desk secretary's execution proxy, issued by this person.
    Proxy {
        secretary: crate::SenatorName,
        authorized_by: Name,
    },
}

impl Grant {
    pub(crate) fn holds(&self, roster: &crate::Roster, person: &Name) -> bool {
        match self {
            Self::Delegation {
                owner,
                chair,
                worker,
                expires_at,
            } => {
                person == owner
                    && roster.principal(owner).is_some_and(|p| p.kind.is_person())
                    && roster.owner_of(chair) == Some(owner)
                    && worker.as_ref().is_none_or(|seat| {
                        seat != chair
                            && roster.owner_of(seat) == Some(owner)
                            && !crate::engine::delegation::privileged(roster, owner, seat)
                    })
                    && chrono::Utc::now() < *expires_at
            }
            Self::Office(acted_by) => roster.may_act_for_office(person, acted_by),
            Self::Proxy {
                secretary,
                authorized_by,
            } => proxy_matches(roster, secretary, authorized_by, chrono::Utc::now()),
        }
    }
}

/// Check both facts against one office snapshot. Each admission and write
/// must supply the current roster and time, including after an await.
pub(super) fn proxy_matches(
    roster: &crate::Roster,
    secretary: &crate::SenatorName,
    authorized_by: &Name,
    now: chrono::DateTime<chrono::Utc>,
) -> bool {
    roster.office().is_some_and(|office| {
        office
            .desk_owner()
            .is_some_and(|owner| owner.name() == authorized_by)
            && office.has_active_execution_proxy(secretary, now)
    })
}

/// Whether `person` may act for the Speaker's office as `acted_by`; when it
/// may, the current request is admitted on that grant from now on.
pub(crate) fn office(roster: &crate::Roster, person: &Name, acted_by: &crate::SenatorName) -> bool {
    let grant = Grant::Office(acted_by.clone());
    grant.holds(roster, person) && {
        rely(grant);
        true
    }
}

/// Record that the current request relies on `grant` (no bearer: nothing).
pub(crate) fn rely(grant: Grant) {
    if let Some(proof) = Proof::current() {
        let mut relied = proof
            .relied
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !relied.contains(&grant) {
            relied.push(grant);
        }
    }
}

pub(crate) const REVOKED: &str = "bearer no longer identifies the admitted principal";
pub(crate) const GRANT_LAPSED: &str = "the grant this write relied on is no longer current";

tokio::task_local! {
    static REQUEST: OnceLock<Arc<Proof>>;
}

pub async fn request<T>(operation: impl std::future::Future<Output = T>) -> T {
    REQUEST.scope(OnceLock::new(), operation).await
}

impl Proof {
    pub(crate) async fn identify(
        verifier: &Arc<dyn Authenticate>,
        hub: &crate::engine::ServerHub,
        token: &str,
    ) -> Option<Name> {
        let person = verifier.authenticate(token).await?;
        let roster = hub.roster_now();
        // A recognized token without a seat must still reach the roster
        // policy and receive its usual forbidden response.
        let principal = roster.principal(&person);
        // Bind once. Neither nested work nor a second extractor may switch
        // the principal of a request that has already been admitted.
        REQUEST
            .try_with(|slot| {
                let proof = slot.get_or_init(|| {
                    Arc::new(Self {
                        verifier: verifier.clone(),
                        token: token.to_owned(),
                        person: person.clone(),
                        kind: principal.map(|p| p.kind),
                        committees: principal.and_then(|p| p.committees.clone()),
                        relied: std::sync::Mutex::default(),
                    })
                });
                (Arc::ptr_eq(&proof.verifier, verifier)
                    && proof.person == person
                    && constant_time_eq(&sha256(&proof.token), &sha256(token)))
                .then_some(person)
            })
            .ok()
            .flatten()
    }

    pub(crate) fn current() -> Option<Arc<Self>> {
        REQUEST.try_with(|slot| slot.get().cloned()).ok().flatten()
    }

    /// The grants the HTTP layer checked against the roster before the
    /// bearer was looked up again. Office, delegation and secretary
    /// authority can be withdrawn or expire while
    /// the verifier runs, so the writer asks again with the roster of now.
    pub(crate) fn grants_current(&self, roster: &crate::Roster, event: &crate::NewEvent) -> bool {
        use crate::{Address, ExecutionAuthMode, ExecutionAuthPayload, SenatorName, meta};
        if event.from == Address::Speaker
            && let Some(acted_by) = event
                .meta
                .get(meta::ACTED_BY)
                .and_then(|value| value.as_str())
                .and_then(|name| name.parse::<SenatorName>().ok())
            && !roster.may_act_for_office(&self.person, &acted_by)
        {
            return false;
        }
        // The writer decides whether to spend a slot or hold for human
        // approval. Recheck that choice after the async verifier.
        if event.meta.contains_key(meta::DELEGATION_PENDING) {
            return event
                .to
                .first()
                .and_then(Address::as_senator)
                .and_then(|seat| roster.owner_of(seat))
                == Some(&self.person);
        }
        if let Some(auth) = ExecutionAuthPayload::of_new(event) {
            match &auth.mode {
                ExecutionAuthMode::Delegated { worker, .. } => {
                    return roster.owner_of(worker) == Some(&self.person)
                        && !crate::engine::delegation::privileged(roster, &self.person, worker);
                }
                ExecutionAuthMode::SecretaryProxy { secretary } => {
                    return proxy_matches(
                        roster,
                        secretary,
                        &auth.authorized_by,
                        chrono::Utc::now(),
                    );
                }
                _ => {}
            }
        }
        true
    }

    pub(crate) async fn valid(&self, roster: impl FnOnce() -> crate::Roster) -> bool {
        self.check(roster).await.is_ok()
    }

    /// The bearer still names the admitted principal, unchanged, and every
    /// grant the request relied on still holds. Errs with [`REVOKED`] or
    /// [`GRANT_LAPSED`].
    pub(crate) async fn check(
        &self,
        roster: impl FnOnce() -> crate::Roster,
    ) -> Result<(), &'static str> {
        // A remote verifier must not hold the serialized writer indefinitely.
        let check = self.verifier.authenticate(&self.token);
        if !matches!(
            tokio::time::timeout(crate::engine::hub::CALL_TIMEOUT, check).await,
            Ok(Some(person)) if person == self.person
        ) {
            return Err(REVOKED);
        }
        // After the verifier: the roster it could have waited on.
        let roster = roster();
        if !roster
            .principal(&self.person)
            .is_some_and(|now| Some(now.kind) == self.kind && now.committees == self.committees)
        {
            return Err(REVOKED);
        }
        let relied = self
            .relied
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if relied
            .iter()
            .all(|grant| grant.holds(&roster, &self.person))
        {
            Ok(())
        } else {
            Err(GRANT_LAPSED)
        }
    }
}

/// Last check for authenticated operations that write outside the actor.
pub(crate) async fn admit(hub: &crate::engine::ServerHub) -> Result<(), crate::HubError> {
    if let Some(proof) = Proof::current() {
        proof
            .check(|| hub.roster_now())
            .await
            .map_err(|reason| crate::HubError::Rejected(reason.into()))?;
    }
    Ok(())
}

/// Run only a server-owned consequence of an already admitted, durable
/// operation. Never wrap another client command in this scope.
pub(crate) async fn consequence<T>(operation: impl std::future::Future<Output = T>) -> T {
    request(operation).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn name(h: &str) -> Name {
        Name::new(h).unwrap()
    }

    #[test]
    fn proxy_matches_only_the_issuing_desk_before_expiry() {
        use crate::{ExecutionProxyGrant, Principal, Roster, SenatorName, roster::SpeakerName};

        let owner: SenatorName = "alice".parse().unwrap();
        let agent: SenatorName = "clerk".parse().unwrap();
        let mut roster = Roster::new(vec![Principal::new(name("alice"))], vec![])
            .unwrap()
            .with_speaker(SpeakerName::id("senator::alice".parse().unwrap()))
            .unwrap();
        roster.seat(agent.clone(), owner.name()).unwrap();
        roster
            .set_secretaries(owner.clone(), vec![agent.clone()])
            .unwrap();
        let expiry = chrono::DateTime::UNIX_EPOCH;
        let before = expiry - chrono::Duration::seconds(1);
        roster
            .set_execution_proxies(
                owner.clone(),
                vec![ExecutionProxyGrant {
                    secretary: agent.clone(),
                    expires_at: Some(expiry),
                }],
            )
            .unwrap();
        assert!(proxy_matches(&roster, &agent, owner.name(), before));
        assert!(!proxy_matches(&roster, &agent, &name("bob"), before));
        assert!(!proxy_matches(&roster, &agent, owner.name(), expiry));
        roster.set_execution_proxies(owner.clone(), vec![]).unwrap();
        assert!(!proxy_matches(&roster, &agent, owner.name(), before));
    }

    #[test]
    fn plaintext_and_hashed_tokens_authenticate() {
        let bob = TokenConfig {
            token: None,
            token_sha256: Some(hex::encode(sha256("bob-token")).to_uppercase()),
            ..TokenConfig::with_token(name("bob"), "")
        };
        let auth = StaticTokens::new(&[TokenConfig::with_token(name("alice"), "alice-token"), bob])
            .unwrap();
        assert_eq!(auth.lookup("alice-token"), Some(name("alice")));
        assert_eq!(auth.lookup("bob-token"), Some(name("bob")));
        assert_eq!(auth.lookup("alice-token "), None);
        assert_eq!(auth.lookup(""), None);
        assert_eq!(
            auth.lookup_header("Bearer alice-token"),
            Some(name("alice"))
        );
        assert_eq!(auth.lookup_header("bearer  bob-token"), Some(name("bob")));
        assert_eq!(auth.lookup_header("Basic alice-token"), None);
        assert_eq!(auth.lookup_header("Bearer"), None);
        assert_eq!(auth.lookup_header("alice-token"), None);
    }

    #[test]
    fn shared_tokens_are_rejected() {
        let result = StaticTokens::new(&[
            TokenConfig::with_token(name("alice"), "same"),
            TokenConfig::with_token(name("bob"), "same"),
        ]);
        assert!(matches!(result, Err(ConfigError::Invalid(_))));
    }

    #[test]
    fn one_person_may_hold_several_tokens() {
        let auth = StaticTokens::new(&[
            TokenConfig::with_token(name("alice"), "laptop"),
            TokenConfig::with_token(name("alice"), "desktop"),
        ])
        .unwrap();
        assert_eq!(auth.lookup("laptop"), Some(name("alice")));
        assert_eq!(auth.lookup("desktop"), Some(name("alice")));
    }

    #[test]
    fn the_comparison_has_no_early_exit() {
        // Digests that differ only in their first or only in their last byte
        // are told apart by the same full-width comparison.
        let a = sha256("a");
        let mut first = a;
        first[0] ^= 1;
        let mut last = a;
        last[31] ^= 1;
        assert!(constant_time_eq(&a, &a));
        assert!(!constant_time_eq(&a, &first));
        assert!(!constant_time_eq(&a, &last));
    }

    #[tokio::test]
    async fn the_default_implements_the_seam() {
        let auth: std::sync::Arc<dyn Authenticate> = std::sync::Arc::new(
            StaticTokens::new(&[TokenConfig::with_token(name("alice"), "t")]).unwrap(),
        );
        assert_eq!(auth.authenticate("t").await, Some(name("alice")));
        assert_eq!(auth.authenticate("u").await, None);
    }
}
