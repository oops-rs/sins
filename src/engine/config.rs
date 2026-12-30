//! Typed runtime settings for in-process clients and transport adapters.
//! The embedding application owns file decoding and listener configuration.

use std::fmt;
use std::time::Duration;

use crate::api::SSE_PING_SECS;
use crate::{
    CommitteeId, CommitteeSeatPolicy, DEFAULT_SENATE_NAME, Locale, Name, Roster, RosterConfig,
    SeatDutyPolicy, SenatePath, SenatorName,
};
use serde::Deserialize;

/// Server-wide and per-committee seat admission & duplicate-duty policy
/// (`[seat_policy]` in `senated.toml`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
pub struct SeatPolicyConfig {
    /// Presentation only. Downstream products can supply their own default.
    #[serde(default)]
    pub workspace_display_template: Option<crate::committee_seat::WorkspaceDisplayTemplate>,
    /// Default policy applied to every committee unless overridden.
    #[serde(flatten)]
    pub default: CommitteeSeatPolicy,
    /// Per-committee static overrides (`[seat_policy.committees.<id>]`).
    #[serde(default)]
    pub committees: std::collections::BTreeMap<CommitteeId, CommitteeSeatPolicy>,
}

impl SeatPolicyConfig {
    /// Static default policy for `committee` (per-committee config overlaid on
    /// top of server default).
    pub fn for_committee(&self, committee: &CommitteeId) -> CommitteeSeatPolicy {
        let base = self.default.normalized();
        match self.committees.get(committee) {
            Some(specific) => specific.merge_over(&base),
            None => base,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("invalid config: {0}")]
    Invalid(String),
}

/// The `[delegation]` section of versions before 0.6. Child budgets are no
/// longer issued, but its ceiling on service runs still holds.
#[derive(Clone, Copy, Debug, Deserialize)]
struct FormerDelegation {
    max_children: Option<u8>,
}

/// The `[triggers]` section of versions before 0.10.
#[derive(Clone, Default, Deserialize)]
struct FormerTriggers {
    #[serde(default)]
    schedules: Vec<serde::de::IgnoredAny>,
    #[serde(default)]
    webhooks: Vec<serde::de::IgnoredAny>,
}

#[derive(Clone, Deserialize)]
pub struct ServerConfig {
    #[serde(default, rename = "triggers")]
    former_triggers: FormerTriggers,
    /// This Senate's name: a slug that is not an address keyword. Absent:
    /// `senate` ([`DEFAULT_SENATE_NAME`]), so a configuration written
    /// before Senates had names still starts.
    #[serde(default)]
    pub name: Option<Name>,
    /// The path of the Senate above, when this Senate has one and knows it.
    #[serde(default)]
    pub parent: Option<SenatePath>,
    /// `"memory:"` or `"sqlite:<path>"`.
    pub database_url: String,
    /// The language text for people is rendered in where the server renders
    /// any. Defaults to
    /// [`Locale::default`].
    #[serde(default)]
    pub locale: Locale,
    /// Whether an agent's seat declares a duty ([`SeatDutyPolicy`]): `off`
    /// (the default) asks for none, `warn` reminds a seat without one and
    /// keeps the Speaker from routing unaddressed questions to it,
    /// `require` also refuses a new agent seat without a sound duty and the
    /// clearing of an active one. Told to every client by `/v1/me`.
    #[serde(default, skip_serializing_if = "SeatDutyPolicy::is_off")]
    pub seat_duty_policy: SeatDutyPolicy,
    /// Seat admission & duplicate-duty policy (`[seat_policy]` and
    /// `[seat_policy.committees.<id>]`). Runtime overrides written through
    /// `PUT /v1/committees/{committee}/seat-policy` take precedence per committee.
    #[serde(default)]
    pub seat_policy: SeatPolicyConfig,
    #[serde(default, rename = "delegation")]
    former_delegation: Option<FormerDelegation>,
    /// Maximum runs per installed Service execution policy or scheduled window.
    /// Zero disables execution policy registration. Omitted, it is eight, or
    /// the `max_children` of a former `[delegation]` section if that is less.
    #[serde(default)]
    pub service_run_limit: Option<u8>,
    /// Senate owners (administrators) authorized to govern committee seats and
    /// seat policies across this Senate (in addition to the Speaker in person
    /// and each committee's own owners).
    #[serde(default)]
    pub owners: Vec<Name>,
    /// SSE keepalive interval. Defaults to [`SSE_PING_SECS`]; tests shorten it.
    #[serde(default = "default_ping_secs")]
    pub sse_ping_secs: u64,
    /// How long an open stream counts as a connected agent without a fresh
    /// heartbeat. Defaults to [`DEFAULT_PRESENCE_GRACE_SECS`]; tests shorten it.
    #[serde(default = "default_presence_grace_secs")]
    pub presence_grace_secs: u64,
    /// Seconds without a heartbeat before an `online` agent is
    /// `disconnected`. Defaults to
    /// [`PRESENCE_DISCONNECTED_SECS`](crate::continuity::PRESENCE_DISCONNECTED_SECS)
    /// (120); tests shorten it.
    #[serde(default = "default_presence_disconnected_secs")]
    pub presence_disconnected_secs: u64,
    /// Seconds without a heartbeat before an agent's lease expires and it is
    /// `absent`. Defaults to [`LEASE_SECS`](crate::continuity::LEASE_SECS)
    /// (900); must exceed `presence_disconnected_secs`.
    #[serde(default = "default_lease_secs")]
    pub lease_secs: u64,
    /// The people this Senate knows, optionally the agents already seated
    /// (each with its person), and the agent named Speaker.
    #[serde(default)]
    pub roster: RosterConfig,
    /// Bearer tokens, each naming a person in the roster.
    #[serde(default)]
    pub tokens: Vec<TokenConfig>,
    /// The obligation watchdog (`[watchdog]`): notes stalled task threads.
    #[serde(default)]
    pub watchdog: WatchdogConfig,
}

/// `[watchdog]`: the server's proactive check on task-thread obligations.
/// It only ever writes a note in a stalled thread;
/// it never archives, cancels or retries anything.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WatchdogConfig {
    pub enabled: bool,
    /// Seconds between checks; at least 1.
    pub check_interval_secs: u64,
    /// Grace after a recipient is unseated or away, unanswered.
    pub orphan_grace_secs: u64,
    /// How long a released request may go without any status or answer
    /// from a recipient.
    pub request_silent_secs: u64,
    /// How long delivered work may await acceptance untouched.
    pub stale_acceptance_secs: u64,
    /// How long an action may stay `started` with no verified `completed`
    /// or `failed` receipt.
    pub action_started_secs: u64,
}

impl Default for WatchdogConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            check_interval_secs: 60,
            orphan_grace_secs: 120,
            request_silent_secs: 1_800,
            stale_acceptance_secs: 86_400,
            action_started_secs: 3_600,
        }
    }
}

impl WatchdogConfig {
    /// The interval between checks, never shorter than one second.
    pub fn check_interval(&self) -> Duration {
        Duration::from_secs(self.check_interval_secs.max(1))
    }
}

/// One `[[tokens]]` entry: a bearer token and the person it names. Exactly
/// one of `token` / `token_sha256` is set.
#[derive(Clone, Deserialize)]
pub struct TokenConfig {
    pub person: Name,
    /// Plaintext bearer token. Dev only: prefer `token_sha256` anywhere real.
    #[serde(default)]
    pub token: Option<String>,
    /// Lowercase or uppercase hex SHA-256 of the bearer token.
    #[serde(default)]
    pub token_sha256: Option<String>,
}

fn default_ping_secs() -> u64 {
    SSE_PING_SECS
}

/// The default `presence_grace_secs`: two and a half of the bridge's 60 s
/// heartbeat intervals, so one late or lost heartbeat does not flap presence.
pub const DEFAULT_PRESENCE_GRACE_SECS: u64 = 150;

fn default_presence_grace_secs() -> u64 {
    DEFAULT_PRESENCE_GRACE_SECS
}

fn default_presence_disconnected_secs() -> u64 {
    crate::continuity::PRESENCE_DISCONNECTED_SECS
}

fn default_lease_secs() -> u64 {
    crate::continuity::LEASE_SECS
}

impl ServerConfig {
    /// A config for tests and embedding: `memory:` store,
    /// the given roster and tokens.
    pub fn new(roster: RosterConfig, tokens: Vec<TokenConfig>) -> Self {
        Self {
            former_triggers: Default::default(),
            name: None,
            parent: None,
            database_url: crate::storage::MEMORY_URL.into(),
            locale: Locale::default(),
            seat_duty_policy: SeatDutyPolicy::default(),
            seat_policy: SeatPolicyConfig::default(),
            former_delegation: None,
            service_run_limit: None,
            owners: Vec::new(),
            sse_ping_secs: SSE_PING_SECS,
            presence_grace_secs: DEFAULT_PRESENCE_GRACE_SECS,
            presence_disconnected_secs: default_presence_disconnected_secs(),
            lease_secs: default_lease_secs(),
            roster,
            tokens,
            watchdog: WatchdogConfig::default(),
        }
    }

    /// A schedule or webhook that is still configured would stop without a
    /// word, so the server does not start with one.
    pub(super) fn check_former_triggers(&self) -> Result<(), ConfigError> {
        let former = &self.former_triggers;
        if former.schedules.is_empty() && former.webhooks.is_empty() {
            return Ok(());
        }
        Err(ConfigError::Invalid(
            "this version runs no triggers.schedules and receives no triggers.webhooks: enact \
             a standing order instead, or let the host send the message, and remove them here"
                .into(),
        ))
    }

    pub(super) fn has_former_delegation(&self) -> bool {
        self.former_delegation.is_some()
    }

    pub(super) fn effective_service_run_limit(&self) -> u8 {
        self.service_run_limit
            .or(self
                .former_delegation
                .and_then(|d| d.max_children)
                .map(|n| n.min(8)))
            .unwrap_or(8)
    }

    /// The checks on the timing keys alone: what a server built with its own
    /// authentication and roster still reads from the configuration.
    pub fn validate_intervals(&self) -> Result<(), ConfigError> {
        if self.sse_ping_secs == 0 {
            return Err(ConfigError::Invalid(
                "sse_ping_secs must be at least 1".into(),
            ));
        }
        if self.presence_grace_secs == 0 {
            return Err(ConfigError::Invalid(
                "presence_grace_secs must be at least 1".into(),
            ));
        }
        if self.presence_disconnected_secs == 0 {
            return Err(ConfigError::Invalid(
                "presence_disconnected_secs must be at least 1".into(),
            ));
        }
        if self.lease_secs <= self.presence_disconnected_secs {
            return Err(ConfigError::Invalid(format!(
                "lease_secs ({}) must exceed presence_disconnected_secs ({})",
                self.lease_secs, self.presence_disconnected_secs
            )));
        }
        Ok(())
    }

    /// This Senate's name: `name`, or [`DEFAULT_SENATE_NAME`].
    pub fn senate_name(&self) -> Name {
        self.name.clone().unwrap_or_else(|| {
            Name::new(DEFAULT_SENATE_NAME).unwrap_or_else(|_| unreachable!("a valid name"))
        })
    }

    /// Every check: the timing keys, the Senate's name, the roster's rules,
    /// and that each token names a person in the roster.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.check_former_triggers()?;
        self.validate_intervals()?;
        crate::check_not_keyword(self.senate_name().as_str(), "a Senate")
            .map_err(|e| ConfigError::Invalid(e.to_string()))?;
        let roster = self.roster()?;
        for token in &self.tokens {
            token.digest()?;
            if roster.principal(&token.person).is_none() {
                return Err(ConfigError::Invalid(format!(
                    "a token names {}, who is not in the roster",
                    token.person
                )));
            }
        }
        Ok(())
    }

    /// The configured roster, with the roster's own rules applied (people
    /// listed once, each agent run by one listed person, one name for one
    /// senator) and the Speaker read against `parent` (see
    /// [`ServerConfig::roster_with`]). A Speaker named like the built-in
    /// session's default name (`secretary`) is taken to be the built-in
    /// session: whether it runs is the daemon's to say, at start.
    pub fn roster(&self) -> Result<Roster, ConfigError> {
        let default = crate::engine::office::default_built_in_name();
        let assumed = self
            .roster
            .speaker
            .as_ref()
            .filter(|s| s.id.senate().is_none() && s.id.name() == &default)
            .map(|_| default);
        self.roster_with(assumed)
    }

    /// The configured roster as it runs beside the built-in session
    /// `built_in` (`None`: it does not run): the Speaker read against
    /// `parent` (a Senate path must be the parent's; a bare name is the
    /// parent's senator when there is a parent), and the built-in session
    /// seated, the Speaker when nothing names one.
    pub fn roster_with(&self, built_in: Option<SenatorName>) -> Result<Roster, ConfigError> {
        crate::engine::office::settle(
            self.roster.clone(),
            self.parent.as_ref(),
            built_in,
            self.locale,
        )
        .map(|(roster, _)| roster)
        .map_err(|e| match e {
            ConfigError::Invalid(message) => ConfigError::Invalid(format!("roster: {message}")),
        })
    }

    pub fn sse_ping_interval(&self) -> Duration {
        Duration::from_secs(self.sse_ping_secs)
    }

    pub fn presence_grace(&self) -> Duration {
        Duration::from_secs(self.presence_grace_secs)
    }

    pub(crate) fn lease_timing(&self) -> crate::engine::actors::lease::LeaseTiming {
        crate::engine::actors::lease::LeaseTiming {
            disconnected: Duration::from_secs(self.presence_disconnected_secs),
            lease: Duration::from_secs(self.lease_secs),
        }
    }
}

impl TokenConfig {
    /// A plaintext token naming `person`.
    pub fn with_token(person: Name, token: impl Into<String>) -> Self {
        Self {
            person,
            token: Some(token.into()),
            token_sha256: None,
        }
    }

    /// The SHA-256 of this token, from whichever form is configured.
    pub(crate) fn digest(&self) -> Result<[u8; 32], ConfigError> {
        match (&self.token, &self.token_sha256) {
            (Some(token), None) if !token.is_empty() => Ok(crate::engine::auth::sha256(token)),
            (None, Some(hex_digest)) => {
                let bytes = hex::decode(hex_digest.trim()).map_err(|e| {
                    ConfigError::Invalid(format!(
                        "token for {}: token_sha256 is not hex: {e}",
                        self.person
                    ))
                })?;
                bytes.try_into().map_err(|_| {
                    ConfigError::Invalid(format!(
                        "token for {}: token_sha256 must be 32 bytes (64 hex chars)",
                        self.person
                    ))
                })
            }
            (Some(_), None) => Err(ConfigError::Invalid(format!(
                "token for {}: token is empty",
                self.person
            ))),
            _ => Err(ConfigError::Invalid(format!(
                "token for {}: set exactly one of token or token_sha256",
                self.person
            ))),
        }
    }
}

impl fmt::Debug for ServerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerConfig")
            .field("database_url", &redact_url(&self.database_url))
            .field("sse_ping_secs", &self.sse_ping_secs)
            .field("presence_grace_secs", &self.presence_grace_secs)
            .field(
                "presence_disconnected_secs",
                &self.presence_disconnected_secs,
            )
            .field("lease_secs", &self.lease_secs)
            .field("locale", &self.locale)
            .field("seat_duty_policy", &self.seat_duty_policy)
            .field("seat_policy", &self.seat_policy)
            .field("service_run_limit", &self.service_run_limit)
            .field("owners", &self.owners)
            .field("roster", &self.roster)
            .field("tokens", &self.tokens)
            .field("watchdog", &self.watchdog)
            .finish()
    }
}

impl fmt::Debug for TokenConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokenConfig")
            .field("person", &self.person)
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field(
                "token_sha256",
                &self.token_sha256.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

/// Omit the entire query and fragment (which may hold credentials)
/// and hide the password in a URL's user info:
/// `scheme://user:secret@host/path` → `scheme://user:***@host/path`.
pub fn redact_url(url: &str) -> String {
    let url = url.split_once(['?', '#']).map_or(url, |(base, _)| base);
    let Some((scheme, rest)) = url.split_once("://") else {
        return url.to_string();
    };
    let Some((userinfo, host)) = rest.rsplit_once('@') else {
        return url.to_string();
    };
    match userinfo.split_once(':') {
        Some((user, _)) => format!("{scheme}://{user}:***@{host}"),
        None => url.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn name(s: &str) -> Name {
        Name::new(s).unwrap()
    }

    /// A schedule that an older version ran must not stop without a word.
    #[test]
    fn a_configured_trigger_is_refused_and_an_empty_section_is_not() {
        use serde_json::json;

        let read = |triggers| -> ServerConfig {
            let config = json!({"database_url": "memory:", "triggers": triggers});
            serde_json::from_value(config).unwrap()
        };
        // Both as 0.9.2 read them.
        let nightly = json!({"name": "nightly", "committee": "open", "cron": "0 3 * * *",
            "timezone": "UTC", "prompt": "look", "dedupe_window_secs": 60});
        let ci = json!({"name": "ci", "committee": "open", "template": "{{body}}",
            "secret_env": "CI_SECRET"});
        for triggers in [json!({"schedules": [nightly]}), json!({"webhooks": [ci]})] {
            let config = read(triggers);
            let refused = config.validate().unwrap_err().to_string();
            assert!(refused.contains("standing order"), "{refused}");
        }
        for triggers in [json!({}), json!({"schedules": [], "webhooks": []})] {
            read(triggers).check_former_triggers().unwrap();
        }
    }

    #[test]
    fn service_limit_is_independent_only_when_configured() {
        use serde_json::json;

        let mut config = ServerConfig::new(RosterConfig::default(), vec![]);
        assert_eq!(config.effective_service_run_limit(), 8);
        for (children, legacy) in [(0, 0), (2, 2), (255, 8)] {
            // A section that 0.5.0 read, whole.
            let mut wire = json!({
                "database_url": "memory:",
                "delegation": {"max_children": children, "ttl_seconds": 60}
            });
            config = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(config.service_run_limit, None);
            assert_eq!(config.effective_service_run_limit(), legacy);
            for limit in [0, 1, 9, 255] {
                wire["service_run_limit"] = json!(limit);
                config = serde_json::from_value(wire.clone()).unwrap();
                assert_eq!(config.effective_service_run_limit(), limit);
            }
            for invalid in [json!(-1), json!(256), json!("8")] {
                wire["service_run_limit"] = invalid;
                assert!(serde_json::from_value::<ServerConfig>(wire.clone()).is_err());
            }
        }
        let wire = json!({"database_url": "memory:", "delegation": {"ttl_seconds": 60}});
        config = serde_json::from_value(wire).unwrap();
        assert_eq!(config.effective_service_run_limit(), 8);
    }

    #[test]
    fn debug_redacts_secrets() {
        let mut config = ServerConfig::new(
            RosterConfig::default(),
            vec![TokenConfig::with_token(name("alice"), "s3cret-token")],
        );
        config.database_url =
            "postgres://senate:pw@db:5432/senate?password=hidden&token=abc@xyz".into();
        assert_eq!(redact_url("sqlite:log?token=secret"), "sqlite:log");
        let debug = format!("{config:?}");
        assert!(!debug.contains("s3cret-token"), "{debug}");
        assert!(!debug.contains(":pw@"), "{debug}");
        assert!(
            !debug.contains("hidden") && !debug.contains("abc@xyz"),
            "{debug}"
        );
        assert!(debug.contains("postgres://senate:***@db:5432/senate"));
    }
}
