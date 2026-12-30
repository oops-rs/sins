//! Listener-free organization setup. Only an explicit SQLite file opts into storage.
mod client;
mod storage;

use super::{
    ConfigError, Credentials, Kernel, Senate, ServerConfig, ServerError, ServiceExecutionPolicy,
    ServiceSpeakerPolicy, ServiceWork, StaticTokens, TokenConfig,
    service::{DelegatedWork, ServiceExecutor, TaskWork},
};
use crate::{CommitteeId, Name, Principal, PrincipalKind, RosterConfig, SeatedAgent, SenatorName};
use std::{path::PathBuf, sync::Arc};

/// Define a Senate with a local roster and in-memory credentials.
/// No listener, workspace search, admin handle or background executor is installed.
/// [Self::convene] consumes the charter and reports any configuration errors.
///
/// ```no_run
/// use sins::prelude::*;
/// # async fn example() -> Result<(),Box<dyn std::error::Error>> {
/// let who = Credentials::generate()?;
/// let senate = Senate::charter("demo")
///     .person("alice", &who)
///     .appoint_speaker("alice")
///     .convene()
///     .await?;
/// assert_eq!(senate.client().identify(&who).await?.as_str(), "alice");
/// // Leaving scope initiates shutdown. Use senate.adjourn().await? to wait.
/// # Ok(()) }
/// ```
#[must_use = "call convene to start the Senate"]
pub struct Charter {
    config: Result<Definition, ConfigError>,
}

struct Definition {
    identity: Option<crate::SenateId>,
    config: ServerConfig,
    path: Option<PathBuf>,
    routes: Vec<(CommitteeId, SenatorName)>,
    mandates: super::MandateRegistry,
}

fn invalid(reason: impl ToString) -> ConfigError {
    ConfigError::Invalid(reason.to_string())
}

impl Kernel {
    /// Draft a [Charter]. The Senate starts only when [Charter::convene] succeeds.
    pub fn charter(name: &str) -> Charter {
        Charter::new(name)
    }
}

impl Charter {
    /// Start a new definition. The default store is private to each kernel.
    pub fn new(name: &str) -> Self {
        let config = crate::senate::senate_name(name)
            .map_err(invalid)
            .map(|name| {
                let mut config = ServerConfig::new(RosterConfig::default(), vec![]);
                config.name = Some(name);
                Definition {
                    config,
                    path: None,
                    identity: None,
                    routes: vec![],
                    mandates: Default::default(),
                }
            });
        Self { config }
    }

    fn configure(self, apply: impl FnOnce(&mut Definition) -> Result<(), ConfigError>) -> Self {
        Self {
            config: self.config.and_then(|mut def| {
                apply(&mut def)?;
                Ok(def)
            }),
        }
    }

    /// Pin an existing identity during a trusted migration or recovery.
    /// This grants no authority and imports no history or treaties.
    pub fn identity(self, id: crate::SenateId) -> Self {
        self.configure(|def| {
            if def.identity.replace(id).is_some() {
                return Err(invalid("choose one Senate ID"));
            }
            Ok(())
        })
    }

    /// Use an absolute database file path in a host-selected, existing directory.
    /// The application owns directory selection and access consent.
    pub fn sqlite(self, path: impl Into<PathBuf>) -> Self {
        self.configure(|def| {
            if def.path.replace(path.into()).is_some() {
                return Err(invalid("choose one SQLite file"));
            }
            Ok(())
        })
    }

    fn register(self, handle: &str, kind: PrincipalKind, credentials: &Credentials) -> Self {
        self.configure(|def| {
            let person = Name::new(handle).map_err(invalid)?;
            let digest = super::auth::sha256(credentials.registration_token()?);
            def.config
                .roster
                .principals
                .push(Principal::of_kind(person.clone(), kind));
            def.config.tokens.push(TokenConfig {
                person,
                token: None,
                token_sha256: Some(hex::encode(digest)),
            });
            Ok(())
        })
    }

    /// Register a human principal with a single credential.
    pub fn person(self, handle: &str, credentials: &Credentials) -> Self {
        self.register(handle, PrincipalKind::Person, credentials)
    }

    /// Register a non-human principal. Dispatch and execution need separate grants.
    pub fn service(self, handle: &str, credentials: &Credentials) -> Self {
        self.register(handle, PrincipalKind::Service, credentials)
    }

    /// Bind a primary agent name to a registered principal.
    pub fn agent(self, name: &str, owner: &str) -> Self {
        self.configure(|def| {
            def.config.roster.agents.push(SeatedAgent::new(
                name.parse().map_err(invalid)?,
                Name::new(owner).map_err(invalid)?,
            ));
            Ok(())
        })
    }

    /// Explicitly appoint a local principal or agent by its bare name.
    pub fn appoint_speaker(self, name: &str) -> Self {
        self.configure(|def| {
            let senator = name.parse::<SenatorName>().map_err(invalid)?;
            let id = format!("senator::{senator}").parse().map_err(invalid)?;
            if def.config.roster.speaker.replace(id).is_some() {
                return Err(invalid("choose one Speaker"));
            }
            Ok(())
        })
    }

    /// Pin one service dispatch route. This does not join or appoint a chair.
    pub fn authorize_dispatch(self, committee: &str, chair: &str) -> Self {
        self.configure(|def| {
            def.routes.push((
                CommitteeId::new(committee).map_err(invalid)?,
                chair.parse().map_err(invalid)?,
            ));
            Ok(())
        })
    }

    /// Set the maximum allowed `max_runs` for each service policy or window.
    /// Zero rejects all executor registrations. This does not grant runs,
    /// change a saved policy, or affect human delegation. Set at most once.
    pub fn service_run_limit(self, limit: u8) -> Self {
        self.configure(|def| {
            if def.config.service_run_limit.replace(limit).is_some() {
                return Err(invalid("choose one service run limit"));
            }
            Ok(())
        })
    }

    /// Register a fixed callback. All registrations require distinct
    /// policy IDs, including across fixed and task-bound modes.
    pub fn service_executor<F, Fut>(self, policy: ServiceExecutionPolicy, callback: F) -> Self
    where
        F: Fn(ServiceWork) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String, String>> + Send + 'static,
    {
        self.install_executor(Ok(ServiceExecutor::new(policy, callback)))
    }

    /// Authorize a task-bound callback. Register one per policy, reusing
    /// the same scope for multiple operations when appropriate.
    pub fn mandate<F, Fut>(self, policy: ServiceExecutionPolicy, callback: F) -> Self
    where
        F: Fn(TaskWork) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String, String>> + Send + 'static,
    {
        self.install_executor(Ok(ServiceExecutor::bound(policy, callback)))
    }

    /// Allow this chair to delegate one level to the specified workers.
    /// Parent and children spend separate slots from the same run budget.
    /// The worker set is part of the immutable policy fingerprint.
    pub fn delegable_mandate<F, Fut>(
        self,
        policy: ServiceExecutionPolicy,
        workers: impl IntoIterator<Item = SenatorName>,
        callback: F,
    ) -> Self
    where
        F: Fn(DelegatedWork) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String, String>> + Send + 'static,
    {
        self.install_executor(ServiceExecutor::delegable(policy, workers, callback))
    }

    /// Explicit finite budgets for one delegable policy. The policy ID
    /// names the family. Submit with the selected window ID and persist it.
    /// Each window has its own max_runs and the same worker restrictions.
    pub fn scheduled_mandate<F, Fut>(
        self,
        policy: ServiceExecutionPolicy,
        schedule: super::BudgetSchedule,
        workers: impl IntoIterator<Item = SenatorName>,
        callback: F,
    ) -> Self
    where
        F: Fn(DelegatedWork) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String, String>> + Send + 'static,
    {
        self.configure(|def| {
            let workers: Vec<_> = workers.into_iter().collect();
            let callback = Arc::new(callback);
            for w in schedule.windows(&policy)? {
                let mut p = policy.clone();
                p.id = w.policy_id.clone();
                p.expires_at = w.expires_at;
                let handler = Arc::clone(&callback);
                let mut executor =
                    ServiceExecutor::delegable(p, workers.iter().cloned(), move |work| {
                        handler(work)
                    })?;
                executor.window = Some(Arc::new(w));
                def.mandates.register(executor)?;
            }
            Ok(())
        })
    }

    /// Compatibility spelling for [Self::mandate].
    pub fn task_executor<F, Fut>(self, policy: ServiceExecutionPolicy, callback: F) -> Self
    where
        F: Fn(TaskWork) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String, String>> + Send + 'static,
    {
        self.mandate(policy, callback)
    }

    fn install_executor(self, executor: Result<ServiceExecutor, ConfigError>) -> Self {
        self.configure(|def| def.mandates.register(executor?))
    }

    /// Validate the declared organization before touching the filesystem.
    /// Recovered roster and policy bindings are rechecked by the kernel.
    pub async fn convene(self) -> Result<Senate, ServerError> {
        let Definition {
            config,
            path,
            identity,
            routes,
            mandates,
        } = self.config?;
        if config.roster.principals.is_empty() {
            return Err(invalid("register a person or service").into());
        }
        config.validate()?;
        let roster = config.roster_with(None)?;
        let auth = StaticTokens::new(&config.tokens)?;
        let policy = if routes.is_empty() {
            None
        } else {
            let speaker = roster
                .named_speaker()
                .ok_or_else(|| invalid("dispatch requires a local Service Speaker"))?;
            let policy = ServiceSpeakerPolicy::new(speaker.name().clone(), routes);
            policy.validate(&roster)?;
            Some(policy)
        };
        mandates.validate(
            &roster,
            policy.as_ref(),
            config.effective_service_run_limit(),
        )?;
        let store = storage::open(path.as_deref()).await?;
        let mut builder = Kernel::builder(config, store).auth(Arc::new(auth));
        if let Some(id) = identity {
            builder = builder.identity(id);
        }
        if let Some(policy) = policy {
            builder = builder.service_speaker(policy);
        }
        builder.mandates = Ok(mandates);
        builder.start_embedded().await
    }

    /// Like [Self::convene], with the [Admin](super::Admin) that a trusted host
    /// needs to appoint a chair for a service or to switch on the command chain.
    pub async fn convene_administered(
        self,
        grant: super::Administration,
    ) -> Result<(Senate, super::Admin), ServerError> {
        let senate = self.convene().await?;
        let admin = senate.admin_handle(grant);
        Ok((senate, admin))
    }

    /// Compatibility spelling for [Self::appoint_speaker].
    pub fn speaker(self, name: &str) -> Self {
        self.appoint_speaker(name)
    }

    /// Compatibility spelling for [Self::authorize_dispatch].
    pub fn allow_dispatch(self, committee: &str, chair: &str) -> Self {
        self.authorize_dispatch(committee, chair)
    }

    /// Compatibility spelling for [Self::convene].
    pub fn start(self) -> impl Future<Output = Result<Kernel, ServerError>> {
        self.convene()
    }
}
