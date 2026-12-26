//! A daemon-owned message source. The committee writer is the durable
//! idempotency boundary; the registry holds only the last status per trigger.
use super::{ServerHub, orders::correct_next};
use crate::engine::config::ConfigError;
use crate::{
    Address, EventId, NewEvent,
    trigger::{Config, Cron, Schedule, Target},
};
use chrono::{DateTime, TimeDelta, Timelike, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::sync::Mutex;
#[cfg(feature = "host")]
use {
    crate::trigger::{Admin, Row, Webhook, event_name, render},
    ring::hmac,
    std::collections::BTreeMap,
};

#[derive(Default, Deserialize, Serialize)]
struct Status {
    last: Option<DateTime<Utc>>,
    success: Option<DateTime<Utc>>,
    outcome: Option<String>,
    next: Option<DateTime<Utc>>,
    /// See [`correct_next`]. Cleared when a tick posts something new.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    counted: Option<DateTime<Utc>>,
    calendar: Option<String>,
}

#[cfg(feature = "host")]
struct Hook {
    spec: Webhook,
    key: Option<hmac::Key>,
    token_digest: Option<[u8; 32]>,
}

pub struct Triggers {
    hub: Arc<ServerHub>,
    schedules: Vec<(Schedule, Cron)>,
    #[cfg(feature = "host")]
    hooks: BTreeMap<String, Hook>,
    gate: Mutex<()>,
}

impl Triggers {
    pub(crate) fn new(config: &Config, hub: Arc<ServerHub>) -> Result<Self, ConfigError> {
        let locale = hub.locale();
        config.validate(locale).map_err(ConfigError::Invalid)?;
        let schedules = config
            .schedules
            .iter()
            .map(|s| {
                Cron::parse(&s.cron)
                    .map(|cron| (s.clone(), cron))
                    .ok_or_else(|| ConfigError::Invalid(s.target.name.clone()))
            })
            .collect::<Result<_, _>>()?;
        // Validate enabled secrets even without the HTTP receiver.
        #[cfg(not(feature = "host"))]
        config.check_secrets(locale).map_err(ConfigError::Invalid)?;
        #[cfg(feature = "host")]
        let mut hooks = BTreeMap::new();
        #[cfg(feature = "host")]
        for w in &config.webhooks {
            let secret = w
                .target
                .enabled
                .then(|| w.secret(locale))
                .transpose()
                .map_err(ConfigError::Invalid)?;
            let key = secret
                .as_ref()
                .map(|s| hmac::Key::new(hmac::HMAC_SHA256, s));
            let token_digest = secret.as_ref().map(|s| {
                use sha2::Digest;
                sha2::Sha256::digest(s).into()
            });
            hooks.insert(
                w.target.name.clone(),
                Hook {
                    spec: w.clone(),
                    key,
                    token_digest,
                },
            );
        }
        Ok(Self {
            hub,
            schedules,
            #[cfg(feature = "host")]
            hooks,
            gate: Mutex::new(()),
        })
    }

    fn status_key(source: &str, name: &str) -> String {
        format!("trigger:{source}:{name}")
    }
    async fn status(&self, source: &str, name: &str) -> anyhow::Result<Status> {
        Ok(self
            .hub
            .store
            .registry_value(&Self::status_key(source, name))
            .await?
            .map(serde_json::from_value)
            .transpose()?
            .unwrap_or_default())
    }
    async fn save(&self, source: &str, name: &str, s: &Status) -> anyhow::Result<()> {
        Ok(self
            .hub
            .store
            .put_registry(
                &Self::status_key(source, name),
                Some(serde_json::to_value(s)?),
            )
            .await?)
    }

    async fn post(
        &self,
        t: &Target,
        stamp: Value,
        body: String,
        id: EventId,
    ) -> anyhow::Result<crate::Appended> {
        let recipient = match &t.to {
            Address::Senator(name) => {
                Address::Senator(self.hub.primary_name(name, &t.committee).await?)
            }
            addr => addr.clone(),
        };
        let event = NewEvent::new(
            t.committee.clone(),
            t.kind.clone(),
            Address::Other(format!("trigger::{}", t.name)),
            body,
        )
        .with_id(id)
        .to(recipient)
        .with_meta("trigger", stamp);
        let owed = self.hub.owed(&event.committee, &event.id);
        let appended = self.hub.commit(event).await?;
        self.hub.triage_deterministic_root(&appended.event).await?;
        self.hub.note_offline_child_hold(&appended.event).await?;
        owed.settled();
        Ok(appended)
    }

    async fn schedule(
        &self,
        s: &Schedule,
        state: &mut Status,
        when: DateTime<Utc>,
        manual: bool,
    ) -> anyhow::Result<&'static str> {
        let now = Utc::now();
        // A success far in the future was stored by a wrong clock.
        if state.success.is_some_and(|last| {
            (now - last).abs() < TimeDelta::seconds(s.dedupe_window_secs.into())
        }) {
            state.last = Some(now);
            state.outcome = Some("cooldown".into());
            return Ok("cooldown");
        }
        let id = if manual {
            EventId::new()
        } else {
            EventId::derived(
                when.timestamp_millis() as u64,
                &format!("schedule:{}", s.target.name),
            )
        };
        let delivery = if manual {
            id.to_string()
        } else {
            when.to_rfc3339()
        };
        let result = self
            .post(
                &s.target,
                json!({"type":"schedule","name":s.target.name,"delivery_id":delivery}),
                s.prompt.clone(),
                id,
            )
            .await;
        state.last = Some(now);
        state.outcome = Some(if result.is_ok() { "posted" } else { "failed" }.into());
        let appended = result?;
        state.success = Some(appended.event.ts);
        if !manual && !appended.duplicate {
            state.counted = None;
        }
        Ok("posted")
    }

    async fn tick_one(&self, s: &Schedule, cron: &Cron, now: DateTime<Utc>) -> anyhow::Result<()> {
        let _lock = self.gate.lock().await;
        let name = &s.target.name;
        let mut status = self.status("schedule", name).await?;
        let calendar = format!("{} {} {}", s.cron, s.timezone, s.target.committee);
        if status.calendar.as_ref() != Some(&calendar) {
            status.next = None;
            status.counted = None;
        }
        let corrected = correct_next(
            &mut status.next,
            &mut status.counted,
            status.success,
            now,
            |t| cron.next(t, s.timezone),
        );
        let reset = status.next.is_none();
        if reset {
            let minute = now
                .with_second(0)
                .and_then(|t| t.with_nanosecond(0))
                .ok_or_else(|| anyhow::anyhow!("invalid minute"))?;
            status.next = cron.next(minute - TimeDelta::seconds(1), s.timezone);
            status.calendar = Some(calendar);
        }
        if let Some(due) = status.next.filter(|due| *due <= now) {
            let result = self.schedule(s, &mut status, due, false).await;
            // Coalesce a daemon outage into one occurrence. Retry a failed
            // append at the next minute with the same writer id.
            if result.is_ok() {
                status.next = cron.next(now, s.timezone);
            }
            self.save("schedule", name, &status).await?;
            result?;
        } else if reset || corrected {
            self.save("schedule", name, &status).await?;
        }
        Ok(())
    }

    async fn tick(&self, now: DateTime<Utc>) {
        for (schedule, cron) in &self.schedules {
            if schedule.target.enabled
                && let Err(error) = self.tick_one(schedule, cron, now).await
            {
                tracing::warn!(name=%schedule.target.name, %error, "schedule failed");
            }
        }
    }

    pub(crate) async fn start(self: &Arc<Self>) -> Option<tokio::task::JoinHandle<()>> {
        if !self.schedules.iter().any(|(s, _)| s.target.enabled) {
            return None;
        }
        // Publish the initial cursor/status before the first list request.
        let mut minute = Utc::now();
        self.tick(minute).await;
        let engine = self.clone();
        Some(tokio::spawn(async move {
            loop {
                let boundary = (minute.timestamp().div_euclid(60) + 1) * 60_000;
                let delay = (boundary - Utc::now().timestamp_millis()).clamp(0, 60_000);
                tokio::time::sleep(std::time::Duration::from_millis(delay as u64)).await;
                minute = Utc::now();
                engine.tick(minute).await;
            }
        }))
    }
}

#[cfg(feature = "host")]
impl Triggers {
    async fn webhook(
        &self,
        hook: &Hook,
        event: &str,
        data: &Value,
        delivery: &str,
        digest: Option<&str>,
    ) -> anyhow::Result<&'static str> {
        let w = &hook.spec;
        if !w.events.is_empty() && !w.events.iter().any(|e| e == event) {
            return Ok("filtered");
        }
        let body =
            render(&w.template, event, data).ok_or_else(|| anyhow::anyhow!("invalid template"))?;
        let _lock = self.gate.lock().await;
        let name = &w.target.name;
        let mut stamp = json!({"type":"webhook","name":name,"delivery_id":delivery});
        if let Some(digest) = digest {
            stamp["payload_sha256"] = json!(digest);
        }
        let result = self.post(&w.target, stamp, body, EventId::new()).await;
        let outcome = match &result {
            Ok(a) if a.duplicate => "duplicate",
            Ok(_) => "posted",
            Err(_) => "failed",
        };
        let status = Status {
            last: Some(Utc::now()),
            outcome: Some(outcome.into()),
            ..Status::default()
        };
        self.save("webhook", name, &status).await?;
        result?;
        Ok(outcome)
    }

    async fn admin(&self, cmd: Admin, person: &crate::Name) -> anyhow::Result<Value> {
        let l = self.hub.locale();
        let unavailable =
            || anyhow::anyhow!(l.pick("触发器不存在或未启用", "trigger is missing or disabled"));
        match cmd {
            Admin::List => {
                let mut rows = Vec::new();
                let mut left_out = false;
                for (source, t, definition) in self
                    .schedules
                    .iter()
                    .map(|(s, _)| ("schedule", &s.target, format!("{} {}", s.cron, s.timezone)))
                    .chain(self.hooks.values().map(|h| {
                        (
                            "webhook",
                            &h.spec.target,
                            format!("/v1/webhooks/{}", h.spec.target.name),
                        )
                    }))
                {
                    // Not in reach, whoever else may read it.
                    if !self
                        .hub
                        .roster_now()
                        .can_read_committee(person, &t.committee)
                    {
                        continue;
                    }
                    match self.hub.may_see(person, &t.committee, None).await {
                        Ok(true) => {}
                        Ok(false) => continue,
                        // One committee that cannot say who may read it does
                        // not hide the triggers of the others.
                        Err(error) => {
                            tracing::warn!(trigger = %t.name, committee = %t.committee, %error, "trigger left out of the list");
                            left_out = true;
                            continue;
                        }
                    }
                    let state = self.status(source, &t.name).await?;
                    rows.push(Row {
                        name: t.name.clone(),
                        source: source.into(),
                        definition,
                        target: t.committee.clone(),
                        to: t.to.clone(),
                        enabled: t.enabled,
                        last: state.last,
                        outcome: state.outcome,
                        next: state.next.filter(|_| t.enabled),
                    });
                }
                // An empty list would say that there are none.
                if left_out && rows.is_empty() {
                    anyhow::bail!(l.pick(
                        "暂时无法读取触发器列表，请稍后重试",
                        "the triggers cannot be listed now; try again later"
                    ));
                }
                Ok(serde_json::to_value(rows)?)
            }
            Admin::Run { name } => {
                let (s, _) = self
                    .schedules
                    .iter()
                    .find(|(s, _)| s.target.name == name && s.target.enabled)
                    .ok_or_else(unavailable)?;
                let _lock = self.gate.lock().await;
                let mut status = self.status("schedule", &name).await?;
                let outcome = self.schedule(s, &mut status, Utc::now(), true).await;
                self.save("schedule", &name, &status).await?;
                Ok(json!(outcome?))
            }
            Admin::Send { name, payload } => {
                let h = self
                    .hooks
                    .get(&name)
                    .filter(|h| h.spec.target.enabled)
                    .ok_or_else(unavailable)?;
                let event = event_name(None, &payload);
                Ok(json!(
                    self.webhook(h, event, &payload, &EventId::new().to_string(), None)
                        .await?
                ))
            }
        }
    }

    pub fn has_hooks(&self) -> bool {
        !self.hooks.is_empty()
    }
    pub async fn manage(
        &self,
        command: Admin,
        person: &crate::engine::ops::Person,
    ) -> Result<Value, crate::engine::ApiFailure> {
        if !person.machine_local() && !matches!(command, Admin::List) {
            return Err(crate::engine::ApiFailure::not_found("no such route"));
        }
        self.admin(command, &person.0)
            .await
            .map_err(|e| crate::engine::ApiFailure::bad_request(e.to_string()))
    }

    /// Authenticate the original payload before decoding JSON. The host preserves duplicate fields.
    pub async fn receive(
        &self,
        name: &str,
        fields: &[(&str, &[u8])],
        body: &[u8],
    ) -> Result<Value, crate::engine::ApiFailure> {
        use crate::engine::ApiFailure;
        use sha2::{Digest, Sha256};
        use subtle::ConstantTimeEq;
        let hook = self
            .hooks
            .get(name)
            .filter(|h| h.spec.target.enabled)
            .ok_or_else(|| ApiFailure::not_found("no such route"))?;
        let accepted = [
            "x-hub-signature-256",
            "x-senate-signature-256",
            "x-gitlab-token",
        ];
        let mut signatures =
            fields
                .iter()
                .copied()
                .filter(|(key, _)| match hook.spec.signature_header.as_deref() {
                    Some(custom) => key.eq_ignore_ascii_case(custom),
                    None => accepted
                        .iter()
                        .any(|candidate| key.eq_ignore_ascii_case(candidate)),
                });
        let valid = match (signatures.next(), signatures.next()) {
            (Some((key, value)), None) if key.eq_ignore_ascii_case("x-gitlab-token") => {
                let supplied: [u8; 32] = Sha256::digest(value).into();
                hook.token_digest
                    .is_some_and(|expected| expected.ct_eq(&supplied).into())
            }
            (Some((_, value)), None) => {
                let mut mac = [0; 32];
                value
                    .strip_prefix(b"sha256=")
                    .is_some_and(|raw| hex::decode_to_slice(raw, &mut mac).is_ok())
                    && hook
                        .key
                        .as_ref()
                        .is_some_and(|key| hmac::verify(key, body, &mac).is_ok())
            }
            _ => false,
        };
        if !valid {
            return Err(ApiFailure::new(
                401u16,
                "unauthorized",
                "invalid webhook credentials",
            ));
        }
        let data: Value =
            serde_json::from_slice(body).map_err(|_| ApiFailure::bad_request("invalid JSON"))?;
        let header = |names: &[&str]| -> Result<Option<&str>, ApiFailure> {
            let mut values = fields
                .iter()
                .copied()
                .filter(|(key, _)| names.iter().any(|n| key.eq_ignore_ascii_case(n)));
            let first = values
                .next()
                .map(|(_, v)| {
                    if v.is_empty()
                        || v.len() > 256
                        || !v.iter().all(|b| (32..=126).contains(b) || *b == b'\t')
                    {
                        return Err(ApiFailure::bad_request("invalid webhook header"));
                    }
                    std::str::from_utf8(v)
                        .map_err(|_| ApiFailure::bad_request("invalid webhook header"))
                })
                .transpose()?;
            if values.next().is_some() {
                return Err(ApiFailure::bad_request("ambiguous webhook headers"));
            }
            Ok(first)
        };
        let event = event_name(
            header(&["x-github-event", "x-gitlab-event", "x-senate-event"])?,
            &data,
        );
        let digest = hex::encode(Sha256::digest(body));
        let delivery = header(&[
            "x-github-delivery",
            "x-senate-delivery",
            "x-gitlab-event-uuid",
        ])?
        .unwrap_or(&digest);
        let result = self
            .webhook(hook, event, &data, delivery, Some(&digest))
            .await
            .map_err(|e| {
                tracing::error!(%name,%e,"webhook append failed");
                ApiFailure::new(503u16, "unavailable", "webhook delivery unavailable")
            })?;
        Ok(json!({"outcome":result}))
    }
}
