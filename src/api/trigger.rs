//! Administrator-defined message sources and their management protocol.
mod cron;
mod template;
pub use cron::Cron;
pub use template::{event_name, render};

use crate::{Address, CommitteeId, Kind, Locale};
use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, path::PathBuf};

pub const BODY_LIMIT: usize = 256 * 1024;
pub const ADMIN_PATH: &str = "/v1/triggers/admin";
fn chair() -> Address {
    Address::Chair
}
fn request() -> Kind {
    Kind::Request
}
fn enabled() -> bool {
    true
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct Config {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub schedules: Vec<Schedule>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub webhooks: Vec<Webhook>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct Target {
    pub name: String,
    pub committee: CommitteeId,
    #[serde(default = "chair")]
    pub to: Address,
    #[serde(default = "request")]
    pub kind: Kind,
    #[serde(default = "enabled")]
    pub enabled: bool,
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Schedule {
    #[serde(flatten)]
    pub target: Target,
    pub cron: String,
    #[serde(default)]
    pub timezone: Tz,
    pub prompt: String,
    #[serde(default)]
    pub dedupe_window_secs: u32,
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Webhook {
    #[serde(flatten)]
    pub target: Target,
    pub secret_env: Option<String>,
    pub secret_file: Option<PathBuf>,
    pub signature_header: Option<String>,
    #[serde(default)]
    pub events: Vec<String>,
    pub template: String,
}

impl Config {
    pub fn resolve_secret_files(&mut self, config_file: &std::path::Path) {
        for w in &mut self.webhooks {
            if let Some(path) = &mut w.secret_file
                && path.is_relative()
                && let Some(dir) = config_file.parent()
            {
                *path = dir.join(&*path);
            }
        }
    }

    pub fn check_secrets(&self, locale: Locale) -> Result<(), String> {
        for w in self.webhooks.iter().filter(|w| w.target.enabled) {
            w.secret(locale)?;
        }
        Ok(())
    }

    pub fn validate(&self, l: Locale) -> Result<(), String> {
        let mut names = BTreeSet::new();
        for t in self
            .schedules
            .iter()
            .map(|s| &s.target)
            .chain(self.webhooks.iter().map(|w| &w.target))
        {
            if t.name.is_empty()
                || t.name.len() > 64
                || !t
                    .name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
                || !names.insert(&t.name)
            {
                return Err(l
                    .pick("触发器名称无效或重复", "invalid or duplicate trigger name")
                    .into());
            }
            if !matches!(
                t.to,
                Address::Chair | Address::Speaker | Address::Senator(_)
            ) || !matches!(t.kind, Kind::Request | Kind::Question | Kind::Note)
                || crate::is_conference_stream(&t.committee)
            {
                return Err(format!(
                    "{}: {}",
                    t.name,
                    l.pick("无效的触发目标或消息类型", "invalid trigger target or kind")
                ));
            }
        }
        for s in &self.schedules {
            if s.prompt.trim().is_empty()
                || Cron::parse(&s.cron)
                    .and_then(|c| c.next(Utc::now(), s.timezone))
                    .is_none()
            {
                return Err(format!(
                    "{}: {}",
                    s.target.name,
                    l.pick("无效的 cron 或空提示词", "invalid cron or empty prompt")
                ));
            }
        }
        for w in &self.webhooks {
            let source_ok = match (&w.secret_env, &w.secret_file) {
                (Some(env), None) => !env.is_empty() && !env.contains(['=', '\0']),
                (None, Some(path)) => !path.as_os_str().is_empty(),
                _ => false,
            };
            if !source_ok
                || w.signature_header.as_ref().is_some_and(|h| {
                    h.is_empty() || !h.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
                })
                || w.template.len() > 8192
                || w.template.trim().is_empty()
                || !template::valid(&w.template)
            {
                return Err(format!(
                    "{}: {}",
                    w.target.name,
                    l.pick(
                        "无效的密钥来源、签名头或模板",
                        "invalid secret source, signature header or template"
                    )
                ));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum Admin {
    List,
    Run {
        name: String,
    },
    Send {
        name: String,
        payload: serde_json::Value,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Row {
    pub name: String,
    pub source: String,
    pub definition: String,
    pub target: CommitteeId,
    pub to: Address,
    pub enabled: bool,
    pub last: Option<DateTime<Utc>>,
    pub outcome: Option<String>,
    pub next: Option<DateTime<Utc>>,
}

impl Webhook {
    /// File secrets may end in a single line terminator. Errors never carry
    /// the credential, even for non-Unicode environment values.
    pub fn secret(&self, locale: Locale) -> Result<Vec<u8>, String> {
        use std::io::Read;
        let secret = if let Some(env) = &self.secret_env {
            std::env::var(env).ok().map(String::into_bytes)
        } else {
            self.secret_file.as_ref().and_then(|p| {
                let mut s = Vec::new();
                std::fs::File::open(p)
                    .ok()?
                    .take(65537)
                    .read_to_end(&mut s)
                    .ok()?;
                if s.ends_with(b"\n") {
                    s.pop();
                    if s.ends_with(b"\r") {
                        s.pop();
                    }
                }
                Some(s)
            })
        };
        secret
            .filter(|s| !s.is_empty() && s.len() <= 65536)
            .ok_or_else(|| {
                format!(
                    "{}: {}",
                    self.target.name,
                    locale.pick(
                        "无法读取有效的 webhook 密钥",
                        "cannot read a valid webhook secret"
                    )
                )
            })
    }
}
