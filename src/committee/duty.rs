//! What a senator does on a committee: its duty.
//!
//! A duty is a short description of a seat's job ("reviews the server
//! crate", "owns the macOS app"), set by a `note` carrying
//! [`meta::DUTY`] = [`DutyPayload`]. The committee's log
//! is the source of truth: the latest such note per seat wins, and an empty
//! duty clears it ([`DutyFold`]).
//!
//! Who may set a seat's duty is the server's to check, once, on append: the
//! senator itself, the person who owns it, or the committee's chair. A
//! senator's default duty lives in its bridge's local config; the bridge
//! posts it as the seat's duty when the seat has none yet.
//!
//! The duty is what the Speaker routes an unaddressed `senator::*` question
//! by ([`SeatFacts::duty`](crate::SeatFacts::duty)), and what the brief and
//! presence listings show next to each seat.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::address::Address;
use crate::event::{Event, Kind, NewEvent, meta};
use crate::ids::{CommitteeId, Seq};
use crate::locale::Locale;
use crate::senator::SenatorName;

/// The longest duty, in characters. One or two sentences; the rest belongs
/// in the brief or a checkpoint.
pub const MAX_DUTY_CHARS: usize = 300;

/// `meta["duty"]`: the duty of `senator`'s seat on the committee. Empty
/// `duty` clears it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DutyPayload {
    pub senator: SenatorName,
    #[serde(default)]
    pub duty: String,
}

impl DutyPayload {
    pub const META_KEY: &'static str = meta::DUTY;

    /// The payload of a `note` from a senator; `None` for anything else
    /// (the server refuses the key elsewhere, so nothing else is read).
    pub fn of(event: &Event) -> Option<Self> {
        if event.kind != Kind::Note || event.from.as_senator().is_none() {
            return None;
        }
        Self::from_value(event.meta.get(meta::DUTY)?)
    }

    pub fn from_value(value: &Value) -> Option<Self> {
        serde_json::from_value(value.clone()).ok()
    }

    pub fn value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }

    /// Whether the payload is sound: a duty of at most
    /// [`MAX_DUTY_CHARS`] on one line.
    pub fn check(&self) -> Result<(), String> {
        let chars = self.duty.chars().count();
        if chars > MAX_DUTY_CHARS {
            return Err(format!(
                "a duty is at most {MAX_DUTY_CHARS} characters, not {chars}"
            ));
        }
        if self.duty.contains(['\n', '\r']) {
            return Err("a duty is one line".to_owned());
        }
        Ok(())
    }

    /// The note that sets it, written `from` the setter.
    pub fn note(&self, committee: CommitteeId, from: Address) -> NewEvent {
        let body = if self.duty.is_empty() {
            format!(
                "{} has no duty set.",
                Address::senator(&self.senator).in_text()
            )
        } else {
            format!(
                "Duty of {}: {}",
                Address::senator(&self.senator).in_text(),
                self.duty
            )
        };
        NewEvent::new(committee, Kind::Note, from, body).with_meta(meta::DUTY, self.value())
    }
}

/// Normalizes a duty as given: trimmed, inner whitespace runs (newlines
/// included) folded to one space.
pub fn normalize(duty: &str) -> String {
    duty.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Canonical comparison key for duplicate-duty detection: [`normalize`],
/// lowercased, with spaces around common separators (`/`, `·`, `|`, `:`, `：`,
/// `-`, `—`, `–`, `,`, `，`) collapsed so `"project / 审批"` and `"project/审批"`
/// match without false positives on distinct duties.
pub fn dedup_key(duty: &str) -> String {
    let norm = normalize(duty).to_lowercase();
    let is_sep = |c: char| {
        matches!(
            c,
            '/' | '·' | '|' | ':' | '：' | '-' | '—' | '–' | ',' | '，'
        )
    };
    let mut out = String::with_capacity(norm.len());
    let mut chars = norm.chars().peekable();
    while let Some(c) = chars.next() {
        if c == ' ' {
            let prev_sep = out.chars().next_back().is_some_and(is_sep);
            let next_sep = chars.peek().copied().is_some_and(is_sep);
            if prev_sep || next_sep {
                continue;
            }
        }
        out.push(c);
    }
    out
}

/// How the server handles an agent taking a seat or setting a duty that matches
/// another active (non-unseated) agent's duty on the same committee.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DuplicateDutyPolicy {
    /// Do not check for duplicate duties.
    Off,
    /// Refuse any duplicate duty with `409 Conflict`.
    Reject,
    /// When all conflicting seats belong to the same owner and are offline
    /// (not `online`), automatically unseat those stale seats and admit the new
    /// one; otherwise refuse with `409 Conflict`.
    #[default]
    ReplaceOwn,
}

impl DuplicateDutyPolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Reject => "reject",
            Self::ReplaceOwn => "replace_own",
        }
    }
}

impl std::fmt::Display for DuplicateDutyPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for DuplicateDutyPolicy {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "off" => Ok(Self::Off),
            "reject" => Ok(Self::Reject),
            "replace_own" | "replace-own" => Ok(Self::ReplaceOwn),
            other => Err(format!(
                "unknown duplicate_duty policy `{other}` (expected off, reject, or replace_own)"
            )),
        }
    }
}

/// Whether this Senate asks its agents' seats to declare a duty
/// (`seat_duty_policy` in the server's configuration, told to every client
/// by `/v1/me`). People, the built-in Speaker and secretary, and the seats
/// working the Speaker's desk are never asked.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SeatDutyPolicy {
    /// Nothing is asked: a seat may have a duty or none.
    #[default]
    Off,
    /// A seat without a duty is reminded, and the Speaker does not route
    /// unaddressed questions to it. Nothing is refused.
    Warn,
    /// A new agent seat declares a duty that passes
    /// [`check_duty_quality`], and an active one does not clear it.
    Require,
}

impl SeatDutyPolicy {
    /// By reference, as serde's `skip_serializing_if` calls it.
    pub fn is_off(&self) -> bool {
        *self == Self::Off
    }

    /// Whether a missing or poor duty is refused.
    pub fn is_require(self) -> bool {
        self == Self::Require
    }

    /// The name as configured: `off`, `warn` or `require`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Warn => "warn",
            Self::Require => "require",
        }
    }
}

impl std::fmt::Display for SeatDutyPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Why [`check_duty_quality`] refused a duty.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DutyQualityReason {
    /// Nothing but whitespace.
    Empty,
    /// A stand-in word (`todo`, `待定`), not a duty.
    Placeholder,
    /// Only punctuation, symbols or digits.
    NoWords,
    /// Too short to say what the seat works on.
    TooShort,
}

/// A duty that says too little to route by. [`DutyQualityError::message`]
/// says why in either language;
/// `Display` writes it in the language the check was asked in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DutyQualityError {
    pub reason: DutyQualityReason,
    locale: Locale,
}

impl DutyQualityError {
    /// Why the duty was refused, independent of the caller’s formatting policy.
    pub fn message(&self, locale: Locale) -> String {
        let why = match (self.reason, locale) {
            (DutyQualityReason::Empty, Locale::Zh) => "职责（duty）不能为空",
            (DutyQualityReason::Empty, Locale::En) => "the duty is empty",
            (DutyQualityReason::Placeholder, Locale::Zh) => "职责（duty）不能是占位词",
            (DutyQualityReason::Placeholder, Locale::En) => "the duty is a placeholder",
            (DutyQualityReason::NoWords, Locale::Zh) => "职责（duty）不能只有符号或数字",
            (DutyQualityReason::NoWords, Locale::En) => "the duty is only punctuation or digits",
            (DutyQualityReason::TooShort, Locale::Zh) => "职责（duty）太短",
            (DutyQualityReason::TooShort, Locale::En) => "the duty is too short",
        };
        match locale {
            Locale::Zh => format!("{why}。"),
            Locale::En => format!("{why}."),
        }
    }
}

impl std::fmt::Display for DutyQualityError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message(self.locale))
    }
}

impl std::error::Error for DutyQualityError {}

/// Whether [`SeatDutyPolicy`] leaves `senator` alone: a person, the
/// built-in session, the Speaker, or a seat working the Speaker's desk.
/// Only an agent's ordinary seat is asked for a duty.
pub fn seat_duty_exempt(
    senator: &SenatorName,
    people: &crate::People,
    office: Option<&crate::Office>,
) -> bool {
    people.is_person(senator)
        || office.is_some_and(|office| {
            office.built_in.as_ref() == Some(senator)
                || office.speaker_here() == Some(senator)
                || office.works_desk(senator)
        })
}

/// The stand-in words that are no duty, compared whole after normalizing
/// and lowercasing.
const PLACEHOLDER_DUTIES: [&str; 12] = [
    "todo", "tbd", "test", "none", "n/a", "default", "general", "待定", "暂无", "测试", "默认",
    "通用",
];

/// The fewest non-whitespace characters of a duty that has a CJK character.
const MIN_CJK_DUTY_CHARS: usize = 4;
/// The fewest non-whitespace characters of a one-word duty with none.
const MIN_PLAIN_DUTY_CHARS: usize = 6;

/// A Han, kana or Hangul character: one that carries a word's worth of
/// meaning by itself.
fn is_cjk(c: char) -> bool {
    matches!(
        u32::from(c),
        0x2E80..=0x2FDF      // radicals
            | 0x3040..=0x30FF  // hiragana, katakana
            | 0x3400..=0x4DBF  // Han extension A
            | 0x4E00..=0x9FFF  // Han
            | 0xAC00..=0xD7AF  // Hangul syllables
            | 0xF900..=0xFAFF  // Han compatibility
            | 0x20000..=0x323AF // Han extensions B and later
    )
}

/// Whether `duty` says enough to route by, for a Senate whose
/// [`SeatDutyPolicy`] asks for one. Apart from [`DutyPayload::check`],
/// which bounds every duty and still takes the empty one that clears a
/// seat's (and whatever older logs hold).
///
/// After [`normalize`]: not empty, not a placeholder word, not only
/// punctuation or digits, and long enough: 4 non-whitespace characters
/// when any is CJK (`iOS 调试`), otherwise 6 of them or two words
/// (`ops bot`).
pub fn check_duty_quality(duty: &str, locale: Locale) -> Result<(), DutyQualityError> {
    let refuse = |reason| Err(DutyQualityError { reason, locale });
    let duty = normalize(duty);
    if duty.is_empty() {
        return refuse(DutyQualityReason::Empty);
    }
    if PLACEHOLDER_DUTIES.contains(&duty.to_lowercase().as_str()) {
        return refuse(DutyQualityReason::Placeholder);
    }
    if !duty.chars().any(char::is_alphabetic) {
        return refuse(DutyQualityReason::NoWords);
    }
    let chars = duty.chars().filter(|c| !c.is_whitespace()).count();
    let long_enough = if duty.chars().any(is_cjk) {
        chars >= MIN_CJK_DUTY_CHARS
    } else {
        let words = duty
            .split(' ')
            .filter(|w| w.chars().any(char::is_alphanumeric))
            .count();
        chars >= MIN_PLAIN_DUTY_CHARS || words >= 2
    };
    if !long_enough {
        return refuse(DutyQualityReason::TooShort);
    }
    Ok(())
}

/// The duty of each seat on one committee, folded from its log: the latest
/// [`DutyPayload`] per senator wins; an empty one clears.
#[derive(Debug, Clone, Default)]
pub struct DutyFold {
    head: Seq,
    duties: BTreeMap<SenatorName, (Seq, String)>,
}

impl DutyFold {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn head(&self) -> Seq {
        self.head
    }

    pub fn observe(&mut self, event: &Event) {
        if event.seq <= self.head {
            return;
        }
        self.head = event.seq;
        let Some(payload) = DutyPayload::of(event) else {
            return;
        };
        let duty = normalize(&payload.duty);
        if duty.is_empty() {
            self.duties.remove(&payload.senator);
        } else {
            self.duties.insert(payload.senator, (event.seq, duty));
        }
    }

    /// `senator`'s duty here, if it has one.
    pub fn duty(&self, senator: &SenatorName) -> Option<&str> {
        self.duties.get(senator).map(|(_, d)| d.as_str())
    }

    /// Every seat's duty, by senator.
    pub fn duties(&self) -> BTreeMap<SenatorName, String> {
        self.duties
            .iter()
            .map(|(s, (_, d))| (s.clone(), d.clone()))
            .collect()
    }
}

#[cfg(test)]
mod tests;
