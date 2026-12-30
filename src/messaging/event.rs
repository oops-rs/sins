//! The one envelope.
//!
//! Everything in a committee's log is the same shape: a person's chat, an
//! agent's question and its answer, a decision, a checkpoint, a presence
//! change. They differ only in [`Kind`].
//!
//! The log assigns `seq` and `ts`; a writer supplies everything else as a
//! [`NewEvent`], including the [`EventId`] that makes a retried append
//! idempotent.
//!
//! Nothing in an event depends on a language. Who spoke for whom, takeover
//! and state are fields and [`meta`] keys; the words for them are chosen
//! when the event is shown ([`Event::byline`]).

use std::fmt;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value};

use crate::address::Address;
use crate::ids::{CommitteeId, EventId, Name, Seq};
use crate::locale::Locale;
use crate::mention::Mention;

/// What an event means. Serialized as its lowercase name; a name this build
/// does not know survives as [`Kind::Other`] so an older reader passes a
/// newer writer's events through untouched.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Kind {
    /// A person's message in a bound chat group, recorded as said.
    Chat,
    /// A group bound to or unbound from the committee. Payload in
    /// `meta["binding"]` ([`BindingPayload`]).
    Binding,
    Question,
    /// `thread` points at the question's `seq`.
    Answer,
    /// Asks the other side to *do* something. Always goes to the person
    /// first: triage parks it on them; once they approve, it is re-sent as
    /// their own `request` to their own agent, in the same thread.
    Request,
    Note,
    Decision,
    Checkpoint,
    /// A task thread's state change. Payload in `meta["status"]`
    /// ([`StatusPayload`](crate::task::StatusPayload)).
    Status,
    Presence,
    Other(String),
}

impl Kind {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Chat => "chat",
            Self::Binding => "binding",
            Self::Question => "question",
            Self::Answer => "answer",
            Self::Request => "request",
            Self::Note => "note",
            Self::Decision => "decision",
            Self::Checkpoint => "checkpoint",
            Self::Status => "status",
            Self::Presence => "presence",
            Self::Other(s) => s,
        }
    }

    pub fn parse(s: &str) -> Self {
        match s {
            "chat" => Self::Chat,
            "binding" => Self::Binding,
            "question" => Self::Question,
            "answer" => Self::Answer,
            "request" => Self::Request,
            "note" => Self::Note,
            "decision" => Self::Decision,
            "checkpoint" => Self::Checkpoint,
            "status" => Self::Status,
            "presence" => Self::Presence,
            other => Self::Other(other.to_string()),
        }
    }
}

impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Serialize for Kind {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for Kind {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Ok(Self::parse(&s))
    }
}

/// Where an event that began on an outside platform came from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Source {
    /// The platform's name, as its gateway reports it.
    pub platform: String,
    /// The platform's stable group identity, as an opaque handle.
    pub group_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_name: Option<String>,
    /// The gateway identified the sender as an external bot. Never a person,
    /// even if its platform id also appears on a roster account.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sender_is_bot: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_bot_id: Option<String>,
    /// Nobody said it on the platform: `senate chat send` injected it
    /// through the gateway, as a test of the Speaker
    /// ([`crate::chat_sim`]). The Speaker carries a chat's source onto what
    /// it derives from it (a relay, a task, a decision), so those are marked
    /// too; readers show them as "(simulated)" and the brief leaves them
    /// out.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub simulated: bool,
    /// Who injected a [`Self::simulated`] message: the person who ran
    /// `senate chat send`, who may have sent it as someone else. Readers
    /// show `(simulated by <person>)`; `None` on a real message, and on
    /// simulated ones recorded before it was kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub simulated_by: Option<crate::Name>,
}

/// The platform identity of an event that began on a platform: which message
/// it *is*. Outbound copies of log events are recorded separately as
/// [`crate::MirrorRef`] rows, because the platform id is only known after the
/// event is already in the log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mirror {
    pub platform: String,
    pub message_ref: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_ref: Option<String>,
}

/// Pointers into code. The log never stores code; these are refs.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Refs {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
}

impl Refs {
    pub fn is_empty(&self) -> bool {
        self.commit.is_none() && self.path.is_none() && self.branch.is_none()
    }
}

/// A stored log event.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub seq: Seq,
    pub committee: CommitteeId,
    pub id: EventId,
    pub ts: DateTime<Utc>,
    pub kind: Kind,
    pub from: Address,
    /// Empty means undirected: recorded, never pushed, seen on catch-up.
    /// Always concrete: `senator::*` is resolved before an event is
    /// stored.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub to: Vec<Address>,
    /// The `seq` of the thread's root event (a question's seq for its answers).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread: Option<Seq>,
    /// Set when one party speaks for another: `from: speaker`,
    /// `on_behalf_of: senator::claude` is the Speaker answering for
    /// an absent agent. Stored as fields, never as text in `body`, so the
    /// label is written when the event is shown ([`Event::author`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_behalf_of: Option<Address>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<Source>,
    pub body: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refs: Option<Refs>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mirror: Option<Mirror>,
    /// Kind-specific structured payloads and forward-compatible extensions.
    /// Keys are owned by the kind that uses them.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub meta: Map<String, Value>,
}

impl Event {
    /// An external bot's raw platform message, excluding derived relays.
    pub fn is_bot_chat(&self) -> bool {
        self.kind == Kind::Chat && self.source.as_ref().is_some_and(|s| s.sender_is_bot)
    }

    /// It began as a simulated platform message, or was derived from one
    /// ([`Source::simulated`]).
    pub fn is_simulated(&self) -> bool {
        self.source.as_ref().is_some_and(|s| s.simulated)
    }

    /// A chat sender carried by the authenticated parent uplink. The committee
    /// address and platform source are reserved at HTTP ingress. An internal
    /// desk forward from the Speaker can preserve that source.
    pub fn uplink_chat_sender(&self) -> Option<&Address> {
        (matches!(self.from, Address::Committee | Address::Speaker)
            && self
                .source
                .as_ref()
                .is_some_and(|s| !s.simulated && !s.sender_is_bot)
            && matches!(
                self.kind,
                Kind::Request | Kind::Question | Kind::Note | Kind::Answer
            )
            && !self.is_chair_discussion()
            && crate::Origin::of(self).is_some())
        .then_some(self.on_behalf_of.as_ref())
        .flatten()
    }

    /// How the host knew that the person in whose name this is decided on it
    /// themselves ([`meta::IN_PERSON`]). `None`: a token vouched for them.
    pub fn in_person(&self) -> Option<InPerson> {
        InPerson::deserialize(self.meta.get(meta::IN_PERSON)?).ok()
    }

    /// True when `addr` is named in `to`. `committee` is a broadcast for
    /// catch-up, not a push to every session, so it does not count here.
    pub fn is_directed_to(&self, addr: &Address) -> bool {
        self.to.iter().any(|a| a == addr)
    }

    /// A hosted terminal needs a person to attend to a permission prompt.
    pub fn is_hosted_approval(&self, people: &crate::People) -> bool {
        self.kind == Kind::Question
            && self.thread.is_none_or(|root| {
                self.meta
                    .get(meta::APPROVAL_WAIT)
                    .and_then(|wait| wait["thread"].as_u64())
                    == Some(root.0)
            })
            && people.is_agent_address(&self.from)
            && self.on_behalf_of.is_none()
            && matches!(self.to.as_slice(), [to] if matches!(to, Address::Chair | Address::Speaker) || people.is_person_address(to))
            && self
                .meta
                .get(meta::HOSTED_APPROVAL)
                .and_then(Value::as_bool)
                == Some(true)
    }

    /// The server filed this event in a direct discussion between committees.
    pub fn is_chair_discussion(&self) -> bool {
        match (&self.from, self.meta.get(meta::CHAIR_DISCUSSION)) {
            (Address::Committee, Some(Value::Bool(true))) => {
                self.on_behalf_of.is_some() && self.meta.contains_key(meta::ORIGIN)
            }
            (Address::Senator(_), Some(marker)) => {
                // The HTTP boundary always gave intended messages a
                // recipient before it started writing discussion receipts.
                self.to.is_empty()
                    && self.meta.contains_key(meta::INTENDED)
                    && if self.thread.is_none() {
                        marker.is_string()
                    } else {
                        marker.as_bool() == Some(true)
                    }
            }
            _ => false,
        }
    }

    /// The label for who wrote this: `[senator::claude]`, or
    /// `[speaker::claude]` when the Speaker answered for that senator.
    pub fn author(&self) -> Option<Mention> {
        Mention::author(&self.from, self.on_behalf_of.as_ref())
    }

    /// [`Event::author`] as shown to people: the label, followed by one
    /// localized word when the Speaker wrote it while taken over for an
    /// away agent ([`is_takeover`]) or an agent's companion session wrote it
    /// ([`is_companion`]). The label itself is the same in every language:
    /// `[speaker::claude] 接管`, `[speaker::claude] takeover`.
    pub fn byline(&self, locale: Locale) -> Option<String> {
        if let Some((principal, secretary)) = self.by_secretary() {
            return Some(secretary_byline(principal, secretary, locale));
        }
        let label = self.author()?;
        Some(if is_takeover(self) {
            format!("{label} {}", locale.pick("接管", "takeover"))
        } else if is_companion(self) {
            format!("{label} {}", locale.pick("伴随", "companion"))
        } else {
            label.to_string()
        })
    }

    /// Whose words this message from the Speaker's office carries, when
    /// they are not the office's own ([`Carried`]): read from what the
    /// server stored (only the office writes these keys), never written
    /// back into the event.
    pub fn carried(&self) -> Option<Carried> {
        if self.from != Address::Speaker || self.on_behalf_of.is_some() {
            return None;
        }
        let acted_by = self.meta_name(meta::ACTED_BY);
        let desk_person = self.meta_name(meta::DESK_PERSON);
        if let Some(by) = self.meta.get(meta::ANSWERED_BY).and_then(Value::as_str) {
            let author = by
                .parse::<crate::Locator>()
                .map_or_else(|_| format!("[{by}]"), |l| l.in_text());
            return Some(Carried {
                author,
                how: CarriedHow::Relayed,
                acted_by,
                desk_person,
                execution_auth: None,
            });
        }
        if self.thread.is_some() || self.is_chair_discussion() {
            return None;
        }
        let origin = crate::Origin::of(self)?;
        Some(Carried {
            author: origin.locator.in_text(),
            how: CarriedHow::Forwarded {
                committee: origin.locator.committee().cloned(),
                thread: origin.thread,
            },
            acted_by,
            desk_person,
            execution_auth: ExecutionAuthPayload::of(self),
        })
    }

    fn meta_name(&self, key: &str) -> Option<String> {
        self.meta
            .get(key)
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .map(str::to_owned)
    }

    /// An answer a secretary gave on its principal's behalf while the
    /// principal was away: `from` the secretary, `on_behalf_of` the
    /// principal, flagged [`meta::TAKEOVER`]. The principal and the
    /// secretary.
    pub fn by_secretary(&self) -> Option<(&crate::SenatorName, &crate::SenatorName)> {
        match (&self.from, &self.on_behalf_of) {
            (Address::Senator(secretary), Some(Address::Senator(principal)))
                if flag(self, meta::TAKEOVER) =>
            {
                Some((principal, secretary))
            }
            _ => None,
        }
    }

    pub fn binding(&self) -> Option<BindingPayload> {
        self.meta
            .get(meta::BINDING)
            .and_then(|v| serde_json::from_value(v.clone()).ok())
    }
}

/// Someone else's words, carried by the Speaker's office ([`Event::carried`]):
/// who wrote them, how the office carried them, and who acted for the
/// office. A forwarded request is its asker's, not the Speaker's, though
/// the Speaker's seat is a person's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Carried {
    /// Who wrote the words, bracketed: the asker on the other committee,
    /// or whoever gave a relayed answer.
    pub author: String,
    pub how: CarriedHow,
    /// The senator who acted for the office ([`meta::ACTED_BY`]): the
    /// Speaker, or a secretary working the desk.
    pub acted_by: Option<String>,
    /// The person who chose the desk action in person
    /// ([`meta::DESK_PERSON`]).
    pub desk_person: Option<String>,
    /// Server-verified execution authorization ([`meta::EXECUTION_AUTH`]),
    /// when a forwarded request carries one.
    pub execution_auth: Option<ExecutionAuthPayload>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CarriedHow {
    /// A root the desk forwarded here from another committee's thread.
    Forwarded {
        committee: Option<CommitteeId>,
        thread: Seq,
    },
    /// An answer given in the thread it was forwarded to, relayed back
    /// into the asking thread.
    Relayed,
}

impl Carried {
    /// The provenance as one line under the byline: how the office carried
    /// it, and who acted for it (and who approved, when someone else did):
    /// `forwarded from commons #109 by the Speaker's desk ([senator::wendell])`.
    pub fn line(&self, locale: Locale) -> String {
        let bracket = |name: &str| format!("[senator::{name}]");
        let actors = match (self.acted_by.as_deref(), self.desk_person.as_deref()) {
            (Some(a), Some(p)) if a != p => Some(match locale {
                Locale::Zh => format!("{}，经 {} 批准", bracket(a), bracket(p)),
                Locale::En => format!("{}, approved by {}", bracket(a), bracket(p)),
            }),
            (Some(a), _) | (None, Some(a)) => Some(bracket(a)),
            (None, None) => None,
        };
        let desk = match (&actors, locale) {
            (Some(who), Locale::Zh) => format!("议长办公桌（{who}）"),
            (Some(who), Locale::En) => format!("the Speaker's desk ({who})"),
            (None, Locale::Zh) => "议长办公桌".to_string(),
            (None, Locale::En) => "the Speaker's desk".to_string(),
        };
        let base = match (&self.how, locale) {
            (CarriedHow::Forwarded { committee, thread }, _) => {
                let at = match committee {
                    Some(c) => format!("{c} #{thread}"),
                    None => format!("#{thread}"),
                };
                locale.pick(
                    format!("由{desk}转自 {at}"),
                    format!("forwarded from {at} by {desk}"),
                )
            }
            (CarriedHow::Relayed, _) => {
                locale.pick(format!("由{desk}转回"), format!("relayed back by {desk}"))
            }
        };
        let Some(auth) = &self.execution_auth else {
            return base;
        };
        let badge = auth.badge(locale);
        let note = auth
            .note
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.replace(['\r', '\n'], " "));
        match (note, locale) {
            (Some(note), Locale::Zh) => format!("{base} · {badge}（{note}）"),
            (Some(note), Locale::En) => format!("{base} · {badge} ({note})"),
            (None, _) => format!("{base} · {badge}"),
        }
    }
}

/// Server-verified execution authorization carried in [`meta::EXECUTION_AUTH`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionAuthPayload {
    /// Human principal who bears authorization responsibility (e.g. "wendell").
    pub authorized_by: crate::Name,
    pub mode: ExecutionAuthMode,
    /// Optional short note summarizing the person's instruction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// On a follow-up grant ([`ExecutionAuthPayload::grant_of`]): the id of
    /// the already-forwarded root it authorizes. Absent on a root, which
    /// carries its own authorization.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_event_id: Option<crate::EventId>,
}

/// How execution authorization was issued.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ExecutionAuthMode {
    /// Confirmed directly by the human principal via signed App / Touch ID.
    Direct,
    /// Versions before 0.6: a personal secretary's request, under its person's grant.
    PersonalSecretary {
        secretary: crate::SenatorName,
        grant_id: EventId,
        slot: u32,
    },
    /// Versions before 0.6: a request that a person's approval of its parent allowed.
    Delegated {
        parent: Seq,
        grant_id: EventId,
        command_id: EventId,
        slot: u8,
        worker: crate::SenatorName,
    },
    /// Issued by the server under an active standing mandate.
    Joint { name: CommitteeId },
    /// Versions before 0.6: approved by a secretary as the Speaker's proxy.
    SecretaryProxy { secretary: crate::SenatorName },
    /// Work the committee's chair assigned on its own authority. Nobody
    /// approved it one by one: `authorized_by` names who appointed the chair.
    /// `appointment` is the [`Appointment`](crate::Appointment) in force when
    /// the server wrote it, so the record stays true after the term ends.
    Appointed {
        chair: crate::SenatorName,
        appointment: EventId,
    },
    /// Work the Speaker gave to whoever is right below it while the command
    /// chain was on: the appointed chair or, where no chair stands between
    /// them, an agent. Nobody approved it one by one: `authorized_by` names the
    /// Speaker. `appointment` is that of the chair, when it went to one.
    Speaker {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        appointment: Option<EventId>,
    },
    /// A mode this version does not know, kept as written. It authorizes
    /// nothing.
    #[serde(untagged)]
    Unknown(Value),
}

/// `meta["in_person"]`: how the host knows that the person in whose name an
/// event is decided on it themselves, and no session of theirs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum InPerson {
    /// It checked that they were present, for example by their fingerprint.
    Verified,
    /// It did not check their presence, for example because the machine's owner
    /// turned that off. The request still came from their own app or terminal.
    Unverified,
}

/// `meta["redirected"]` on an event that the command chain put to somebody else
/// than its sender named, or that also goes to whoever asked what it answers: what
/// the sender wrote. Whoever is named only here was not told. With nothing in it the
/// sender named nobody.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Redirected {
    /// [`Event::to`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub to: Vec<Address>,
    /// [`StatusPayload::escalated_to`](crate::StatusPayload::escalated_to).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub escalated_to: Option<Name>,
    /// [`StatusPayload::waiting_on`](crate::StatusPayload::waiting_on).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_on: Option<Address>,
    /// [`StatusPayload::next_owner`](crate::StatusPayload::next_owner).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_owner: Option<Address>,
}

impl Redirected {
    pub const META_KEY: &'static str = meta::REDIRECTED;

    pub fn of(event: &Event) -> Option<Self> {
        serde_json::from_value(event.meta.get(Self::META_KEY)?.clone()).ok()
    }

    pub fn value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }

    /// Whom an event with these `to` and `status` names.
    #[cfg(feature = "memory")]
    pub(crate) fn named(to: &[Address], status: Option<&crate::StatusPayload>) -> Self {
        Self {
            to: to.to_vec(),
            escalated_to: status.and_then(|status| status.escalated_to.clone()),
            waiting_on: status.and_then(|status| status.waiting_on.clone()),
            next_owner: status.and_then(|status| status.next_owner.clone()),
        }
    }

    /// Whom `event` names now.
    #[cfg(feature = "memory")]
    pub(crate) fn named_by(event: &NewEvent) -> Self {
        Self::named(&event.to, crate::StatusPayload::of_new(event).as_ref())
    }

    /// Let `event` name these instead.
    #[cfg(feature = "memory")]
    pub(crate) fn put_in(self, event: &mut NewEvent) {
        event.to = self.to;
        let status = match event.kind {
            Kind::Status => event.meta.get_mut(meta::STATUS),
            _ => None,
        };
        let Some(status) = status.and_then(Value::as_object_mut) else {
            return;
        };
        // Whatever else a later version may say in it stays.
        let named = [
            ("escalated_to", self.escalated_to.map(|to| to.to_string())),
            ("waiting_on", self.waiting_on.map(|on| on.to_string())),
            ("next_owner", self.next_owner.map(|to| to.to_string())),
        ];
        for (field, name) in named {
            match name {
                Some(name) => status.insert(field.into(), name.into()),
                None => status.remove(field),
            };
        }
    }
}

impl ExecutionAuthPayload {
    /// Encode as a JSON metadata value.
    pub fn value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }

    /// Decode from a stored event, when this version accepts it as an
    /// authorization. `None` for an [unknown mode](ExecutionAuthMode::Unknown).
    pub fn of(event: &Event) -> Option<Self> {
        Self::decode(&event.meta).filter(crate::access::authority::accepts)
    }

    /// Decode from a pending event, on the same terms as [`Self::of`].
    pub fn of_new(event: &NewEvent) -> Option<Self> {
        Self::decode(&event.meta).filter(crate::access::authority::accepts)
    }

    /// Decode whatever the stamp says, for showing or passing on.
    pub(crate) fn decode(event_meta: &Map<String, Value>) -> Option<Self> {
        serde_json::from_value(event_meta.get(meta::EXECUTION_AUTH)?.clone()).ok()
    }

    /// A follow-up grant authorizes the root named by [`Self::target_event_id`].
    /// The server checks the issuer and the target before storing it.
    pub fn grant_of(event: &Event) -> Option<Self> {
        if event.thread.is_none() || event.kind != Kind::Note {
            return None;
        }
        Self::of(event).filter(|auth| {
            auth.target_event_id.is_some()
                && !matches!(auth.mode, ExecutionAuthMode::PersonalSecretary { .. })
                && (event.from == Address::Speaker
                    || event
                        .from
                        .as_senator()
                        .is_some_and(|from| match &auth.mode {
                            ExecutionAuthMode::Direct => from.name() == &auth.authorized_by,
                            ExecutionAuthMode::SecretaryProxy { secretary } => from == secretary,
                            ExecutionAuthMode::Joint { .. }
                            | ExecutionAuthMode::PersonalSecretary { .. }
                            | ExecutionAuthMode::Delegated { .. }
                            | ExecutionAuthMode::Appointed { .. }
                            | ExecutionAuthMode::Speaker { .. }
                            | ExecutionAuthMode::Unknown(_) => false,
                        }))
        })
    }

    /// The one id a follow-up grant for `root` is written with: a retry, or
    /// a second issuer, finds the first and adds nothing.
    pub fn grant_id(root: &Event) -> crate::EventId {
        crate::EventId::derived(
            root.ts.timestamp_millis().cast_unsigned(),
            &format!("exec-auth-grant:{}", root.id),
        )
    }

    /// Wire name of the authorization mode.
    pub fn mode_wire(&self) -> &'static str {
        match &self.mode {
            ExecutionAuthMode::Delegated { .. } => "delegated",
            ExecutionAuthMode::Direct => "direct",
            ExecutionAuthMode::PersonalSecretary { .. } => "personal_secretary",
            ExecutionAuthMode::Joint { .. } => "joint",
            ExecutionAuthMode::SecretaryProxy { .. } => "secretary_proxy",
            ExecutionAuthMode::Appointed { .. } => "appointed",
            ExecutionAuthMode::Speaker { .. } => "speaker",
            ExecutionAuthMode::Unknown(_) => "unknown",
        }
    }

    /// Human-readable provenance badge in `locale`.
    pub fn badge(&self, locale: Locale) -> String {
        let who = Address::senior(&self.authorized_by).in_text();
        match &self.mode {
            ExecutionAuthMode::Delegated { parent, .. } => locale.pick(
                format!("由 {who} 在 #{parent} 授权委派"),
                format!("delegated under {who}'s approval of #{parent}"),
            ),
            ExecutionAuthMode::Joint { name } => crate::joint::JointProvenance {
                name: name.clone(),
                authorized_by: Address::senior(&self.authorized_by),
            }
            .badge(locale),
            ExecutionAuthMode::Direct => match locale {
                Locale::Zh => format!("经 {who} 授权执行"),
                Locale::En => format!("authorized by {who}"),
            },
            ExecutionAuthMode::PersonalSecretary { secretary, .. } => {
                let sec = Address::senator(secretary).in_text();
                locale.pick(
                    format!("个人秘书 {sec} 受 {who} 授权派发"),
                    format!("dispatched by personal secretary {sec} under {who}'s grant"),
                )
            }
            ExecutionAuthMode::Appointed { chair, .. } => {
                let chair = Address::senator(chair).in_text();
                locale.pick(
                    format!("主席 {chair} 依 {who} 的任命派工"),
                    format!("assigned by chair {chair}, appointed by {who}"),
                )
            }
            ExecutionAuthMode::Speaker { .. } => locale.pick(
                format!("议长 {who} 派工"),
                format!("assigned by the Speaker, {who}"),
            ),
            ExecutionAuthMode::Unknown(_) => locale.pick(
                "授权方式未知，不予认可".to_string(),
                "unknown kind of authorization, not accepted".to_string(),
            ),
            ExecutionAuthMode::SecretaryProxy { secretary } => {
                let sec = Address::senator(secretary).in_text();
                match locale {
                    Locale::Zh => format!("经秘书 {sec} 代理 {who} 授权执行"),
                    Locale::En => {
                        format!("authorized via secretary {sec} under {who}'s proxy")
                    }
                }
            }
        }
    }
}

/// The byline of an answer `secretary` gave for `principal`: the
/// principal's answer, given by its secretary. One function, both
/// languages.
pub fn secretary_byline(
    principal: &crate::SenatorName,
    secretary: &crate::SenatorName,
    locale: Locale,
) -> String {
    let principal = Address::senator(principal).in_text();
    let secretary = Address::senator(secretary).in_text();
    match locale {
        Locale::Zh => format!("{principal}（由秘书 {secretary} 代答）"),
        Locale::En => format!("{principal} (answered by its secretary {secretary})"),
    }
}

/// An event before the log has assigned it a `seq` and `ts`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NewEvent {
    #[serde(default)]
    pub id: EventId,
    pub committee: CommitteeId,
    pub kind: Kind,
    pub from: Address,
    /// A sender may write `senator::*` here. Whoever accepts the
    /// event resolves it against the roster
    /// ([`Roster::resolve_recipients`](crate::Roster::resolve_recipients))
    /// before it reaches the log; see [`NewEvent::is_resolved`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub to: Vec<Address>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread: Option<Seq>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_behalf_of: Option<Address>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<Source>,
    pub body: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refs: Option<Refs>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mirror: Option<Mirror>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub meta: Map<String, Value>,
}

impl NewEvent {
    pub fn new(committee: CommitteeId, kind: Kind, from: Address, body: impl Into<String>) -> Self {
        Self {
            id: EventId::new(),
            committee,
            kind,
            from,
            to: Vec::new(),
            thread: None,
            on_behalf_of: None,
            source: None,
            body: body.into(),
            refs: None,
            mirror: None,
            meta: Map::new(),
        }
    }

    pub fn with_id(mut self, id: EventId) -> Self {
        self.id = id;
        self
    }

    pub fn to(mut self, addr: Address) -> Self {
        self.to.push(addr);
        self
    }

    pub fn with_to(mut self, to: Vec<Address>) -> Self {
        self.to = to;
        self
    }

    pub fn in_thread(mut self, thread: Seq) -> Self {
        self.thread = Some(thread);
        self
    }

    pub fn on_behalf_of(mut self, addr: Address) -> Self {
        self.on_behalf_of = Some(addr);
        self
    }

    pub fn with_source(mut self, source: Source) -> Self {
        self.source = Some(source);
        self
    }

    pub fn with_refs(mut self, refs: Refs) -> Self {
        self.refs = (!refs.is_empty()).then_some(refs);
        self
    }

    pub fn with_mirror(mut self, mirror: Mirror) -> Self {
        self.mirror = Some(mirror);
        self
    }

    pub fn with_meta(mut self, key: impl Into<String>, value: Value) -> Self {
        self.meta.insert(key.into(), value);
        self
    }

    /// Take what `stored`, of which this is a repeat, has under `keys`.
    #[cfg(feature = "memory")]
    pub(crate) fn keep(&mut self, stored: &Event, keys: &[&str]) {
        for key in keys {
            match stored.meta.get(*key) {
                Some(value) => self.meta.insert((*key).into(), value.clone()),
                None => self.meta.remove(*key),
            };
        }
    }

    /// Note how the host knows that this is the person's own decision.
    #[cfg(feature = "memory")]
    pub(crate) fn decided(self, how: Option<InPerson>) -> Self {
        match how {
            Some(how) => self.with_meta(meta::IN_PERSON, serde_json::json!(how)),
            None => self,
        }
    }

    pub fn with_binding(self, binding: &BindingPayload) -> Self {
        let value = serde_json::to_value(binding).unwrap_or(Value::Null);
        self.with_meta(meta::BINDING, value)
    }

    /// True when the event can be stored as it is: no address in it is the
    /// wildcard `senator::*`. In `to` a wildcard is waiting to be
    /// resolved; in `from` or `on_behalf_of` it is simply wrong.
    pub fn is_resolved(&self) -> bool {
        !self.from.is_wildcard()
            && !self.on_behalf_of.as_ref().is_some_and(Address::is_wildcard)
            && !self.to.iter().any(Address::is_wildcard)
    }

    /// The stored form, given what the log assigned.
    pub fn into_event(self, seq: Seq, ts: DateTime<Utc>) -> Event {
        Event {
            seq,
            committee: self.committee,
            id: self.id,
            ts,
            kind: self.kind,
            from: self.from,
            to: self.to,
            thread: self.thread,
            on_behalf_of: self.on_behalf_of,
            source: self.source,
            body: self.body,
            refs: self.refs,
            mirror: self.mirror,
            meta: self.meta,
        }
    }
}

/// Keys of [`Event::meta`] with a meaning shared across crates. A key is
/// owned by the component that writes it; readers rely on these names.
pub mod meta;

fn flag(event: &Event, key: &str) -> bool {
    event.meta.get(key).and_then(Value::as_bool) == Some(true)
}

/// True for a [`meta::PROVISIONAL`] answer: one that leaves the thread open.
pub fn is_provisional(event: &Event) -> bool {
    event.kind == Kind::Answer && flag(event, meta::PROVISIONAL)
}

/// True for an event the Speaker wrote while taken over for an away agent
/// ([`meta::TAKEOVER`]). Anyone else's flag does not count.
pub fn is_takeover(event: &Event) -> bool {
    event.from == Address::Speaker && flag(event, meta::TAKEOVER)
}

/// True for an agent's answer written by its companion session
/// ([`meta::COMPANION`]).
pub fn is_companion(event: &Event) -> bool {
    // Only an agent's answer may carry the flag: the server refuses it from
    // anyone else.
    event.kind == Kind::Answer && event.from.as_senator().is_some() && flag(event, meta::COMPANION)
}

/// The [`meta::PROPOSAL`] value for a proposed decision.
pub const PROPOSAL_DECISION: &str = "decision";

/// Who takes part in the thread rooted at `root`: the root's `from`,
/// `on_behalf_of` and `to`, and the `from` of every reply, keeping senators
/// and guests (not `speaker`, `committee` or unknown forms), deduplicated in
/// first-seen order. `replies` are the events whose `thread` is `root.seq`.
pub fn thread_participants<'a>(
    root: &'a Event,
    replies: impl IntoIterator<Item = &'a Event>,
) -> Vec<Address> {
    let mut out: Vec<Address> = Vec::new();
    let mut add = |a: &Address| {
        if matches!(a, Address::Senator(_) | Address::Guest(_)) && !out.contains(a) {
            out.push(a.clone());
        }
    };
    add(&root.from);
    if let Some(a) = &root.on_behalf_of {
        add(a);
    }
    for a in &root.to {
        add(a);
    }
    for reply in replies {
        add(&reply.from);
    }
    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BindingAction {
    Bind,
    Unbind,
}

/// What a bound group is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GroupRole {
    /// A people group: people talk here; only answers to people come back.
    #[default]
    People,
    /// The committee's agent group: all agent traffic is mirrored here.
    /// Created by the Speaker, or adopted from an existing group. Unbinding
    /// it is archiving it.
    Agents,
}

/// `meta["binding"]` of a [`Kind::Binding`] event. A gateway's group →
/// committee table is rebuilt by replaying these, whatever the role; the
/// mirror target is the latest bound `agents` group, else the first-bound
/// still-bound people group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BindingPayload {
    pub action: BindingAction,
    pub platform: String,
    pub group_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_name: Option<String>,
    /// Absent means a people group.
    #[serde(default, skip_serializing_if = "is_people")]
    pub role: GroupRole,
}

fn is_people(role: &GroupRole) -> bool {
    *role == GroupRole::People
}

impl BindingPayload {
    pub const META_KEY: &'static str = meta::BINDING;
}

/// Task-thread states. Carried in `meta["status"]` of a [`Kind::Status`]
/// event as part of a [`StatusPayload`](crate::task::StatusPayload); see
/// [`crate::task`] for how a thread moves between them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StatusState {
    Processing,
    Active,
    Suspended,
    Archived,
}

impl StatusState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Processing => "processing",
            Self::Active => "active",
            Self::Suspended => "suspended",
            Self::Archived => "archived",
        }
    }
}

impl fmt::Display for StatusState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests;
