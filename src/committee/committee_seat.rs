//! An explicit change to one agent's seat on a committee.

/// A handle-based workspace template. Separators never select identity fields.
pub const WORKSPACE_ALIAS: &str = "{owner}-{dir}-{branch}";

/// Only display names that are valid address components can replace a handle.
pub fn workspace_owner<'a>(owner: &'a Name, display: Option<&'a str>) -> &'a str {
    display
        .filter(|s| Name::new(*s).is_ok())
        .unwrap_or(owner.as_str())
}

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::{
    Address, CommitteeId, Event, EventId, Kind, Name, NewEvent, PresencePayload, PresenceState,
    SenatorName, Seq, meta,
};

/// Convert a rendered alias to the server's one-based candidate. Preview
/// uses index 1. Only the server can resolve collisions and reserve a name.
///
/// Even with a numeric suffix, codex-*, claude-*, etc. are reserved
/// primaries. Keep runtime-first templates usable without impersonating one.
pub fn numbered_alias(base: &str, index: u32) -> Option<SenatorName> {
    let suffix = if index == 1 {
        String::new()
    } else {
        format!("-{index}")
    };
    let format_name = |stem: &str| {
        let end = stem.floor_char_boundary(Name::MAX_BYTES - suffix.len());
        format!("{}{suffix}", stem[..end].trim_end_matches(['-', '·']))
            .parse::<SenatorName>()
            .ok()
    };
    let name = format_name(base)?;
    if name.is_session_name() {
        format_name(&format!("agent-{base}"))
    } else {
        Some(name)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommitteeSeatAction {
    Unseat,
    Join,
}

/// A server-authored membership operation. The senator is its primary id
/// and `by` is the authenticated principal who made the change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitteeSeatChange {
    pub senator: SenatorName,
    pub action: CommitteeSeatAction,
    pub by: Name,
}

impl CommitteeSeatChange {
    pub fn event(&self, committee: CommitteeId, id: EventId) -> NewEvent {
        NewEvent::new(committee, Kind::Presence, Address::Committee, "")
            .with_id(id)
            .with_meta(
                meta::COMMITTEE_SEAT,
                serde_json::to_value(self).unwrap_or_default(),
            )
    }

    pub fn of(event: &Event) -> Option<Self> {
        if event.kind != Kind::Presence || event.from != Address::Committee {
            return None;
        }
        serde_json::from_value(event.meta.get(meta::COMMITTEE_SEAT)?.clone()).ok()
    }

    /// An explicit join grants a seat, even before the agent connects.
    pub fn joined_presence(&self, event: &Event) -> PresencePayload {
        PresencePayload {
            dir: None,
            branch: None,
            hosted: None,
            paused: false,
            agent: self.senator.clone(),
            state: PresenceState::Absent,
            since: event.ts,
            since_seq: event.seq,
            previous: None,
            last_seen: None,
            cursor: None,
            lag: None,
            new_owner: None,
        }
    }
}

/// The latest explicit change for each agent on one committee.
#[derive(Debug, Clone, Default)]
pub struct CommitteeSeats {
    latest: BTreeMap<SenatorName, (Seq, CommitteeSeatAction)>,
}

impl CommitteeSeats {
    pub fn apply(&mut self, change: &CommitteeSeatChange, seq: Seq) -> bool {
        if self
            .status(&change.senator)
            .is_some_and(|(last, _)| last >= seq)
        {
            return false;
        }
        self.latest
            .insert(change.senator.clone(), (seq, change.action));
        true
    }

    pub fn status(&self, senator: &SenatorName) -> Option<(Seq, CommitteeSeatAction)> {
        self.latest.get(senator).copied()
    }

    pub fn is_unseated(&self, senator: &SenatorName) -> bool {
        self.status(senator)
            .is_some_and(|(_, action)| action == CommitteeSeatAction::Unseat)
    }

    pub fn unseated(&self) -> impl Iterator<Item = &SenatorName> {
        self.latest.iter().filter_map(|(senator, (_, action))| {
            (*action == CommitteeSeatAction::Unseat).then_some(senator)
        })
    }
}

/// A committee archived (or unarchived) by the Speaker in person: an event
/// in its own log, never a deletion. While archived, the committee takes no
/// new threads, seats or agent connections; what is in it stays readable,
/// and its open threads may still be answered and closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitteeArchive {
    pub archived: bool,
    /// The person who archived or unarchived it.
    pub by: Name,
}

impl CommitteeArchive {
    pub fn event(&self, committee: CommitteeId, id: EventId, body: String) -> NewEvent {
        NewEvent::new(committee, Kind::Note, Address::Committee, body)
            .with_id(id)
            .with_meta(
                meta::COMMITTEE_ARCHIVE,
                serde_json::to_value(self).unwrap_or_default(),
            )
    }

    pub fn of(event: &Event) -> Option<Self> {
        if event.from != Address::Committee {
            return None;
        }
        serde_json::from_value(event.meta.get(meta::COMMITTEE_ARCHIVE)?.clone()).ok()
    }
}

/// Whether a committee is archived, folded from its log: the latest
/// [`CommitteeArchive`] says.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ArchiveFold {
    archived: Option<Seq>,
}

impl ArchiveFold {
    pub fn observe(&mut self, event: &Event) {
        if let Some(change) = CommitteeArchive::of(event) {
            self.archived = change.archived.then_some(event.seq);
        }
    }

    /// The seq it was archived at, while it is.
    pub fn archived(&self) -> Option<Seq> {
        self.archived
    }
}

/// A committee's visibility (public vs private), recorded as an event in its
/// own log. While `private` is `true`, only `members` (which always includes
/// `owner`) and agents seated inside this committee whose owner is in `members`
/// may discover, read, or write it. Outside agents (including agents owned by a
/// member but seated in another committee, or the default Secretary),
/// `senate-speaker` mirroring, and `senate-observe` never see it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitteeVisibility {
    pub private: bool,
    /// Human owner of the privacy policy (set when made private).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<Name>,
    /// Allowlisted people while `private` is `true` (always includes `owner`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub members: Vec<Name>,
    /// The person who authored this visibility change.
    pub by: Name,
}

impl CommitteeVisibility {
    pub fn event(&self, committee: CommitteeId, id: EventId, body: String) -> NewEvent {
        NewEvent::new(committee, Kind::Note, Address::Committee, body)
            .with_id(id)
            .with_meta(
                meta::COMMITTEE_VISIBILITY,
                serde_json::to_value(self).unwrap_or_default(),
            )
    }

    pub fn of(event: &Event) -> Option<Self> {
        if event.from != Address::Committee {
            return None;
        }
        serde_json::from_value(event.meta.get(meta::COMMITTEE_VISIBILITY)?.clone()).ok()
    }
}

/// Folded visibility state of a committee, derived from the latest
/// [`CommitteeVisibility`] event in its log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitteeVisibilityState {
    pub seq: Seq,
    pub private: bool,
    pub owner: Option<Name>,
    pub members: BTreeSet<Name>,
}

/// Whether a committee is private and who may read it, folded from its log.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VisibilityFold {
    state: Option<CommitteeVisibilityState>,
}

impl VisibilityFold {
    pub fn observe(&mut self, event: &Event) {
        if let Some(change) = CommitteeVisibility::of(event) {
            let mut members: BTreeSet<Name> = change.members.into_iter().collect();
            if change.private {
                if let Some(owner) = &change.owner {
                    members.insert(owner.clone());
                }
            } else {
                members.clear();
            }
            self.state = Some(CommitteeVisibilityState {
                seq: event.seq,
                private: change.private,
                owner: change.owner,
                members,
            });
        }
    }

    pub fn is_private(&self) -> bool {
        self.state.as_ref().is_some_and(|s| s.private)
    }

    pub fn owner(&self) -> Option<&Name> {
        self.state.as_ref().and_then(|s| s.owner.as_ref())
    }

    pub fn members(&self) -> impl Iterator<Item = &Name> {
        self.state.iter().flat_map(|s| s.members.iter())
    }

    pub fn member_list(&self) -> Vec<Name> {
        self.members().cloned().collect()
    }

    /// The seq of the latest visibility transition, if any.
    pub fn changed_at(&self) -> Option<Seq> {
        self.state.as_ref().map(|s| s.seq)
    }

    /// Whether `person` is allowed to see and read this committee under its
    /// privacy policy (public committees allow everyone; private committees
    /// allow `owner` and `members`).
    pub fn allows_person(&self, person: &Name) -> bool {
        match &self.state {
            Some(state) if state.private => {
                state.members.contains(person) || state.owner.as_ref() == Some(person)
            }
            _ => true,
        }
    }

    pub fn info(&self, committee: CommitteeId) -> crate::api::CommitteeVisibilityInfo {
        match &self.state {
            Some(state) => crate::api::CommitteeVisibilityInfo {
                committee,
                private: state.private,
                owner: state.owner.clone(),
                members: state.members.iter().cloned().collect(),
                seq: Some(state.seq),
            },
            None => crate::api::CommitteeVisibilityInfo {
                committee,
                private: false,
                owner: None,
                members: Vec::new(),
                seq: None,
            },
        }
    }
}

/// The display format is separate from the address. Missing fields drop
/// their preceding delimiter. No placeholder is expanded more than once.
pub const WORKSPACE_DISPLAY: &str = "{display_name} {dir} {branch}";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct WorkspaceDisplayTemplate(String);

impl TryFrom<String> for WorkspaceDisplayTemplate {
    type Error = &'static str;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        let ctx = SeatNamingContext::default();
        let fields = ctx.fields(None);
        if value.is_empty() || value.len() > 256 || !value.ends_with('}') {
            return Err("expected a workspace display template of at most 256 bytes");
        }
        for (index, part) in value.split_inclusive('}').enumerate() {
            let (separator, token) = display_part(part);
            if (index == 0 && !separator.is_empty())
                || !separator
                    .chars()
                    .all(|c| matches!(c, ' ' | '·' | '-' | '/' | '.' | ':' | '—' | '–'))
                || !fields.iter().any(|(key, _)| *key == token)
            {
                return Err("expected workspace fields separated by spaces or punctuation");
            }
        }
        Ok(Self(value))
    }
}

fn display_part(part: &str) -> (&str, &str) {
    part.split_at(part.find('{').unwrap_or(part.len()))
}

/// Keep workspace hints short and out of mention, control and Markdown syntax.
fn clean_hint(value: &str) -> Option<String> {
    let text: String = value
        .chars()
        .take(64)
        .map(|c| {
            if c.is_alphanumeric() || matches!(c, '-' | '.' | '_' | '/') {
                c
            } else {
                ' '
            }
        })
        .collect();
    let text = text.split_whitespace().collect::<Vec<_>>().join(" ");
    (!text.is_empty()).then_some(text)
}

/// Session hints and authenticated identity for a committee's default alias.
#[derive(Debug, Clone, Copy, Default)]
pub struct SeatNamingContext<'a> {
    pub dir: Option<&'a str>,
    pub branch: Option<&'a str>,
    pub owner: Option<&'a str>,
    pub runtime: Option<&'a str>,
}

impl SeatNamingContext<'_> {
    fn fields<'a>(&'a self, display: Option<&'a str>) -> [(&'static str, Option<&'a str>); 5] {
        [
            ("{dir}", self.dir),
            ("{branch}", self.branch),
            ("{owner}", self.owner),
            ("{display_name}", display.or(self.owner)),
            ("{runtime}", self.runtime),
        ]
    }

    /// A human-readable label only. Never use this as a routing key.
    pub fn render_display(
        &self,
        template: Option<&WorkspaceDisplayTemplate>,
        display: Option<&str>,
    ) -> Option<String> {
        let template = template.map_or(WORKSPACE_DISPLAY, |t| t.0.as_str());
        let fields = self.fields(display);
        let mut label = String::new();
        for part in template.split_inclusive('}') {
            let (separator, token) = display_part(part);
            let value = fields.iter().find(|(key, _)| *key == token)?.1;
            if let Some(value) = value.and_then(clean_hint) {
                if !label.is_empty() {
                    label.push_str(separator);
                }
                label.push_str(&value);
            }
        }
        (!label.is_empty()).then_some(label)
    }
}

/// Seat admission and duplicate-duty policy for a committee (or server default).
///
/// Each `None` field inherits from the layer below (runtime override →
/// per-committee config → server-wide `[seat_policy]` default).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitteeSeatPolicy {
    /// Optional template for a seat that has no committee alias.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_alias_template: Option<String>,
    /// Committee owners authorized to unseat agents and manage this committee's
    /// seat policy (in addition to Senate owners / the Speaker in person).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owners: Option<Vec<Name>>,
    /// Only agents owned by one of these principals may take a seat on the
    /// committee. `None` leaves ownership unrestricted (unless
    /// `allowed_senators` is set); `Some([])` denies all ordinary agents unless
    /// explicitly listed in `allowed_senators`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_principals: Option<Vec<Name>>,
    /// Explicitly allowlisted agent senators (primary names). When both
    /// `allowed_principals` and `allowed_senators` are set, an agent is
    /// admitted if its owner is in `allowed_principals` OR its primary name is
    /// in `allowed_senators`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_senators: Option<Vec<SenatorName>>,
    /// Maximum active (non-unseated) ordinary agent seats per owner on this
    /// committee (`None` = unlimited).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_seats_per_owner: Option<u32>,
    /// Duplicate-duty handling (`None` = inherit server default).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duplicate_duty: Option<crate::DuplicateDutyPolicy>,
}

impl CommitteeSeatPolicy {
    fn alias_template(&self) -> Option<&str> {
        self.default_alias_template
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    /// Expand once (a branch may itself contain braces), treating punctuation
    /// and runs of missing parts as a single separator. Never split UTF-8.
    pub fn render_default_alias(&self, ctx: &SeatNamingContext<'_>) -> Option<String> {
        self.render_default_alias_with_display(ctx, None)
    }

    /// Render with the owner's registered display name, when available.
    /// `{owner}` is always the handle. Only `{display_name}` can use a
    /// display name, and falls back to the handle for invalid address parts.
    pub fn render_default_alias_with_display(
        &self,
        ctx: &SeatNamingContext<'_>,
        display: Option<&str>,
    ) -> Option<String> {
        let mut template = self.alias_template()?;
        let fields = ctx.fields(display.filter(|s| Name::new(*s).is_ok()));
        let mut alias = String::new();
        let mut separator = None;
        'parts: while !template.is_empty() {
            // Only template literals separate fields. A '·' in a branch is data.
            let field_break = template.starts_with('·');
            let part = if let Some((token, value)) = fields
                .into_iter()
                .find(|(token, _)| template.starts_with(token))
            {
                template = &template[token.len()..];
                value.unwrap_or_default()
            } else {
                let (literal, rest) = template.split_at(template.chars().next()?.len_utf8());
                template = rest;
                literal
            };
            for c in part.chars().map(|c| c.to_ascii_lowercase()) {
                if !(c.is_ascii_alphanumeric() || crate::ids::uncased_letter(c)) {
                    if !alias.is_empty() && (field_break || separator.is_none()) {
                        separator = Some(if field_break { '·' } else { '-' });
                    }
                    continue;
                }
                if alias.len() + separator.map_or(0, char::len_utf8) + c.len_utf8()
                    > Name::MAX_BYTES
                {
                    break 'parts;
                }
                if let Some(sep) = separator.take() {
                    alias.push(sep);
                }
                alias.push(c);
            }
        }
        alias.parse::<SenatorName>().ok().map(|_| alias)
    }

    /// Sort and deduplicate allowlist entries so stored policies are canonical.
    pub fn normalized(&self) -> Self {
        let owners = self.owners.as_ref().map(|list| {
            let set: BTreeSet<Name> = list.iter().cloned().collect();
            set.into_iter().collect()
        });
        let allowed_principals = self.allowed_principals.as_ref().map(|list| {
            let set: BTreeSet<Name> = list.iter().cloned().collect();
            set.into_iter().collect()
        });
        let allowed_senators = self.allowed_senators.as_ref().map(|list| {
            let set: BTreeSet<SenatorName> = list.iter().cloned().collect();
            set.into_iter().collect()
        });
        Self {
            default_alias_template: self.alias_template().map(str::to_owned),
            owners,
            allowed_principals,
            allowed_senators,
            max_seats_per_owner: self.max_seats_per_owner,
            duplicate_duty: self.duplicate_duty,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.alias_template().is_none()
            && self.owners.is_none()
            && self.allowed_principals.is_none()
            && self.allowed_senators.is_none()
            && self.max_seats_per_owner.is_none()
            && self.duplicate_duty.is_none()
    }

    /// Overlay `self` on top of `base`: every `Some(...)` field here replaces
    /// `base`'s value; `None` inherits from `base`.
    pub fn merge_over(&self, base: &Self) -> Self {
        Self {
            default_alias_template: self
                .alias_template()
                .or_else(|| base.alias_template())
                .map(str::to_owned),
            owners: self.owners.clone().or_else(|| base.owners.clone()),
            allowed_principals: self
                .allowed_principals
                .clone()
                .or_else(|| base.allowed_principals.clone()),
            allowed_senators: self
                .allowed_senators
                .clone()
                .or_else(|| base.allowed_senators.clone()),
            max_seats_per_owner: self.max_seats_per_owner.or(base.max_seats_per_owner),
            duplicate_duty: self.duplicate_duty.or(base.duplicate_duty),
        }
        .normalized()
    }

    /// Whether `person` is explicitly listed as a committee owner here.
    pub fn is_owner(&self, person: &Name) -> bool {
        self.owners
            .as_ref()
            .is_some_and(|list| list.contains(person))
    }

    /// Whether an ordinary agent `senator` (owned by `owner`) passes the
    /// allowlist rules (`allowed_principals` / `allowed_senators`).
    pub fn allows_agent(&self, owner: Option<&Name>, senator: &SenatorName) -> bool {
        if self.allowed_principals.is_none() && self.allowed_senators.is_none() {
            return true;
        }
        let principal_ok = self
            .allowed_principals
            .as_ref()
            .is_some_and(|list| owner.is_some_and(|o| list.contains(o)));
        let senator_ok = self
            .allowed_senators
            .as_ref()
            .is_some_and(|list| list.contains(senator));
        principal_ok || senator_ok
    }

    /// Effective duplicate-duty policy, defaulting to
    /// [`crate::DuplicateDutyPolicy::ReplaceOwn`].
    pub fn effective_duplicate_duty(&self) -> crate::DuplicateDutyPolicy {
        self.duplicate_duty.unwrap_or_default()
    }
}

/// A server-authored change to a committee's runtime seat policy override.
/// `policy = None` clears the runtime override and falls back to static config.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitteeSeatPolicyChange {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy: Option<CommitteeSeatPolicy>,
    pub by: Name,
}

impl CommitteeSeatPolicyChange {
    pub fn event(&self, committee: CommitteeId, id: EventId, body: String) -> NewEvent {
        NewEvent::new(committee, Kind::Presence, Address::Committee, body)
            .with_id(id)
            .with_meta(
                meta::COMMITTEE_SEAT_POLICY,
                serde_json::to_value(self).unwrap_or_default(),
            )
    }

    pub fn of(event: &Event) -> Option<Self> {
        if event.from != Address::Committee {
            return None;
        }
        serde_json::from_value(event.meta.get(meta::COMMITTEE_SEAT_POLICY)?.clone()).ok()
    }
}

/// Folded runtime seat-policy override for one committee, plus the first
/// human who bound a people group to it (initial fallback committee owner when
/// no explicit `owners` are configured or set).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SeatPolicyFold {
    state: Option<SeatPolicyState>,
    initial_binder: Option<Name>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SeatPolicyState {
    seq: Seq,
    policy: Option<CommitteeSeatPolicy>,
    by: Name,
}

impl SeatPolicyFold {
    pub fn observe(&mut self, event: &Event) {
        if self.initial_binder.is_none()
            && event.kind == Kind::Binding
            && !event.is_simulated()
            && let Some(raw) = event.meta.get(meta::BINDING)
            && let Ok(binding) = serde_json::from_value::<crate::BindingPayload>(raw.clone())
            && binding.action == crate::BindingAction::Bind
            && binding.role == crate::GroupRole::People
            && let Some(Address::Senator(senator)) = event.on_behalf_of.as_ref()
        {
            self.initial_binder = Some(senator.name().clone());
        }
        if let Some(change) = CommitteeSeatPolicyChange::of(event) {
            self.state = Some(SeatPolicyState {
                seq: event.seq,
                policy: change.policy.map(|p| p.normalized()),
                by: change.by,
            });
        }
    }

    pub fn override_policy(&self) -> Option<&CommitteeSeatPolicy> {
        self.state.as_ref().and_then(|s| s.policy.as_ref())
    }

    pub fn updated_by(&self) -> Option<&Name> {
        self.state.as_ref().map(|s| &s.by)
    }

    pub fn changed_at(&self) -> Option<Seq> {
        self.state.as_ref().map(|s| s.seq)
    }

    /// The first person who bound a people group to this committee, if any.
    pub fn initial_binder(&self) -> Option<&Name> {
        self.initial_binder.as_ref()
    }
}

#[cfg(test)]
mod archive_tests;
