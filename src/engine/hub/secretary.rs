//! A desk summons stays in its source log. The default secretary receives a
//! durable notice on its existing office stream and replies as a desk worker.

use crate::mention::Mention;
use serde::{Deserialize, Serialize};

use super::*;
use crate::engine::actors::committee::delivered_under;

const SUMMON: &str = meta::SECRETARY_SUMMON;
const DELIVERY: &str = meta::SECRETARY_DELIVERY;
const ALIAS: &str = "secretary";
const OFFICE: &str = "office";

#[derive(Deserialize, Serialize)]
struct SummonSource {
    committee: CommitteeId,
    seq: Seq,
    event_id: EventId,
}

fn source_key(notice: &EventId) -> String {
    format!("secretary-summon-source:{notice}")
}

fn office_committee() -> CommitteeId {
    CommitteeId::new(OFFICE).expect("valid office committee")
}

fn message(kind: &Kind) -> bool {
    matches!(
        kind,
        Kind::Question | Kind::Request | Kind::Note | Kind::Answer | Kind::Chat
    )
}

fn at_mention(body: &str, name: &str) -> bool {
    body.split(|c: char| !c.is_alphanumeric() && !"@:_-./".contains(c))
        .any(|word| word.trim_end_matches(['.', ':']) == name)
}

/// Whether `event` is a copy that a mandate delivers or that carries an approval.
/// That is for the seat it names. Its text called the secretary where it was
/// written. A forward can have a note of its own: [`ServerHub::append`] refuses one
/// with an approval that calls the secretary.
fn is_for_one(event: &NewEvent) -> bool {
    let is_approved = event.thread.is_none()
        && event.meta.contains_key(meta::EXECUTION_AUTH)
        && !event.meta.contains_key(meta::THREAD_FORWARD);
    is_approved || delivered_under(event).is_some()
}

fn human_origin(roster: &Roster, event: &NewEvent) -> bool {
    if event.on_behalf_of.is_some() || event.meta.contains_key(meta::ORIGIN) {
        return false;
    }
    match &event.from {
        Address::Senator(sender) => roster.kind_of(sender) == crate::SenatorKind::Person,
        Address::Speaker => roster.office().is_some_and(|office| {
            office.kind == crate::SenatorKind::Person
                && event.meta.get(meta::ACTED_BY).and_then(|v| v.as_str())
                    == Some(office.speaker.name().as_str())
        }),
        _ => false,
    }
}

fn default_secretary(aliases: &CommitteeAliases, roster: &Roster) -> Option<SenatorName> {
    let alias = ALIAS.parse().ok()?;
    let worker = aliases.get(&office_committee(), &alias)?;
    let office = roster.office()?;
    office
        .agent_workers()
        .any(|agent| agent == worker)
        .then(|| worker.clone())
}

fn can_deliver(roster: &Roster, worker: &SenatorName, origin: &CommitteeId) -> bool {
    let office = office_committee();
    roster.owner_of(worker).is_some_and(|owner| {
        roster.can_read_committee(owner, origin) && roster.can_read_committee(owner, &office)
    })
}

impl ServerHub {
    /// Preserve the origin for callers that resolve an explicit office alias
    /// before constructing their message.
    pub(super) async fn resolve_secretary_summon(
        &self,
        name: &Locator,
        origin: &CommitteeId,
        sight: Sight<'_>,
    ) -> Result<Option<Address>, HubError> {
        let Some(alias) = name.address().as_senator() else {
            return Ok(None);
        };
        if alias.as_str() != ALIAS || name.committee().is_some_and(|c| c.as_str() != OFFICE) {
            return Ok(None);
        }
        // An origin out of sight is one without an alias or a log.
        if self.sees(sight, origin).await? {
            let local = self.aliases.read().await.get(origin, alias).cloned();
            if name.committee().is_none() && local.is_some() {
                return Ok(local.map(|local| Address::senator(&local)));
            }
            if self.is_committee_private(origin).await? {
                return Ok(None);
            }
        }
        if !self.sees(sight, &office_committee()).await? {
            return Ok(None);
        }
        let aliases = self.aliases.read().await;
        Ok(default_secretary(&aliases, &self.roster_now()).map(|worker| Address::senator(&worker)))
    }

    /// An error means that nobody could say whether the secretary is called.
    /// The message must then not be stored: a repeat would no longer be the
    /// same message.
    pub(super) async fn add_secretary_summon(&self, event: &mut NewEvent) -> Result<(), HubError> {
        // Never turn text from an external bot into an implicit office summons.
        if event.source.as_ref().is_some_and(|s| s.sender_is_bot) {
            return Ok(());
        }
        if !message(&event.kind) || event.from == Address::Committee {
            return Ok(());
        }
        let Ok(alias) = ALIAS.parse() else {
            return Ok(());
        };
        let office = office_committee();
        // Most often nobody has the alias. Then no committee is asked.
        let aliases = self.aliases.read().await;
        if [&event.committee, &office].map(|c| aliases.get(c, &alias)) == [None; 2] {
            return Ok(());
        }
        let direct = default_secretary(&aliases, &self.roster_now())
            .is_some_and(|worker| event.to.contains(&Address::senator(&worker)));
        drop(aliases);
        let address = Address::senator(&alias);
        let text = if is_for_one(event) { "" } else { &event.body };
        let mut bare = event.to.contains(&address) || at_mention(text, "@secretary");
        let mut qualified = at_mention(text, "@office::secretary");
        for found in Mention::scan(text) {
            let loc = found.mention.locator();
            if loc.senate().is_none() && loc.address() == &address {
                bare |= loc.committee().is_none();
                qualified |= loc.committee().is_some_and(|c| c.as_str() == OFFICE);
            }
        }
        // Other messages must not depend on whether the office answers.
        if !(bare || qualified || direct) {
            return Ok(());
        }
        if self
            .known_listing(&event.committee)
            .await?
            .visibility
            .private
        {
            return Ok(());
        }
        // A private office takes no message from another committee.
        let office = self
            .sees(Sight::On(&event.committee, None), &office)
            .await?;
        let roster = self.roster_now();
        let aliases = self.aliases.read().await;
        let local = aliases.get(&event.committee, &alias);
        let default = default_secretary(&aliases, &roster).filter(|_| office);
        if local.is_none() && default.is_none() {
            return Ok(());
        }
        if bare && let Some(target) = local.or(default.as_ref()) {
            let recipient = Address::senator(target);
            for to in event.to.iter_mut().filter(|to| **to == address) {
                *to = recipient.clone();
            }
            if !event.to.contains(&recipient) {
                event.to.push(recipient);
            }
        }
        if qualified && let Some(worker) = &default {
            let recipient = Address::senator(worker);
            if !event.to.contains(&recipient) {
                event.to.push(recipient);
            }
        }
        if let Some(worker) = default
            && event.to.contains(&Address::senator(&worker))
            && event.from.as_senator() != Some(&worker)
            && event.meta.get(meta::ACTED_BY).and_then(|v| v.as_str()) != Some(worker.as_str())
            && can_deliver(&roster, &worker, &event.committee)
        {
            let human = human_origin(&roster, event);
            event.meta.insert(SUMMON.into(), serde_json::json!(worker));
            event.meta.insert(DELIVERY.into(), serde_json::json!(human));
        }
        Ok(())
    }

    /// A copy of the notification uses a deterministic ID. A retry of the
    /// source append can finish delivery after a partial failure.
    pub(super) async fn deliver_secretary_summon(&self, event: &Event) -> Result<(), HubError> {
        let Some(worker) = summoned_worker(event) else {
            return Ok(());
        };
        if event.committee.as_str() == OFFICE
            || !can_deliver(&self.roster_now(), &worker, &event.committee)
        {
            return Ok(());
        }
        let id = EventId::derived(
            0,
            &format!("secretary-summon:{}:{}", event.committee, event.id),
        );
        let source = SummonSource {
            committee: event.committee.clone(),
            seq: event.seq,
            event_id: event.id.clone(),
        };
        // The public office log contains only an opaque notice. Keep the
        // reference before publishing it so live delivery and replay can
        // authorize access to the source even after a roster change.
        self.store
            .put_registry(&source_key(&id), Some(serde_json::json!(source)))
            .await
            .map_err(log_error)?;
        let notice = NewEvent::new(office_committee(), Kind::Note, Address::Committee, "")
            .with_id(id)
            .to(Address::senator(&worker))
            .with_meta(DELIVERY, serde_json::Value::Null);
        self.commit(notice).await?;
        Ok(())
    }

    pub(crate) fn is_secretary_notice(event: &Event) -> bool {
        event.from == Address::Committee && event.meta.get(DELIVERY).is_some_and(|v| v.is_null())
    }

    pub(crate) async fn read_secretary_notice(
        &self,
        person: &Name,
        event: &mut Event,
    ) -> Result<(), HubError> {
        if !Self::is_secretary_notice(event) {
            return Ok(());
        }
        let recipients = std::mem::take(&mut event.to);
        let [Address::Senator(worker)] = recipients.as_slice() else {
            return Ok(());
        };
        let roster = self.roster_now();
        if roster.owner_of(worker) != Some(person) {
            return Ok(());
        }
        let source = self
            .store
            .registry_value(&source_key(&event.id))
            .await
            .map_err(log_error)?;
        let Some(source) =
            source.and_then(|value| serde_json::from_value::<SummonSource>(value).ok())
        else {
            return Ok(());
        };
        if !can_deliver(&roster, worker, &source.committee) {
            return Ok(());
        }
        let Some(source_event) = self.get(&source.committee, source.seq).await? else {
            return Ok(());
        };
        if source_event.id != source.event_id
            || summoned_worker(&source_event).as_ref() != Some(worker)
        {
            return Ok(());
        }
        // Recheck current authorization after the log and registry awaits. The
        // rest of the office's log must not wait for the source's writer.
        if !self.may_see(person, &source.committee, None).await? {
            return Ok(());
        }
        let roster = self.roster_now();
        let aliases = self.aliases.read().await;
        if roster.owner_of(worker) != Some(person)
            || !can_deliver(&roster, worker, &source.committee)
            || default_secretary(&aliases, &roster).as_ref() != Some(worker)
        {
            return Ok(());
        }
        let origin = Origin {
            locator: Locator::at(self.senate_path(), source.committee, source_event.from),
            thread: source_event.thread.unwrap_or(source.seq),
        };
        event.to = recipients;
        event.body = source_event.body;
        event.meta.insert(meta::ORIGIN.into(), origin.value());
        event.meta.insert(
            DELIVERY.into(),
            serde_json::json!({
                "seq": source.seq,
                "human": source_event.meta.get(DELIVERY) == Some(&serde_json::Value::Bool(true)),
            }),
        );
        Ok(())
    }

    /// Normal agent authorship would give the first replying agent a seat
    /// and could make it chair. A summoned desk worker signs as the office.
    pub(super) async fn sign_secretary_reply(&self, event: &mut NewEvent) -> Result<(), HubError> {
        let (Some(thread), Some(worker)) = (event.thread, event.from.as_senator()) else {
            return Ok(());
        };
        if event.committee.as_str() == OFFICE
            || !matches!(event.kind, Kind::Answer | Kind::Note)
            || event.on_behalf_of.is_some()
        {
            return Ok(());
        }
        let roster = self.roster_now();
        let aliases = self.aliases.read().await;
        if default_secretary(&aliases, &roster).as_ref() != Some(worker) {
            return Ok(());
        }
        drop(aliases);
        if self
            .thread(&event.committee, thread)
            .await?
            .iter()
            .any(|message| summoned_worker(message).as_ref() == Some(worker))
        {
            let roster = self.roster_now();
            let aliases = self.aliases.read().await;
            if default_secretary(&aliases, &roster).as_ref() != Some(worker) {
                return Ok(());
            }
            if !can_deliver(&roster, worker, &event.committee) {
                return Err(HubError::Rejected(format!(
                    "the secretary cannot read {}",
                    event.committee
                )));
            }
            event
                .meta
                .insert(meta::ACTED_BY.into(), serde_json::json!(worker));
            event.from = Address::Speaker;
        }
        Ok(())
    }
}

/// Who wrote a message that [`ServerHub::sign_secretary_reply`] may have
/// signed as the office: the agent itself, or the one the office names.
fn agent_behind<'a>(
    from: &'a Address,
    meta: &'a serde_json::Map<String, serde_json::Value>,
) -> Option<&'a str> {
    let acted_by = meta.get(meta::ACTED_BY);
    match from {
        Address::Senator(agent) if acted_by.is_none() => Some(agent.as_str()),
        Address::Speaker => acted_by?.as_str(),
        _ => None,
    }
}

/// Whether `author` wrote `stored`, as itself or signed as the office.
pub(crate) fn wrote(author: &Address, stored: &Event) -> bool {
    &stored.from == author
        || author
            .as_senator()
            .is_some_and(|agent| agent_behind(&stored.from, &stored.meta) == Some(agent.as_str()))
}

/// How a reply is signed depends on when it is written: the thread may call
/// the secretary later, and the office may get another one. A repeat keeps the
/// signature of the first write. The receipt still tells an agent that wrote
/// for the office from one that wrote for itself, if the first write left one.
pub(super) fn keep_signature(event: &mut NewEvent, stored: &Event) {
    let reply = event.thread.is_some()
        && matches!(event.kind, Kind::Answer | Kind::Note)
        && event.on_behalf_of.is_none();
    let by = agent_behind(&event.from, &event.meta);
    if !reply || by.is_none() || by != agent_behind(&stored.from, &stored.meta) {
        return;
    }
    event.from.clone_from(&stored.from);
    event.keep(stored, &[meta::ACTED_BY]);
}

/// A repeat names whom the first write named, and calls the secretary it called.
/// Only for a command known to be the same one.
pub(super) fn keep_recipients(event: &mut NewEvent, stored: &Event) {
    let named = crate::Redirected::of(stored).map(|was| was.to);
    event.to = named.unwrap_or_else(|| stored.to.clone());
    // The server writes the seat a name stands for into `intended`.
    event.keep(stored, &[SUMMON, DELIVERY, meta::INTENDED]);
}

fn summoned_worker(event: &Event) -> Option<SenatorName> {
    event.meta.get(SUMMON)?.as_str()?.parse().ok()
}
