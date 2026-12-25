//! Seat positions, deadline reminders, and replayable adjournment publication.
use crate::conference::{
    AdjournConferenceRequest, ConferenceId, ConferenceState, ConferenceSummary, DecisionOptions,
    InvitedSeat, MAX_REPORT_DECISIONS, SeatStatus, Signoff, SignoffRequest, SignoffRow, Stance,
};
use crate::{Address, Kind, Locale, Name, NewEvent, Roster, SenatorName, meta};
use chrono::{DateTime, Utc};
use serde_json::json;

use super::{
    ConferenceError, ConferenceRecord, Refused, ServerHub, actor_senator, left_office, log_error,
};
use crate::HubError;
use crate::engine::auth::{admit, consequence};
use crate::engine::hub::closings::{Outcome, Turn};

impl ConferenceRecord {
    pub(super) fn ledger_at(&self, now: DateTime<Utc>) -> Vec<SignoffRow> {
        self.seats
            .iter()
            .map(|seat| SignoffRow {
                target: seat.target.clone(),
                current: seat.signoffs.last().cloned(),
                overdue: seat.signoffs.is_empty() && self.seat_missed_deadline(seat, now),
            })
            .collect()
    }

    pub(super) fn seat_missed_deadline(&self, seat: &InvitedSeat, now: DateTime<Utc>) -> bool {
        self.state != ConferenceState::Adjourned
            && self.deadline.is_some_and(|due| {
                due <= now && seat.signoffs.first().is_none_or(|s| s.updated_at >= due)
            })
    }

    /// Whether the room is in session and every seat's holder approved, in
    /// time. That decides its adjournment.
    pub(super) fn approved_by_all(&self, now: DateTime<Utc>) -> bool {
        self.state == ConferenceState::InSession
            && !self.seats.is_empty()
            && self.seats.iter().all(|seat| {
                !self.seat_missed_deadline(seat, now)
                    && matches!(&seat.status, SeatStatus::Seated { participant, .. }
                        if seat.signoffs.last().is_some_and(|s| s.stance == Stance::Approve && &s.by == participant))
            })
    }

    pub(super) fn decision_record(
        &self,
        actor: &Address,
        options: &DecisionOptions,
        report_summary: &str,
        roster: &Roster,
        locale: Locale,
    ) -> Result<Option<NewEvent>, ConferenceError> {
        if options.decision_summary.is_some() && !options.record_decision {
            return Err(ConferenceError::BadRequest(
                locale
                    .pick(
                        "指定决策摘要时须启用 record_decision",
                        "decision_summary requires record_decision",
                    )
                    .into(),
            ));
        }
        if !options.record_decision {
            return Ok(None);
        }

        if actor != &self.convener {
            return Err(ConferenceError::Forbidden(
                locale
                    .pick(
                        "仅召集人可发布决策记录",
                        "only the convener may publish a decision record",
                    )
                    .into(),
            ));
        }
        let origin = self.origin.as_ref().ok_or_else(|| {
            ConferenceError::BadRequest(
                locale
                    .pick(
                        "发布决策记录需要指定召集委员会",
                        "a decision record requires a convening committee",
                    )
                    .into(),
            )
        })?;
        let summary = options
            .decision_summary
            .as_deref()
            .unwrap_or(report_summary)
            .trim();
        if summary.is_empty() {
            return Err(ConferenceError::BadRequest(
                locale
                    .pick("决策摘要不能为空", "decision summary cannot be empty")
                    .into(),
            ));
        }
        let is_person = actor.as_senator().is_some_and(|s| roster.is_person(s));
        let label = if is_person {
            locale.pick("决策", "Decision")
        } else {
            locale.pick("决策提议", "Decision proposal")
        };
        let id = &self.id;
        let ledger = self.ledger_at(Utc::now());
        let mut body = format!("{label} · {id} · {}\n{summary}", self.topic);
        for row in &ledger {
            let line = match &row.current {
                None => locale.pick("未回复", "No response").to_owned(),
                Some(v) => format!(
                    "{} · {} · {} {}",
                    v.stance.label(locale),
                    v.by,
                    v.updated_at,
                    v.note.as_deref().unwrap_or("")
                ),
            };
            body.push_str(&format!("\n{}: {}", row.target, line.trim_end()));
        }
        let details = json!({
            "source": format!("senate://conference/{id}"),
            "conference_id": id,
            "topic": self.topic,
            "summary": summary,
            "signoffs": ledger,
            "by": actor,
            "proposed": !is_person,
        });
        let mut entry = NewEvent::new(
            origin.clone(),
            if is_person {
                Kind::Decision
            } else {
                Kind::Note
            },
            actor.clone(),
            body,
        )
        .with_meta(meta::CONFERENCE_ID, json!(id))
        .with_meta(meta::CONFERENCE_DECISION, details);
        if !is_person {
            entry = entry.with_meta(meta::PROPOSAL, json!(crate::PROPOSAL_DECISION));
        }
        Ok(Some(entry))
    }
}

impl ServerHub {
    pub(super) async fn review_actor(
        &self,
        person: &Name,
        from: Option<Address>,
    ) -> Result<Address, ConferenceError> {
        let actor = match from {
            Some(actor) => actor,
            None => Address::Senator(
                SenatorName::new(person.clone())
                    .map_err(|e| ConferenceError::BadRequest(e.to_string()))?,
            ),
        };
        let senator = actor.as_senator().ok_or_else(|| {
            ConferenceError::BadRequest(
                self.locale()
                    .pick("需要 senator 地址", "expected a senator address")
                    .into(),
            )
        })?;
        self.act_as(person, senator)
            .await
            .map_err(|e| ConferenceError::Forbidden(e.to_string()))?;
        Ok(actor)
    }

    pub(crate) async fn signoff_conference(
        &self,
        person: &Name,
        id: &ConferenceId,
        request: SignoffRequest,
    ) -> Result<ConferenceSummary, ConferenceError> {
        let gate = self.conference_lock().await;
        let mut record = self.load_conference_for(id, person).await?;
        let actor = self.review_actor(person, request.from).await?;
        let roster = self.roster_now();
        let mut matched = None;
        for (idx, seat) in record.seats.iter().enumerate() {
            if request.target.as_ref().is_some_and(|t| t != &seat.target) {
                continue;
            }
            let holder = match &seat.status {
                SeatStatus::Seated { participant, .. } => Some(participant.clone()),
                _ => self.resolve_seat_holder(seat, &roster).await?,
            };
            if holder.as_ref() != Some(&actor) {
                continue;
            }
            if record.state != ConferenceState::Adjourned {
                let holder = self.resolve_seat_holder(seat, &roster).await?;
                if left_office(seat, holder.as_ref(), person, &roster) {
                    continue;
                }
            }
            if matched.is_some() {
                return Err(ConferenceError::BadRequest(
                    self.locale()
                        .pick(
                            "持有多个席位时须指定 target",
                            "specify target when holding multiple seats",
                        )
                        .into(),
                ));
            }
            matched = Some(idx);
        }
        let idx = matched.ok_or_else(|| {
            ConferenceError::Forbidden(
                self.locale()
                    .pick(
                        "只有获邀席位的持有人或入席代表可签署",
                        "sign-off requires the invited seat holder or seated delegate",
                    )
                    .into(),
            )
        })?;
        if record.state == ConferenceState::Adjourned {
            return Err(ConferenceError::Conflict(
                self.locale()
                    .pick("会议已休会", "conference is adjourned")
                    .into(),
            ));
        }
        let note = request
            .note
            .map(|n| n.trim().to_owned())
            .filter(|n| !n.is_empty());
        if request.stance == Stance::Concern && note.is_none() {
            return Err(ConferenceError::BadRequest(
                self.locale()
                    .pick("提出异议必须说明理由", "a concern requires a reason")
                    .into(),
            ));
        }
        let seat = &mut record.seats[idx];
        let history = &mut seat.signoffs;
        if !history
            .last()
            .is_some_and(|s| s.stance == request.stance && s.note == note && s.by == actor)
        {
            history.push(Signoff {
                stance: request.stance,
                by: actor.clone(),
                note,
                updated_at: Utc::now(),
            });
            self.save_conference(&gate, &record).await?;
        } else {
            // Replaying an existing position skips the guarded registry write.
            admit(self).await?;
        }
        // The persisted position supplies the same event ID on a repeated sign-off.
        let seat = &record.seats[idx];
        let signoff = seat.signoffs.last().expect("sign-off was recorded");
        let id = crate::EventId::derived(
            signoff.updated_at.timestamp_millis() as u64,
            &format!("{}:signoff:{idx}:{}", record.id, seat.signoffs.len()),
        );
        let locale = self.locale();
        let target = &seat.target;
        let stance = signoff.stance.label(locale);
        let mut body = locale.pick(
            format!("{actor} 已为 {target} 签署（{stance}）"),
            format!("{actor} signed off for {target} ({stance})"),
        );
        if let Some(note) = &signoff.note {
            body.push_str(": ");
            body.push_str(note);
        }
        let event = NewEvent::new(record.id.as_committee_id(), Kind::Note, actor, body)
            .with_id(id)
            .with_to(record.push_participants())
            .with_meta(meta::CONFERENCE_ID, json!(record.id))
            .with_meta(meta::CONFERENCE_STATE, json!(record.state));
        consequence(async {
            if self.settle_opening(&mut record).await? {
                self.save_conference(&gate, &record).await?;
            }
            self.commit(event).await?;
            Ok::<_, ConferenceError>(())
        })
        .await?;
        self.conclude(gate, record).await
    }

    /// Decide the adjournment of a room that every seat approved, as its
    /// convener. Nothing is stored or written here.
    async fn close_unanimous(&self, record: &mut ConferenceRecord) -> Result<(), ConferenceError> {
        let topic = &record.topic;
        let summary = self.locale().pick(
            format!("所有获邀席位一致批准：{topic}"),
            format!("Unanimously approved by all invited seats: {topic}"),
        );
        let decisions = record
            .seats
            .iter()
            .filter_map(|seat| {
                let note = seat.signoffs.last()?.note.as_ref()?;
                Some(format!("{}: {note}", seat.target))
            })
            .take(MAX_REPORT_DECISIONS)
            .collect();
        let request = AdjournConferenceRequest {
            decision: DecisionOptions {
                record_decision: record.origin.is_some(),
                decision_summary: None,
            },
            summary,
            decisions,
            action_items: vec![],
            from: None,
        };
        let convener = record.convener.clone();
        self.close_conference(record, &convener, request, &self.roster_now())
            .await
    }

    pub(crate) async fn escalate_conference(
        &self,
        person: &Name,
        id: &ConferenceId,
        from: Option<Address>,
    ) -> Result<ConferenceSummary, ConferenceError> {
        let _guard = self.conference_gate.lock().await;
        let record = self.load_conference_for(id, person).await?;
        let actor = self.review_actor(person, from).await?;
        if actor != record.convener {
            return Err(ConferenceError::Forbidden(
                self.locale()
                    .pick(
                        "仅召集人可提醒逾期席位",
                        "only the convener may escalate overdue seats",
                    )
                    .into(),
            ));
        }
        let summary = record.summary();
        let roster = self.roster_now();
        let mut notices = Vec::new();
        let mut undeliverable = None;
        for (row, seat) in summary
            .signoffs
            .iter()
            .zip(&record.seats)
            .filter(|(row, _)| row.overdue)
        {
            let committee = match seat.committee.as_ref().or(record.origin.as_ref()) {
                Some(committee) if self.out_of_reach(&record, committee).await?.is_none() => {
                    committee
                }
                // One seat out of reach does not hold up the others.
                _ => {
                    undeliverable.get_or_insert(&row.target);
                    continue;
                }
            };
            let holder = self.resolve_seat_holder(seat, &roster).await?;
            // Whoever can sign for the seat now.
            let may_sign = |participant: &Address| {
                actor_senator(participant).is_some_and(|senator| {
                    let person = roster.owner_of(senator).unwrap_or(senator.name());
                    !left_office(seat, holder.as_ref(), person, &roster)
                })
            };
            let recipient = match &seat.status {
                SeatStatus::Seated { participant, .. } if may_sign(participant) => {
                    participant.clone()
                }
                _ => holder.unwrap_or(Address::Chair),
            };
            // One reminder per seat, and per holder of an office.
            let mut once = format!("{id}:overdue:{}", row.target);
            if seat.target.address() == &Address::Chair {
                once = format!("{once}:{recipient}");
            }
            let event = NewEvent::new(
                committee.clone(),
                Kind::Note,
                actor.clone(),
                format!(
                    "{} · {} ({}) — senate://conference/{id}",
                    self.locale().pick("签署逾期", "Sign-off overdue"),
                    record.topic,
                    row.target
                ),
            )
            .to(recipient)
            .with_id(crate::EventId::derived(
                record.created_at.timestamp_millis() as u64,
                &once,
            ))
            .with_meta(meta::CONFERENCE_ID, json!(id));
            notices.push((&row.target, event));
        }
        let mut sent = false;
        for (target, notice) in notices {
            match self.commit(notice).await {
                Ok(_) => sent = true,
                Err(HubError::Rejected(why)) if why != crate::engine::auth::REVOKED => {
                    undeliverable.get_or_insert(target);
                }
                Err(error) => return Err(error.into()),
            }
        }
        if let Some(target) = undeliverable
            && !sent
        {
            return Err(ConferenceError::BadRequest(self.locale().pick(
                format!("席位 {target} 没有可接收提醒的委员会"),
                format!("no delivery committee for {target}"),
            )));
        }
        Ok(summary)
    }

    /// Finish what the room owes, as the server: the adjournment that every
    /// seat's approval decided, then the records of an adjournment. Returns
    /// the room as stored afterwards, and an error if the result of a write
    /// is unknown, in which case the record still owes it. See
    /// [`crate::engine::hub::closings`] for the steps and the locks.
    pub(super) async fn settle_room(
        &self,
        id: &ConferenceId,
        turn: Option<Turn<'_>>,
    ) -> Result<(ConferenceSummary, Option<HubError>), ConferenceError> {
        consequence(async {
            let _turn = self.closings.turn(turn).await;
            let gate = self.conference_lock().await;
            let mut record = self.load_conference(id).await?;
            if record.approved_by_all(Utc::now()) {
                self.close_unanimous(&mut record).await?;
                self.store_conference(&gate, &record).await?;
                self.conference_changes.send_replace(());
            }
            drop(gate);
            if record.publications.is_empty() {
                return Ok((record.summary(), None));
            }

            // One committee that does not answer costs one timeout, however
            // many there are. Each committee's events keep their order.
            let mut logs: Vec<Vec<&NewEvent>> = Vec::new();
            for event in &record.publications {
                match logs.iter_mut().find(|l| l[0].committee == event.committee) {
                    Some(log) => log.push(event),
                    None => logs.push(vec![event]),
                }
            }
            let passes = logs.into_iter().map(|log| self.settle_log(&record, log));
            let passes = futures::future::join_all(passes).await;

            let gate = self.conference_lock().await;
            let mut record = self.load_conference(id).await?;
            let mut unknown = None;
            let mut changed = false;
            for pass in passes {
                changed |=
                    !pass.written.is_empty() || !pass.refused.is_empty() || pass.decision.is_some();
                record
                    .publications
                    .retain(|event| !pass.written.contains(&event.id));
                for refused in pass.refused {
                    record
                        .publications
                        .retain(|event| event.id != refused.event.id);
                    tracing::warn!(
                        conference = %record.id, committee = %refused.event.committee,
                        "a record of the adjournment was refused: {}", refused.reason
                    );
                    record.refused.push(refused);
                }
                if pass.decision.is_some() {
                    record.decision_record = pass.decision;
                }
                unknown = unknown.or(pass.unknown);
            }
            if changed {
                self.store_conference(&gate, &record).await?;
                self.conference_changes.send_replace(());
            }
            Ok((record.summary(), unknown))
        })
        .await
    }

    /// Append one event a room owes, if the room may still write there. That
    /// is decided now and not when the room ended, so it also holds for an
    /// end that an earlier version stored, and for a refused record that a
    /// person has tried again.
    async fn settle_within_reach(&self, record: &ConferenceRecord, event: &NewEvent) -> Outcome {
        if event.committee != record.id.as_committee_id() {
            let refusal = match self.out_of_reach(record, &event.committee).await {
                Ok(refusal) => refusal,
                Err(error) => return Outcome::Unknown(error),
            };
            if let Some(reason) = refusal {
                match self.store.get_by_id(&event.committee, &event.id).await {
                    Ok(None) => return Outcome::Refused(reason),
                    // Written while it was allowed, and the answer was lost.
                    Ok(Some(_)) => {}
                    Err(error) => return Outcome::Unknown(log_error(error)),
                }
            }
        }
        self.settle_owed(event).await
    }

    /// Append the events a room owes to one committee, in their order.
    async fn settle_log(&self, record: &ConferenceRecord, events: Vec<&NewEvent>) -> LogPass {
        let mut pass = LogPass::default();
        for event in events {
            let mut outcome = self.settle_within_reach(record, event).await;
            // A decision record counts as written with its memory point.
            // Both have fixed IDs, so writing them again stores nothing new.
            if let Outcome::Stored(stored) = &outcome
                && let Some(details) = event.meta.get(meta::CONFERENCE_DECISION)
            {
                let point = NewEvent::new(
                    event.committee.clone(),
                    Kind::Note,
                    Address::Speaker,
                    event.body.clone(),
                )
                .with_id(crate::EventId::derived(
                    record.created_at.timestamp_millis() as u64,
                    &format!("{}:decision-memory", record.id),
                ))
                .with_meta(
                    meta::MEMORY,
                    crate::MemoryPayload::Point {
                        refs: vec![stored.seq],
                        supersedes: vec![],
                        digest: None,
                    }
                    .to_value(),
                )
                .with_meta(meta::CONFERENCE_ID, json!(record.id))
                .with_meta(meta::CONFERENCE_DECISION, details.clone());
                let record_seq = stored.seq;
                outcome = self.settle_within_reach(record, &point).await;
                if let Outcome::Stored(indexed) = &outcome {
                    pass.decision = Some(crate::conference::DecisionReference {
                        committee: event.committee.clone(),
                        record_seq,
                        memory_seq: indexed.seq,
                    });
                }
            }
            match outcome {
                Outcome::Stored(_) => pass.written.push(event.id.clone()),
                Outcome::Refused(reason) => pass.refused.push(Refused {
                    event: event.clone(),
                    reason,
                }),
                // The rest waits for the next pass, so that a room's
                // opening stays before its report.
                Outcome::Unknown(error) => {
                    pass.unknown = Some(error);
                    break;
                }
            }
        }
        pass
    }

    /// One look by the task. Whether the room needs another: the result of
    /// a write is unknown, or the record could not be read or stored.
    pub(in crate::engine::hub) async fn look_at_room(&self, id: &ConferenceId) -> bool {
        // Under the gate and without the lock: a call that is deciding this
        // room's end writes its records itself, and a mark whose save was
        // not stored costs this one read.
        let owes = async {
            let _gate = self.conference_lock().await;
            Ok(self.load_conference(id).await?.owes(Utc::now()))
        };
        let settled = match owes.await {
            Ok(true) => self.settle_room(id, None).await,
            Ok(false) => return false,
            Err(error) => Err(error),
        };
        match settled {
            Ok((_, None)) | Err(ConferenceError::NotFound(_)) => false,
            Ok((_, Some(error))) | Err(ConferenceError::Hub(error)) => {
                tracing::warn!(conference = %id, %error, "closings: a room still owes records");
                true
            }
            // Nothing a later look would change.
            Err(
                ConferenceError::BadRequest(reason)
                | ConferenceError::Forbidden(reason)
                | ConferenceError::Conflict(reason),
            ) => {
                tracing::warn!(conference = %id, "closings: a room cannot be adjourned: {reason}");
                false
            }
        }
    }
}

/// What became of the events a room owed to one committee.
#[derive(Default)]
struct LogPass {
    written: Vec<crate::EventId>,
    refused: Vec<Refused>,
    decision: Option<crate::conference::DecisionReference>,
    unknown: Option<HubError>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeDelta;

    #[test]
    fn legacy_seat_is_overdue_only_at_a_live_deadline() {
        // A registry record from before review tracking has no new fields.
        let mut record: ConferenceRecord = serde_json::from_value(json!({
            "id":"conf-legacy", "topic":"RFC", "convener":"senator::alice",
            "state":"convening", "seats":[{"target":"senator::bob","status":{"state":"pending"}}],
            "floor":crate::FloorState::default(), "created_at":"2026-01-01T00:00:00Z"
        }))
        .unwrap();
        let due = record.created_at + TimeDelta::hours(1);
        assert!(!record.ledger_at(due)[0].overdue);
        record.deadline = Some(due);
        assert!(!record.ledger_at(due - TimeDelta::nanoseconds(1))[0].overdue);
        assert!(record.ledger_at(due)[0].overdue);
        record.state = ConferenceState::Adjourned;
        assert!(!record.ledger_at(due)[0].overdue);
    }
}
