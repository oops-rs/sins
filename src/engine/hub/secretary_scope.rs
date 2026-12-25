//! Which committees a secretary covers.
//!
//! Each committee's log is the record. One change can touch several logs, so
//! it is stored first and then applied: all removals, then all additions. If it
//! is interrupted, startup or a retry with the same ID resumes it. A later
//! change replaces it.
//!
//! A committee's writer can answer after its caller stopped waiting, and then
//! still write what it was asked. So a later change does not go by the log of
//! such a committee until its writer has answered: one that names the committee
//! is refused, and one that leaves it out ends the appointment there again and
//! stays pending. See `docs/design/late-appointments.md`.

use std::collections::{BTreeMap, BTreeSet};

use futures::future::join_all;

use super::{ServerHub, log_error};
#[cfg(feature = "host")]
use crate::api::ScopeState;
use crate::api::{ChairInfo, PendingScope, SecretaryScope};
use crate::engine::actors::committee::{CommitteeMsg, SecretaryChange};
use crate::engine::registry::{self, ScopeRecord};
use crate::{AppointmentBasis, CommitteeId, HubError, SecretaryAppointment, SenatorName};

/// By secretary, the committees whose writers were asked for a part of a change
/// and have not answered since. A writer handles its messages in order, so any
/// answer settles all it was asked before. In memory only: a new server has new
/// writers and finds in the logs what became of the old requests.
pub(super) type Unanswered = BTreeMap<SenatorName, BTreeSet<CommitteeId>>;

/// The committees whose logs do not say what `record` asks for yet, and
/// whether it asks to remove the secretary there. One that is `unanswered` may
/// still record an appointment that `record` leaves out. An ended appointment
/// is final, so an addition that has ended since is settled, whether this
/// change made the appointment or kept it.
///
/// A completed change adds nothing more. An appointment that it leaves out can
/// only be one that an earlier change made late: every change is stored before
/// anybody is appointed under it, and nothing else appoints a secretary.
fn outstanding<'a>(
    secretary: &SenatorName,
    record: &'a ScopeRecord,
    seen: &'a BTreeMap<CommitteeId, ChairInfo>,
    unanswered: &BTreeSet<CommitteeId>,
) -> Vec<(&'a CommitteeId, bool)> {
    let gone = seen
        .iter()
        .filter(|(c, info)| {
            !record.committees.contains(*c)
                && (info.secretary(secretary).is_some() || unanswered.contains(*c))
        })
        .map(|(c, _)| (c, true));
    let added = record.committees.iter().filter(|_| !record.done);
    let missing = added.filter(|c| {
        seen.get(*c)
            .is_none_or(|info| match info.secretary(secretary) {
                Some(held) => held.by != record.by,
                None => {
                    !record.kept.as_ref().is_some_and(|k| k.contains(*c))
                        && !info.secretaries.iter().any(|a| a.id == record.id)
                }
            })
    });
    gone.chain(missing.map(|c| (c, false))).collect()
}

/// The appointments `secretary` holds now.
fn in_force<'a>(
    secretary: &'a SenatorName,
    seen: &'a BTreeMap<CommitteeId, ChairInfo>,
) -> impl Iterator<Item = (&'a CommitteeId, &'a SecretaryAppointment)> {
    seen.iter()
        .filter_map(move |(c, info)| Some((c, info.secretary(secretary)?)))
}

/// Why `record` cannot appoint a secretary who is not in office: it does not
/// say whether it kept an appointment that has ended since.
fn undecided(record: &ScopeRecord) -> Option<String> {
    record.kept.is_none().then(|| {
        "stored by an earlier version, which did not say what it kept: decide it again with a new change".into()
    })
}

impl ServerHub {
    /// Every committee's chair and secretaries, archived ones included. Each
    /// change needs this once: only the logs say where a secretary is in
    /// office and which chairs it appointed.
    async fn chairs_everywhere(&self) -> Result<BTreeMap<CommitteeId, ChairInfo>, HubError> {
        let mut seen = BTreeMap::new();
        for committee in self.committees().await? {
            let info = self.chair(&committee).await?;
            seen.insert(committee, info);
        }
        Ok(seen)
    }

    /// Write what is outstanding. The caller holds `scope_gate` since before
    /// it read `seen`. No addition is written while a removal has failed.
    ///
    /// Meanwhile an appointment in `seen` can end, but only a change makes one.
    /// So `seen` stays good enough to decide what to ask for: the writer has
    /// nothing to do for one that has ended. What an earlier change made late
    /// may be missing, so an `unanswered` committee that is left out is asked
    /// all the same. Afterwards only the committees that are listed, had the
    /// secretary in office or had not answered are read again.
    async fn apply_scope(
        &self,
        secretary: &SenatorName,
        record: &mut ScopeRecord,
        seen: &mut BTreeMap<CommitteeId, ChairInfo>,
        unanswered: &mut BTreeSet<CommitteeId>,
    ) -> Result<SecretaryScope, HubError> {
        let mut touched = &record.committees | unanswered;
        touched.extend(in_force(secretary, seen).map(|(c, _)| c.clone()));
        let mut failed = BTreeMap::new();
        for removing in [true, false] {
            if !failed.is_empty() {
                break;
            }
            let mut parts = Vec::new();
            for (committee, _) in outstanding(secretary, record, seen, unanswered)
                .into_iter()
                .filter(|(_, removal)| *removal == removing)
            {
                let held = seen.get(committee).and_then(|i| i.secretary(secretary));
                if !removing && held.is_none() && undecided(record).is_some() {
                    continue;
                }
                let change = if removing {
                    SecretaryChange::End {
                        secretary: secretary.clone(),
                        by: record.by.clone(),
                        unverified: record.unverified,
                    }
                } else {
                    SecretaryChange::Appoint {
                        id: record.id.clone(),
                        confirms: held.map(|a| a.id.clone()),
                        secretary: secretary.clone(),
                        by: record.by.clone(),
                        unverified: record.unverified,
                    }
                };
                parts.push((committee.clone(), change));
            }
            unanswered.extend(parts.iter().map(|(committee, _)| committee.clone()));
            // All at once: committees that do not answer cost one timeout,
            // however many there are.
            let answers = join_all(parts.iter().map(|(committee, change)| {
                self.ask_writer(committee, |reply| CommitteeMsg::SetSecretary {
                    change: change.clone(),
                    locale: self.locale,
                    reply,
                })
            }))
            .await;
            for ((committee, _), answer) in parts.into_iter().zip(answers) {
                if answer.is_ok() {
                    unanswered.remove(&committee);
                }
                if let Err(error) = answer.and_then(|done| done.map_err(log_error)) {
                    failed.insert(committee, error.to_string());
                }
            }
        }
        for committee in touched {
            let info = self.chair(&committee).await?;
            seen.insert(committee, info);
        }
        if !record.done && outstanding(secretary, record, seen, unanswered).is_empty() {
            record.done = true;
            registry::put_scope(self.store.as_ref(), secretary, record)
                .await
                .map_err(log_error)?;
        }
        Ok(scope(secretary, record, seen, unanswered, failed))
    }

    /// Finish the changes a stop interrupted. One that still cannot finish
    /// stays pending and is listed; it does not keep the Senate from starting.
    pub(super) async fn resume_secretary_scopes(&self) {
        let mut gate = self.scope_gate.lock().await;
        let mut records = match registry::scopes(self.store.as_ref()).await {
            Ok(records) => records,
            Err(error) => {
                tracing::warn!(%error, "secretary changes not resumed");
                return;
            }
        };
        records.retain(|(_, record)| !record.done);
        if records.is_empty() {
            return;
        }
        // Read once for all: a change of one secretary moves no other.
        let mut seen = match self.chairs_everywhere().await {
            Ok(seen) => seen,
            Err(error) => {
                tracing::warn!(%error, "secretary changes not resumed");
                return;
            }
        };
        for (secretary, mut record) in records {
            let unanswered = gate.entry(secretary.clone()).or_default();
            match self
                .apply_scope(&secretary, &mut record, &mut seen, unanswered)
                .await
            {
                Ok(scope) if scope.pending.is_empty() => {
                    tracing::info!(%secretary, change = %record.id, "resumed a secretary change");
                }
                Ok(scope) => {
                    tracing::warn!(%secretary, pending = ?scope.pending, "a secretary change is still pending");
                }
                Err(error) => tracing::warn!(%secretary, %error, "secretary change not resumed"),
            }
        }
    }
}

fn scope(
    secretary: &SenatorName,
    record: &ScopeRecord,
    seen: &BTreeMap<CommitteeId, ChairInfo>,
    unanswered: &BTreeSet<CommitteeId>,
    mut failed: BTreeMap<CommitteeId, String>,
) -> SecretaryScope {
    let pending = outstanding(secretary, record, seen, unanswered);
    SecretaryScope {
        secretary: secretary.clone(),
        change: record.id.clone(),
        committees: in_force(secretary, seen)
            .map(|(c, held)| (c.clone(), held.clone()))
            .collect(),
        pending: pending
            .into_iter()
            .map(|(committee, removal)| PendingScope {
                committee: committee.clone(),
                removal,
                reason: failed.remove(committee).or_else(|| {
                    let held = seen.get(committee)?.secretary(secretary);
                    (!removal && held.is_none()).then(|| undecided(record))?
                }),
            })
            .collect(),
        chairs: seen
            .iter()
            .filter(|(_, info)| info.secretary(secretary).is_none())
            .filter_map(|(c, info)| Some((c.clone(), info.appointment()?.clone())))
            .filter(|(_, chair)| {
                matches!(&chair.basis, AppointmentBasis::Secretary { secretary: by, .. } if by == secretary)
            })
            .collect(),
    }
}

#[cfg(feature = "host")]
impl ServerHub {
    /// Make `record.committees` the whole set `secretary` covers. The caller
    /// has checked who asks and that each committee exists.
    pub(super) async fn set_secretary_scope(
        self: &std::sync::Arc<Self>,
        secretary: SenatorName,
        mut record: ScopeRecord,
        expected: Option<ScopeState>,
    ) -> Result<SecretaryScope, HubError> {
        let mut gate = self.scope_gate.clone().lock_owned().await;
        let unanswered = gate.entry(secretary.clone()).or_default();
        // The logs must say what became of earlier requests before this change
        // is decided on them. The caller has asked each writer already, but it
        // may have fallen silent while this change waited for the gate. Ask
        // again, and refuse as the caller does: nothing is stored.
        for committee in &record.committees {
            if unanswered.contains(committee) {
                self.ask_writer(committee, CommitteeMsg::IsArchived).await?;
                unanswered.remove(committee);
            }
        }
        let prior = registry::scope(self.store.as_ref(), &secretary)
            .await
            .map_err(log_error)?;
        let mut seen = self.chairs_everywhere().await?;
        let stale = || {
            Err(HubError::Rejected(format!(
                "{}: what {secretary} covers {}",
                record.id,
                crate::engine::authority::STALE
            )))
        };
        // Its first arrival. Afterwards the ID alone answers a retry.
        if prior.as_ref().is_none_or(|prior| prior.id != record.id)
            && let Some(expected) = expected
        {
            let now = prior.as_ref().map_or_else(ScopeState::default, |prior| {
                scope(&secretary, prior, &seen, unanswered, BTreeMap::new()).state()
            });
            if now != expected {
                return stale();
            }
        }
        match prior {
            Some(prior) if prior.id == record.id => {
                if (&prior.by, &prior.committees) != (&record.by, &record.committees) {
                    return Err(HubError::Rejected(format!(
                        "{} already names another change",
                        record.id
                    )));
                }
                record = prior;
            }
            Some(prior) if prior.earlier.contains(&record.id) => {
                return stale();
            }
            prior => {
                let kept = in_force(&secretary, &seen).map(|(c, _)| c.clone());
                record.kept = Some(kept.collect());
                if let Some(prior) = prior {
                    record.earlier = prior.earlier;
                    record.earlier.push(prior.id);
                }
            }
        }
        // Refused before it is stored: otherwise switching the rule on later
        // would complete it. Removals are always possible.
        let adds = outstanding(&secretary, &record, &seen, unanswered)
            .iter()
            .any(|(_, removal)| !removal);
        if adds && !self.appointed_authority() {
            return Err(HubError::Rejected(
                "appointed authority is switched off in this Senate".into(),
            ));
        }
        let hub = self.clone();
        // A caller that leaves must not leave the change half made.
        tokio::spawn(async move {
            let unanswered = gate.entry(secretary.clone()).or_default();
            if !record.done {
                registry::put_scope(hub.store.as_ref(), &secretary, &record)
                    .await
                    .map_err(log_error)?;
            }
            hub.apply_scope(&secretary, &mut record, &mut seen, unanswered)
                .await
        })
        .await
        .map_err(|e| HubError::Unavailable(e.to_string()))?
    }

    pub(super) async fn secretary_scopes(&self) -> Result<Vec<SecretaryScope>, HubError> {
        let mut gate = self.scope_gate.lock().await;
        let seen = self.chairs_everywhere().await?;
        Ok(registry::scopes(self.store.as_ref())
            .await
            .map_err(log_error)?
            .iter()
            .map(|(secretary, record)| {
                let unanswered = gate.entry(secretary.clone()).or_default();
                scope(secretary, record, &seen, unanswered, BTreeMap::new())
            })
            .collect())
    }
}
