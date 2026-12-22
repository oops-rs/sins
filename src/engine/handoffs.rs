//! The requests handed to this committee's chairs, and which were accepted.
//!
//! Folded with the writer's other views, so accepting one and removing the
//! secretary it came from are decided in one order.

use std::collections::BTreeMap;

use crate::{Address, Event, EventId, Handoff, Kind, SenatorName, Seq, meta};

pub(crate) struct Held {
    pub handoff: Handoff,
    /// The senator who asked, here or on the committee it came from.
    pub from: SenatorName,
    pub chair: SenatorName,
    /// The chair's appointment it was last accepted under, and where.
    pub accepted: Option<(EventId, Seq)>,
}

#[derive(Default)]
pub(crate) struct Handoffs(BTreeMap<Seq, Held>);

impl Handoffs {
    pub(crate) fn observe(&mut self, event: &Event) {
        if let Some(handoff) = Handoff::of(event) {
            let from = event.on_behalf_of.as_ref().unwrap_or(&event.from);
            // The sending side of one names no recipient: nobody accepts it.
            if let ([Address::Senator(chair)], Some(from)) =
                (event.to.as_slice(), from.as_senator())
            {
                self.0.entry(event.seq).or_insert_with(|| Held {
                    handoff,
                    from: from.clone(),
                    chair: chair.clone(),
                    accepted: None,
                });
            }
        } else if event.kind == Kind::Status
            && let Some(under) = event.meta.get(meta::HANDOFF_ACCEPTED)
            && let Some(held) = event.thread.and_then(|root| self.0.get_mut(&root))
            && event.from.as_senator() == Some(&held.chair)
            && let Ok(under) = serde_json::from_value(under.clone())
        {
            held.accepted = Some((under, event.seq));
        }
    }

    pub(crate) fn get(&self, root: Seq) -> Option<&Held> {
        self.0.get(&root)
    }
}
