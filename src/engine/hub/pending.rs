//! The one list of what waits on a committee, for whom and why ([`Pending`]). The
//! dockets of the Speaker and the chair show the part of it that is theirs.
//!
//! It is put together when it is read, from what the log says ([`TaskBoard`],
//! [`Asks`], the proposals and the handoffs) and from what only the server knows:
//! who is connected, whether a child Senate is offline and whether the command chain
//! is on. While it is on, what waits for a chair that cannot decide is for the
//! Speaker, unless the Speaker may not read the committee.

use chrono::{DateTime, Utc};

use super::*;
use crate::api::{PendingPage, PendingQuery};
use crate::engine::asks::{Ask, Asks};
use crate::engine::chain::{self, Chain};
use crate::{HandoffLapse, Pending, PendingReason, PickPayload, Waiting, WaitsOn};

impl Fold for Asks {
    fn fresh(_: &CommitteeId, roster: &Roster) -> Self {
        Asks::new(roster.people())
    }
    fn head(&self) -> Seq {
        Asks::head(self)
    }
    fn observe(&mut self, event: &Event) {
        Asks::observe(self, event);
    }
}

/// Which part of the list somebody wants.
#[derive(Clone, Copy, Default)]
struct Wanted<'a> {
    /// What the docket of this office shows.
    office: Option<&'a Address>,
    /// From when on what an office was asked inside a thread counts.
    inside: Option<DateTime<Utc>>,
    /// Also what a person has not answered after this.
    news: Option<Seq>,
}

/// While the command chain is on: whether a chair is appointed that can decide, and
/// whether the Speaker may read the committee.
#[derive(Clone, Copy)]
struct Offices {
    chair: bool,
    desk: bool,
}

/// One thing that waits, and what the docket of an office has of it.
#[derive(Clone)]
struct Row {
    pending: Pending,
    docket: OnDocket,
}

#[derive(Clone)]
enum OnDocket {
    /// Not there: a request to accept and delivered work are found elsewhere.
    No,
    /// This event or, for `None`, the first of the thread.
    Item(Option<Box<Event>>),
    /// The thread, with what there is to decide or to answer inside it.
    Inside,
}

/// What `event` puts to `on`. Inside a thread it leaves out that one's title.
fn put_to(on: Address, event: &Event, reason: PendingReason) -> Pending {
    let (title, text) = if event.thread.is_none() {
        (crate::task::untitled(&event.body), None)
    } else {
        let text = crate::task::summarize_line(&event.body);
        (String::new(), Some(text))
    };
    Pending {
        root: event.thread.unwrap_or(event.seq),
        on,
        reason,
        instead_of: Vec::new(),
        seq: event.seq,
        since: event.ts,
        from: event.from.clone(),
        title,
        text,
    }
}

impl Row {
    fn item(pending: Pending, event: &Event) -> Self {
        let docket = OnDocket::Item(Some(Box::new(event.clone())));
        Self { pending, docket }
    }

    fn asked(ask: &Ask, on: &Address) -> Self {
        let event = &ask.event;
        let decides = ask.is_prompt || ask.about.is_some() || PickPayload::of(event).is_some();
        let reason = match event.kind {
            _ if decides => PendingReason::Decision,
            Kind::Note => PendingReason::News,
            _ => PendingReason::Answer,
        };
        let pending = put_to(on.clone(), event, reason);
        if ask.is_inside() {
            let docket = OnDocket::Inside;
            return Self { pending, docket };
        }
        Self::item(pending, event)
    }

    /// The same for `on`, in place of whom it was for.
    fn passed_to(mut self, on: Address) -> Self {
        let was = std::mem::replace(&mut self.pending.on, on);
        self.pending.instead_of = vec![was];
        self
    }
}

/// Why `event` is on a docket, by the words for that. `instead_of`: whom the office
/// stands in for.
fn awaiting(event: &Event, instead_of: &[Address]) -> Awaiting {
    match instead_of.first() {
        Some(Address::Child { senate, .. }) => Awaiting::ChildOffline {
            child: senate.clone(),
        },
        Some(Address::Senator(_)) => Awaiting::Away {
            agents: (instead_of.iter())
                .filter_map(|who| who.as_senator().cloned())
                .collect(),
        },
        _ => PickPayload::of(event).map_or(Awaiting::Addressed, |pick| Awaiting::Pick {
            owner: pick.owner,
            candidates: pick.candidates,
        }),
    }
}

/// The child Senate in whose place somebody is asked.
fn child_of(p: &Pending) -> Option<&Name> {
    let mut children = p.instead_of.iter().filter_map(Address::as_child);
    children.next().map(|(child, _)| child)
}

/// What the task threads wait for. A request that was `handed` to the chair and
/// that nobody took on waits for that office, not for the agent it names.
fn task_rows(board: &TaskBoard, handed: &[(Seq, bool)], wanted: Wanted<'_>) -> Vec<Row> {
    // Not while it waits for something else, nor once it was answered.
    let handed = handed.iter().filter_map(|(root, is_stuck)| {
        let thread = board.get(*root)?;
        (thread.waits() == Some(WaitsOn::Agents)).then_some((thread, *is_stuck))
    });
    let handed: Vec<_> = handed.collect();
    let mut rows = Vec::new();
    for pending in board.pending(wanted.news) {
        let is_handed = handed.iter().any(|(thread, _)| thread.root == pending.root);
        if is_handed && pending.reason.waits() {
            continue;
        }
        let asks = board.get(pending.root).is_some_and(|t| t.waiting.is_some());
        // Also what came to an office without anybody asking it.
        let came = wanted.inside.is_some_and(|from| pending.since >= from);
        let docket = match pending.reason {
            PendingReason::Decision if asks || came => OnDocket::Inside,
            PendingReason::Answer if came => OnDocket::Inside,
            _ => OnDocket::No,
        };
        rows.push(Row { pending, docket });
    }
    for (thread, is_stuck) in handed {
        let pending = thread.waits_for(Address::Chair, PendingReason::Handoff);
        let docket = OnDocket::No;
        let mut row = Row { pending, docket };
        if is_stuck {
            row = row.passed_to(Address::Speaker);
            row.docket = OnDocket::Item(None);
        }
        rows.push(row);
    }
    rows
}

impl ServerHub {
    /// What waits on `committee`.
    pub(crate) async fn pending(
        &self,
        committee: &CommitteeId,
        query: &PendingQuery,
    ) -> Result<PendingPage, HubError> {
        let head = self.head(committee).await?;
        let wanted = Wanted {
            inside: Some(DateTime::<Utc>::MIN_UTC),
            news: query.news_after,
            ..Default::default()
        };
        let (mut rows, _) = self.rows(committee, wanted).await?;
        if let Some(who) = &query.who {
            let who = self.primary_name(who, committee).await?;
            let chairs = self.chair(committee).await?.chair.as_ref() == Some(&who);
            let presides =
                (self.office()).is_some_and(|o| o.desk_owner() == Some(&who) || o.works_desk(&who));
            rows.retain(|row| match &row.pending.on {
                Address::Chair => chairs,
                Address::Speaker => presides,
                on => on.as_senator() == Some(&who),
            });
        }
        let is_new = |p: &Pending| query.news_after.is_some_and(|after| p.seq > after);
        let mut items: Vec<_> = rows.into_iter().map(|row| row.pending).collect();
        items.retain(|p| p.reason.waits() || is_new(p));
        items.sort_by_key(|p| p.seq);
        self.entitle(committee, &mut items).await?;
        Ok(PendingPage {
            committee: committee.clone(),
            items,
            head,
        })
    }

    /// What waits for the chair or the Speaker and was put to them since the command
    /// chain is on. Nothing while it is off, nor for a Speaker that may not read the
    /// committee.
    pub(crate) async fn put_to_offices(
        &self,
        committee: &CommitteeId,
    ) -> Result<Vec<Pending>, HubError> {
        let Some(since) = self.seats.command_chain_since() else {
            return Ok(Vec::new());
        };
        let wanted = Wanted {
            inside: Some(since),
            ..Default::default()
        };
        let (rows, offices) = self.rows(committee, wanted).await?;
        let mut items: Vec<_> = rows.into_iter().map(|row| row.pending).collect();
        items.retain(|p| {
            let is_office = match p.on {
                Address::Chair => true,
                Address::Speaker => offices.is_some_and(|offices| offices.desk),
                _ => false,
            };
            is_office && p.reason.waits() && p.since >= since
        });
        items.sort_by_key(|p| p.seq);
        self.entitle(committee, &mut items).await?;
        Ok(items)
    }

    /// Who chairs `committee`, with the event since which they do.
    pub(crate) async fn chair_since(
        &self,
        committee: &CommitteeId,
    ) -> Result<Option<(SenatorName, (Seq, DateTime<Utc>))>, HubError> {
        let found = {
            let view = self.folded(&self.chairs, committee).await?;
            let chair = view.chair().map(|(chair, _)| chair.clone());
            chair.zip(view.fold().chair_since())
        };
        let Some((chair, since)) = found else {
            return Ok(None);
        };
        let event = self.get(committee, since).await?;
        Ok(event.map(|event| (chair, (since, event.ts))))
    }

    /// The last note on `committee` that a Speaker is away: which one, and when.
    pub(crate) async fn told_of_absence(
        &self,
        committee: &CommitteeId,
    ) -> Result<Option<(Address, DateTime<Utc>)>, HubError> {
        Ok(self
            .folded(&self.asks, committee)
            .await?
            .told_away()
            .cloned())
    }

    /// Whether `agent` is connected on any committee.
    pub(crate) fn is_connected_anywhere(&self, agent: &SenatorName) -> bool {
        self.presence.any_connected(agent)
    }

    /// Fill in the titles of the threads that something was asked in.
    async fn entitle(
        &self,
        committee: &CommitteeId,
        items: &mut [Pending],
    ) -> Result<(), HubError> {
        self.with_tasks(committee, |board| {
            for p in items.iter_mut().filter(|p| p.title.is_empty()) {
                let title = board.get(p.root).map(|thread| thread.title.clone());
                p.title = title.unwrap_or_default();
            }
        })
        .await?;
        for p in items.iter_mut().filter(|p| p.title.is_empty()) {
            if let Some(root) = self.get(committee, p.root).await? {
                p.title = crate::task::untitled(&root.body);
            }
        }
        Ok(())
    }

    /// What awaits the Speaker's desk on `committee` ([`crate::docket`]), with the
    /// facts about every seated agent (connected, presence, latest checkpoint, open
    /// threads).
    pub async fn docket(&self, committee: &CommitteeId) -> Result<DocketPage, HubError> {
        self.docket_page(committee, &Address::Speaker).await
    }

    /// The same for the committee's chair.
    pub async fn chair_docket(&self, committee: &CommitteeId) -> Result<DocketPage, HubError> {
        self.docket_page(committee, &Address::Chair).await
    }

    async fn docket_page(
        &self,
        committee: &CommitteeId,
        office: &Address,
    ) -> Result<DocketPage, HubError> {
        let wanted = Wanted {
            office: Some(office),
            inside: self.seats.command_chain_since(),
            news: None,
        };
        let (mut rows, _) = self.rows(committee, wanted).await?;
        // A thread that is an item itself shows what is asked inside it too.
        rows.sort_by_key(|row| matches!(row.docket, OnDocket::Inside));
        let mut items = Vec::<DocketItem>::new();
        let mut covered = BTreeMap::new();
        for Row { pending: p, docket } in rows {
            if p.on != *office {
                if let (Some(secretary), false) = (p.on.as_senator(), p.instead_of.is_empty()) {
                    covered.insert(p.root, secretary.clone());
                }
                continue;
            }
            let mut waiting = None;
            let event = match docket {
                OnDocket::No => continue,
                OnDocket::Item(event) => event,
                OnDocket::Inside => {
                    waiting = Some(Waiting {
                        on: p.instead_of.first().unwrap_or(&p.on).clone(),
                        by: p.from,
                        seq: p.seq,
                        ts: p.since,
                        reason: p.text,
                    });
                    None
                }
            };
            if waiting.is_some()
                && let Some(item) = items.iter_mut().find(|item| item.event.seq == p.root)
            {
                item.waiting = item.waiting.take().or(waiting);
                continue;
            }
            let event = match event {
                Some(event) => *event,
                None => match self.get(committee, p.root).await? {
                    Some(event) => event,
                    None => continue,
                },
            };
            items.push(DocketItem {
                awaiting: awaiting(&event, &p.instead_of),
                intended: crate::locator::intended(&event),
                event,
                waiting,
            });
        }
        items.sort_by_key(|item| item.event.seq);
        let roster = self.seats.snapshot();
        Ok(DocketPage {
            committee: committee.clone(),
            speaker: roster.speaker_seat(self.built_in.is_some()).ok().flatten(),
            office: roster.office(),
            items,
            covered,
            seats: self.seat_facts(committee, &roster).await?,
            head: self.head(committee).await?,
        })
    }

    /// The facts by which an office picks an agent or covers for one.
    async fn seat_facts(
        &self,
        committee: &CommitteeId,
        roster: &Roster,
    ) -> Result<Vec<SeatFacts>, HubError> {
        let open_threads = self.with_tasks(committee, |board| {
            let mut open = HashMap::<SenatorName, usize>::new();
            for thread in board.threads_where(|t| t.waits().is_some()) {
                // An agent named twice still has the thread once.
                for agent in thread.agents().collect::<BTreeSet<_>>() {
                    *open.entry(agent.clone()).or_default() += 1;
                }
            }
            open
        });
        let open_threads = open_threads.await?;
        let mut agents = roster.agents();
        agents.retain(|agent| !self.presence.is_unseated(committee, agent));
        let mut latest: HashMap<SenatorName, CheckpointFacts> = {
            let cached = self.folded(&self.checkpoints, committee).await?;
            let facts = |agent: &SenatorName| {
                let c = cached.latest(agent)?;
                let facts = CheckpointFacts {
                    seq: c.seq,
                    ts: c.ts,
                    summary: c.body.clone(),
                    branch: c.checkpoint.branch.clone(),
                };
                Some((agent.clone(), facts))
            };
            agents.iter().filter_map(facts).collect()
        };
        let presence = match self.presence(committee).await {
            Ok(page) => page.agents,
            Err(e) => {
                tracing::debug!(%committee, "docket without presence: {e}");
                Vec::new()
            }
        };
        let duties = self.duties(committee).await?;
        let facts = agents.into_iter().map(|agent| {
            let presence = presence.iter().find(|p| p.agent == agent);
            SeatFacts {
                connected: self.presence.is_connected(committee, &agent),
                presence: presence.map(|p| p.state),
                last_seen: presence.and_then(|p| p.last_seen),
                checkpoint: latest.remove(&agent),
                open_threads: open_threads.get(&agent).copied().unwrap_or_default(),
                duty: duties.get(&agent).cloned(),
                paused: presence.is_some_and(|p| p.paused),
                hosted: presence.and_then(|p| p.hosted),
                agent,
            }
        });
        Ok(facts.collect())
    }

    /// One look at the command chain, on since `since`, so that all that waits is for the
    /// same offices: which there are, and which has yet to put forward each of the
    /// `open` proposals. `None` while nobody is Speaker. The committee's writer has the
    /// last word on what it stores.
    async fn offices(
        &self,
        committee: &CommitteeId,
        since: DateTime<Utc>,
        open: &[(String, Event)],
    ) -> Result<Option<(Offices, Vec<Option<Address>>)>, HubError> {
        let visible = self.committee_visibility(committee).await?;
        let view = self.folded(&self.chairs, committee).await?;
        let roster = self.seats.snapshot();
        let reads = |who: &Name| admits(&visible, who, None);
        // An appointment ends with the seat.
        let takes_work = |worker: &SenatorName| roster.owner_of(worker).is_some_and(reads);
        let reads = |who: Option<&Name>| who.map_or(!visible.private, reads);
        let chain = Chain::new(&view, &roster, &takes_work, reads);
        Ok(chain.map(|chain| {
            let offices = Offices {
                chair: chain.has_chair(),
                desk: chain.has_desk(),
            };
            let decides = |(_, event): &(String, Event)| {
                let counts = event.ts >= since;
                counts.then(|| chain.decides(event)).flatten()
            };
            (offices, open.iter().map(decides).collect())
        }))
    }

    /// Everything that waits now, and the offices as they were then while the command
    /// chain is on. For a docket that includes what others cover for, and what is for
    /// another office.
    async fn rows(
        &self,
        committee: &CommitteeId,
        wanted: Wanted<'_>,
    ) -> Result<(Vec<Row>, Option<Offices>), HubError> {
        // Without the chain no docket shows proposals or what was handed over.
        let since = self.seats.command_chain_since();
        let mut open = Vec::new();
        if wanted.office.is_none() || since.is_some() {
            open = self.open_proposals(committee).await?;
        }
        let look = match since {
            Some(since) => self.offices(committee, since, &open).await?,
            None => None,
        };
        let (chain, decide) = look.unzip();
        let decide = decide.unwrap_or_else(|| vec![None; open.len()]);
        // Whether what no chair can deal with is for the Speaker.
        let passes = chain.is_some_and(|offices| offices.desk);
        let (mut handed, mut proposed) = (Vec::new(), Vec::new());
        if wanted.office.is_none() || chain.is_some() {
            proposed = self.waiting_proposals(open, decide);
            if self.seats.appointed_authority() {
                handed = self.waiting_handoffs(committee).await?;
                for (_, is_stuck) in &mut handed {
                    *is_stuck &= passes;
                }
            }
        }
        let (mut rows, unanswered) = self
            .with_tasks(committee, |board| {
                let unanswered = board.threads_where(|t| {
                    t.state == StatusState::Processing
                        && t.kind == Kind::Question
                        && !t.answered
                        && t.waiting.is_none()
                });
                let unanswered = unanswered.into_iter().map(|t| {
                    let row = t.waits_for(Address::Speaker, PendingReason::Answer);
                    (row, t.agents.clone())
                });
                let unanswered = unanswered.collect::<Vec<_>>();
                (task_rows(board, &handed, wanted), unanswered)
            })
            .await?;
        if let Some(offices) = chain.filter(|offices| offices.desk) {
            // Nobody but the Speaker can decide it for whoever was to.
            let is_gone = |p: &Pending| match &p.on {
                Address::Chair => !offices.chair,
                Address::Senator(agent) => {
                    p.reason == PendingReason::Decision
                        && self.presence.is_unseated(committee, agent)
                }
                _ => false,
            };
            let pass = |row: Row| match is_gone(&row.pending) {
                true => row.passed_to(Address::Speaker),
                false => row,
            };
            rows = rows.into_iter().map(pass).collect();
        }
        for row in self.asked(committee, wanted.inside, passes).await? {
            let p = &row.pending;
            // Somebody decides on the proposal that it is. What is asked in its
            // thread is another matter.
            let known = |q: &Row| (q.pending.root, &q.pending.on) == (p.seq, &p.on);
            // Two offices were asked, and one stands in for the other. What it does
            // for a child Senate comes on top of what it was asked itself.
            let is_same = |q: &Row| {
                (q.pending.seq, &q.pending.on) == (p.seq, &p.on)
                    && child_of(&q.pending) == child_of(p)
            };
            if proposed.iter().any(known) {
                continue;
            }
            match rows.iter().position(is_same) {
                // It waits, so it is more than news.
                Some(at) if !rows[at].pending.reason.waits() => rows[at] = row,
                Some(_) => {}
                None => rows.push(row),
            }
        }
        rows.extend(proposed);
        rows.extend(
            self.covers(committee, wanted.office, chain, unanswered)
                .await?,
        );
        Ok((rows, chain))
    }

    /// The requests handed to the chair that nobody took on yet, each with whether no
    /// chair can do so now. Then it is for whoever is above.
    async fn waiting_handoffs(
        &self,
        committee: &CommitteeId,
    ) -> Result<Vec<(Seq, bool)>, HubError> {
        // None that was accepted or has ended, whenever that was.
        let list = |reply| CommitteeMsg::ListHandoffs {
            since: DateTime::<Utc>::MAX_UTC,
            reply,
        };
        let (held, _) = self.ask_writer(committee, list).await?.map_err(log_error)?;
        let waiting = held.into_iter().filter_map(|held| {
            let is_stuck = match held.state.lapsed {
                None => false,
                Some(HandoffLapse::NoChair | HandoffLapse::Ineligible) => true,
                Some(_) => return None,
            };
            Some((held.root, is_stuck))
        });
        Ok(waiting.collect())
    }

    /// The proposals that nobody decided on: the title, and the last revision.
    async fn open_proposals(
        &self,
        committee: &CommitteeId,
    ) -> Result<Vec<(String, Event)>, HubError> {
        let open = self.with_governance(committee, |governance| {
            let open = governance.proposals().waiting();
            open.map(|p| (p.title.clone(), p.revision.clone()))
                .collect::<Vec<_>>()
        });
        let mut latest = Vec::new();
        for (title, revision) in open.await? {
            if let Some(event) = self.get_by_id(committee, &revision).await? {
                latest.push((title, event));
            }
        }
        Ok(latest)
    }

    /// Each of the `open` proposals waits for the office that has yet to put it forward,
    /// if there is one, else for a person.
    fn waiting_proposals(
        &self,
        open: Vec<(String, Event)>,
        offices: Vec<Option<Address>>,
    ) -> Vec<Row> {
        let person = self.deciding_person();
        let rows = open.into_iter().zip(offices);
        let rows = rows.filter_map(|((title, event), office)| {
            let on = office.or_else(|| person.clone())?;
            let pending = put_to(on, &event, PendingReason::Decision);
            Some(Row {
                pending: Pending { title, ..pending },
                docket: OnDocket::Item(None),
            })
        });
        rows.collect()
    }

    /// Who decides on what is for a person: whoever is Speaker or runs it, else the
    /// first owner.
    fn deciding_person(&self) -> Option<Address> {
        let roster = self.seats.snapshot();
        let is_person = |who: &&Name| roster.principal(who).is_some_and(|p| p.kind.is_person());
        let office = roster.office();
        let speaker = office.as_ref().and_then(Office::desk_owner);
        let speaker = speaker.and_then(|speaker| chain::runs(&roster, speaker));
        let mut people = speaker.into_iter().chain(&self.owners);
        people.find(is_person).map(Address::senior)
    }

    /// What was put to an office or a person. What a chair cannot answer `passes` to
    /// the Speaker.
    async fn asked(
        &self,
        committee: &CommitteeId,
        inside: Option<DateTime<Utc>>,
        passes: bool,
    ) -> Result<Vec<Row>, HubError> {
        let roster = self.seats.snapshot();
        let office = roster.office();
        let asks = self.folded(&self.asks, committee).await?;
        let chair = asks.chair();
        let connected = chair.is_some_and(|chair| self.presence.is_connected(committee, chair));
        let mut rows = Vec::new();
        for (ask, to) in asks.open(inside) {
            let (row, from) = (Row::asked(ask, to), &ask.event.from);
            if *to != Address::Chair {
                rows.push(row);
                continue;
            }
            // Other people ask a person who chairs, and agents the Speaker instead.
            let answers = chair.is_some_and(|chair| {
                !roster.is_human_person(chair) || roster.is_person_address(from)
            });
            if passes && !answers {
                rows.push(row.passed_to(Address::Speaker));
                continue;
            }
            // Carry the same open approval to the desk if its chair goes away between
            // the original notice and the viewer's input.
            let at_desk = |agent| office.as_ref().is_some_and(|o| o.works_desk(agent));
            if ask.is_prompt && !connected && !from.as_senator().is_some_and(at_desk) {
                rows.push(row.clone().passed_to(Address::Speaker));
            }
            rows.push(row);
        }
        // A question put to a child Senate that is offline, with nothing said of it yet,
        // is the office's: answered for the child, or said held. Whoever works the desk
        // sees it, the person presiding too.
        let (now, children) = (Utc::now(), self.children());
        for (event, child) in asks.of_children() {
            let asked = event.to.iter().find(|to| to.as_child().is_some());
            let mut children = children.iter().filter(|c| c.name == *child);
            if let Some(asked) = asked
                && children.any(|c| c.is_offline(now))
            {
                let pending = put_to(asked.clone(), event, PendingReason::Answer);
                rows.push(Row::item(pending, event).passed_to(Address::Speaker));
            }
        }
        Ok(rows)
    }

    /// Who covers for agents that were asked and are away. The first is a secretary of
    /// theirs that is present, else it is the desk and the chair, each unless it was
    /// asked itself. While the command chain is on, only one of them is: the chair
    /// that is appointed, if it is there, else a Speaker that may read the committee.
    async fn covers(
        &self,
        committee: &CommitteeId,
        office: Option<&Address>,
        chain: Option<Offices>,
        unanswered: Vec<(Pending, Vec<SenatorName>)>,
    ) -> Result<Vec<Row>, HubError> {
        let is_away = |agent: &SenatorName| !self.presence.is_connected(committee, agent);
        let chair = self.chair(committee).await?.chair;
        // Covering for an absent agent is a duty toward others: what is for the holder
        // of the office is its own question, delivered when its session opens.
        let holder = self.desk_seat().and_then(|seat| seat.senator().cloned());
        let mut offices = vec![(Address::Chair, chair), (Address::Speaker, holder)];
        offices.retain(|(one, holder)| match chain {
            None => office.is_none_or(|office| office == one),
            Some(can) if *one == Address::Chair => {
                can.chair && holder.as_ref().is_some_and(|chair| !is_away(chair))
            }
            Some(can) => can.desk,
        });
        let roster = self.seats.snapshot();
        let mut rows = Vec::<Row>::new();
        for (question, asked) in unanswered {
            for (office, holder) in &offices {
                let others = asked.iter().filter(|a| Some(*a) != holder.as_ref());
                let others = others.filter(|a| !self.presence.is_unseated(committee, a));
                let others: Vec<_> = others.cloned().collect();
                if others.is_empty() || !others.iter().all(|a| roster.knows(a) && is_away(a)) {
                    continue;
                }
                let Some(event) = self.get(committee, question.root).await? else {
                    break;
                };
                if event.is_chair_discussion() {
                    break;
                }
                let secretary = match others.as_slice() {
                    [only] => self.present_secretary(&roster, committee, only),
                    _ => None,
                };
                let pending = Pending {
                    on: secretary.map_or_else(|| office.clone(), |s| Address::senator(&s)),
                    instead_of: others.iter().map(Address::senator).collect(),
                    ..question.clone()
                };
                if !rows.iter().any(|row| row.pending == pending) {
                    rows.push(Row::item(pending, &event));
                }
                if chain.is_some() {
                    break;
                }
            }
        }
        Ok(rows)
    }

    /// The agent secretary that covers for `agent` now: the first of its
    /// secretaries, in order, that is an agent of this Senate with a live
    /// connection on `committee`. The built-in session ends the search
    /// (it covers by its own timers, after any agent listed before it has
    /// had its turn), as does anyone who is no agent.
    fn present_secretary(
        &self,
        roster: &Roster,
        committee: &CommitteeId,
        agent: &SenatorName,
    ) -> Option<SenatorName> {
        crate::select_away_cover_secretary(
            roster.secretaries_of(agent),
            self.built_in.as_ref(),
            |secretary| roster.is_agent(secretary),
            |secretary| {
                if self.presence.is_connected(committee, secretary) {
                    crate::SecretaryAvailability::Online
                } else {
                    crate::SecretaryAvailability::Offline
                }
            },
        )
    }
}

#[cfg(test)]
mod tests;
