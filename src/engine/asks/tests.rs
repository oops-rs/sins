use serde_json::json;

use super::*;
use crate::task::{WatchdogPayload, WatchdogPhase};
use crate::{ChairPayload, CommitteeId, NewEvent, Origin, worker};

fn committee() -> CommitteeId {
    CommitteeId::new("refund-v2").unwrap()
}

/// An office as such, anybody else as a senator.
fn who(s: &str) -> Address {
    s.parse()
        .unwrap_or_else(|_| format!("senator::{s}").parse().unwrap())
}

fn event(kind: Kind, from: &str, to: &[&str]) -> NewEvent {
    let mut event = NewEvent::new(committee(), kind, who(from), "so?");
    event.to = to.iter().map(|to| who(to)).collect();
    event
}

fn status(from: &str, state: StatusState) -> NewEvent {
    event(Kind::Status, from, &[]).with_meta(meta::STATUS, StatusPayload::new(state).value())
}

/// What the Speaker says in a thread under its own name.
fn own(kind: Kind, to: &[&str]) -> NewEvent {
    event(kind, "claude", to).with_meta(meta::FOR_OFFICE, json!("speaker"))
}

/// From this thread of the Senate above.
fn brought_down(kind: Kind, thread: u64, to: &[&str]) -> NewEvent {
    let origin = Origin {
        locator: "/acme::refund-v2::senator::carol".parse().unwrap(),
        thread: Seq(thread),
    };
    event(kind, "committee", to).with_meta(meta::ORIGIN, origin.value())
}

struct Log(Asks);

impl Log {
    /// `lead` chairs. Only `alice` is a person.
    fn new() -> Self {
        let mut log = Self(Asks::new(People::new([Name::new("alice").unwrap()])));
        log.chaired("lead");
        log
    }

    fn add(&mut self, event: NewEvent) -> Seq {
        let event = event.into_event(self.0.head().next(), Utc::now());
        self.0.observe(&event);
        event.seq
    }

    fn within(&mut self, root: Seq, event: NewEvent) -> Seq {
        self.add(event.in_thread(root))
    }

    fn chaired(&mut self, chair: &str) {
        let set = ChairPayload::new(chair.parse().unwrap());
        self.add(event(Kind::Note, "committee", &[]).with_meta(meta::CHAIR, set.value()));
    }

    /// What is open, with everything that an office was asked inside a thread.
    fn open(&self) -> Vec<(Seq, Address)> {
        Self::listed(self.0.open(Some(DateTime::<Utc>::MIN_UTC)))
    }

    fn listed(open: Vec<(&Ask, &Address)>) -> Vec<(Seq, Address)> {
        let open = open.into_iter();
        open.map(|(ask, to)| (ask.event.seq, to.clone())).collect()
    }

    /// Whether what `asks` puts to somebody inside a thread is over after `then`.
    fn ends(asks: &NewEvent, then: NewEvent) -> bool {
        let mut log = Self::new();
        let root = log.add(event(Kind::Request, "alice", &["worker"]));
        log.within(root, asks.clone());
        assert_eq!(log.open().len(), 1, "{asks:?}");
        log.within(root, then);
        log.open().is_empty()
    }
}

#[test]
fn an_open_item_waits_on_whoever_chairs_now() {
    let mut log = Log::new();
    let asked = log.add(event(Kind::Question, "alice", &["chair"]));
    let open = [(asked, Address::Chair)];
    assert_eq!(log.open(), open);
    log.chaired("next");
    assert_eq!(log.open(), open);
    log.within(asked, event(Kind::Answer, "lead", &[]));
    assert_eq!(log.open(), open, "it does not chair any more");
    // It leaves for good: a new chair does not bring it back.
    log.within(asked, event(Kind::Answer, "next", &[]));
    assert_eq!(log.open(), []);
    log.chaired("lead");
    assert_eq!(log.open(), []);
}

/// The chair's own message to `chair` is not on its own docket, and is on the
/// next chair's.
#[test]
fn the_chairs_own_message_to_the_chair_waits_on_the_next_chair() {
    let mut log = Log::new();
    let own = log.add(event(Kind::Question, "lead", &["chair"]));
    assert_eq!(log.open(), []);
    log.chaired("next");
    assert_eq!(log.open(), [(own, Address::Chair)]);
    let nexts = log.add(event(Kind::Question, "next", &["chair"]));
    assert_eq!(log.open(), [(own, Address::Chair)]);
    let root = log.add(event(Kind::Request, "alice", &["worker"]));
    let inside = log.within(root, event(Kind::Question, "next", &["chair"]));
    assert_eq!(log.open(), [(own, Address::Chair)]);
    log.chaired("lead");
    assert_eq!(log.open(), [nexts, inside].map(|own| (own, Address::Chair)));
}

#[test]
fn what_opens_a_thread_waits_for_the_office_that_it_names() {
    let mut log = Log::new();
    let mut roots = Vec::new();
    for kind in [Kind::Question, Kind::Request, Kind::Note] {
        roots.push(log.add(event(kind, "worker", &["speaker", "chair", "speaker"])));
    }
    // The office's own messages do not wait for it, nor does a chat for anyone.
    log.add(event(Kind::Note, "speaker", &["speaker"]));
    log.add(event(Kind::Chat, "alice", &["speaker"]));
    let both = |root: &Seq| [(*root, Address::Speaker), (*root, Address::Chair)];
    let expected: Vec<_> = roots.iter().flat_map(both).collect();
    assert_eq!(log.open(), expected);
    assert_eq!(Log::listed(log.0.open(None)), expected);

    log.within(roots[0], event(Kind::Note, "worker", &[]));
    assert_eq!(log.open(), expected, "somebody else says something");
    // The chair is done with one, which the Speaker has yet to look at. The
    // Speaker's office deals with another for both, and archives the last.
    log.within(roots[0], event(Kind::Note, "lead", &[]));
    log.within(roots[1], event(Kind::Answer, "speaker", &[]));
    log.within(roots[2], status("alice", StatusState::Archived));
    assert_eq!(log.open(), [(roots[0], Address::Speaker)]);
}

#[test]
fn a_pick_waits_until_the_speaker_relays_it() {
    let mut log = Log::new();
    let pick = event(Kind::Question, "alice", &["speaker"]);
    let root = log.add(pick.with_meta(meta::PICK, json!({"candidates": ["worker", "other"]})));
    let relay = event(Kind::Question, "speaker", &["other"]);
    let from = |root: Seq| relay.clone().with_meta(meta::RELAYED_FROM, json!(root));
    log.add(from(Seq(1)));
    assert_eq!(log.open(), [(root, Address::Speaker)]);
    // It gives away what opened the thread, not what was asked inside.
    let inside = log.within(root, event(Kind::Question, "worker", &["speaker"]));
    log.add(from(root));
    assert_eq!(log.open(), [(inside, Address::Speaker)]);
}

/// Only what a bot asked by way of a worker waits for more than a guess.
#[test]
fn a_provisional_answer_does_for_an_item_of_the_office() {
    for (from, waits) in [
        ("senator::worker", false),
        (&format!("guest::{}/w1", worker::GUEST_PLATFORM), true),
    ] {
        let mut log = Log::new();
        let root = log.add(event(Kind::Question, from, &["speaker"]));
        let guess = event(Kind::Answer, "speaker", &[]).with_meta(meta::PROVISIONAL, json!(true));
        log.within(root, guess);
        assert_eq!(!log.open().is_empty(), waits, "{from}");
    }
}

/// An item brought down from the Senate above leaves when an answer from the same
/// thread above lands under it. An answer from another thread, or a note, leaves it.
#[test]
fn an_item_from_above_leaves_when_it_was_answered_there() {
    let brought = |kind: Kind, thread: u64| brought_down(kind, thread, &["speaker"]);
    let mut log = Log::new();
    let [answered, noted, other] = [7, 9, 11].map(|at| log.add(brought(Kind::Question, at)));
    log.within(answered, brought(Kind::Answer, 7));
    log.within(noted, brought(Kind::Note, 9));
    log.within(other, brought(Kind::Answer, 12));
    assert_eq!(
        log.open(),
        [noted, other].map(|root| (root, Address::Speaker))
    );
}

/// A root question put to a child Senate is tracked until a line of the office says
/// something of it, the child replies, or the thread is archived.
#[test]
fn a_question_for_a_child_senate_is_tracked_until_something_settles_it() {
    let desk = "north-desk::refund-v2::speaker";
    let mut log = Log::new();
    let ask = |kind| event(kind, "speaker", &[desk]);
    let [held, replied, asked, archived] = [(); 4].map(|()| log.add(ask(Kind::Question)));
    // Nobody answers these for the child.
    log.add(ask(Kind::Note));
    log.add(ask(Kind::Request));
    let tracked = |log: &Log| -> Vec<Seq> {
        let children = log.0.of_children();
        children
            .map(|(event, child)| {
                assert_eq!(child.as_str(), "north-desk");
                event.seq
            })
            .collect()
    };
    assert_eq!(tracked(&log), [held, replied, asked, archived]);
    assert_eq!(log.open(), []);
    let note = event(Kind::Note, "speaker", &[]);
    log.within(
        held,
        note.with_meta(meta::CHILD_OFFLINE, json!("north-desk")),
    );
    log.within(replied, event(Kind::Answer, desk, &[]));
    log.within(asked, event(Kind::Note, "alice", &[]));
    log.within(archived, status("speaker", StatusState::Archived));
    assert_eq!(tracked(&log), [asked]);
}

/// A question inside a thread is over once whoever was asked says something, or
/// whoever asked has an answer.
#[test]
fn a_question_inside_a_thread_waits_until_it_is_dealt_with() {
    let asked = |to: &str| event(Kind::Question, "worker", &[to]);
    let note = |from: &str| event(Kind::Note, from, &[]);
    let chat = |from: &str| event(Kind::Chat, from, &[]);
    let guess = event(Kind::Answer, "speaker", &["worker"]);
    let guess = guess.with_meta(meta::PROVISIONAL, json!(true));
    let verdict = json!({"verdict": "agent", "p_needs_human": 0.0, "p_agent": 1.0,
        "p_unsure": 0.0});
    let mut taken = StatusPayload::new(StatusState::Processing);
    taken.takeover = Some(Name::new("alice").unwrap());
    let taken = event(Kind::Status, "alice", &[]).with_meta(meta::STATUS, taken.value());
    let refused = note("committee").with_meta(meta::EXECUTION_REFUSED, json!(true));
    // What she said in a chat of the Senate above, brought down here.
    let source = json!({"platform": "im", "group_id": "g"});
    let mut above = brought_down(Kind::Note, 7, &[]);
    above.source = Some(serde_json::from_value(source).unwrap());
    above.on_behalf_of = Some(who("alice"));
    let early = |from: &str| note(from).with_meta(meta::SEEN, json!(2));
    for (to, then, ends) in [
        ("chair", note("lead"), true),
        ("chair", status("lead", StatusState::Processing), false),
        ("chair", note("speaker"), true),
        ("chair", own(Kind::Note, &[]), true),
        ("speaker", own(Kind::Note, &[]), true),
        ("speaker", note("claude"), false),
        ("chair", note("other"), false),
        ("chair", note("alice"), false),
        ("chair", early("lead"), false),
        ("speaker", note("speaker"), true),
        ("speaker", note("lead"), false),
        // What the office only records, and what is still to be read.
        ("speaker", guess.clone(), false),
        (
            "speaker",
            note("speaker").with_meta(meta::TRIAGE, verdict),
            false,
        ),
        (
            "speaker",
            note("speaker").with_meta(meta::DESK_OUTCOME, json!({"kind": "held"})),
            false,
        ),
        ("speaker", chat("speaker"), false),
        ("alice", note("alice"), true),
        ("alice", chat("alice"), true),
        ("alice", above, true),
        ("alice", early("alice"), false),
        ("alice", note("speaker"), false),
        ("alice", guess, false),
        // Whoever asked goes on, or has what it needs from somebody else.
        ("chair", note("worker"), false),
        ("chair", event(Kind::Answer, "worker", &["alice"]), true),
        ("alice", event(Kind::Answer, "other", &["worker"]), true),
        ("alice", event(Kind::Answer, "other", &[]), false),
        ("chair", taken, true),
        ("chair", refused, true),
        ("alice", status("worker", StatusState::Processing), false),
        ("alice", status("worker", StatusState::Archived), true),
    ] {
        let asked = asked(to);
        assert_eq!(Log::ends(&asked, then.clone()), ends, "{to}: {then:?}");
    }
    // The Speaker may add to what it asks the chair.
    let speakers = event(Kind::Question, "speaker", &["chair"]);
    assert!(!Log::ends(&speakers, note("speaker")));
    assert!(Log::ends(&speakers, note("lead")));
    let speakers = own(Kind::Question, &["chair"]);
    assert!(!Log::ends(&speakers, own(Kind::Note, &[])));
    assert!(Log::ends(&speakers, note("lead")));
}

/// What the Speaker says under its own name is its office's word on what opens a
/// thread too, except on what it asks the chair.
#[test]
fn the_speaker_deals_with_an_item_under_its_own_name() {
    for to in ["speaker", "chair"] {
        let mut log = Log::new();
        let asked = log.add(event(Kind::Question, "worker", &[to]));
        log.within(asked, event(Kind::Note, "claude", &[]));
        assert_eq!(log.open(), [(asked, who(to))], "not the Speaker by then");
        log.within(asked, own(Kind::Note, &[]));
        assert_eq!(log.open(), []);
    }
    let mut log = Log::new();
    let asked = log.add(event(Kind::Question, "claude", &["chair"]));
    log.within(asked, own(Kind::Note, &[]));
    assert_eq!(log.open(), [(asked, Address::Chair)]);
    log.within(asked, event(Kind::Note, "lead", &[]));
    assert_eq!(log.open(), []);
}

#[test]
fn what_is_only_news_inside_a_thread_waits_for_nobody() {
    let mut log = Log::new();
    let root = log.add(event(Kind::Request, "alice", &["worker"]));
    for kind in [Kind::Note, Kind::Answer, Kind::Chat, Kind::Decision] {
        log.within(root, event(kind, "worker", &["speaker", "chair", "alice"]));
    }
    // Nor does what somebody asks of themselves, or of an agent, which has a task.
    log.within(root, event(Kind::Question, "lead", &["chair"]));
    log.within(root, event(Kind::Question, "speaker", &["speaker"]));
    log.within(root, own(Kind::Question, &["speaker"]));
    log.within(root, event(Kind::Question, "alice", &["alice", "other"]));
    assert_eq!(log.open(), []);
}

/// A person is asked by a question or a request. A note is only news.
#[test]
fn what_opens_a_thread_waits_for_the_person_that_it_asks() {
    let mut log = Log::new();
    log.add(event(Kind::Note, "worker", &["alice"]));
    let [asked, answered, wanted] = [Kind::Question, Kind::Question, Kind::Request]
        .map(|kind| log.add(event(kind, "worker", &["alice"])));
    let alice = |root| (root, who("alice"));
    assert_eq!(log.open(), [asked, answered, wanted].map(alice));
    log.within(asked, event(Kind::Note, "speaker", &[]));
    log.within(answered, event(Kind::Answer, "speaker", &["worker"]));
    assert_eq!(log.open(), [asked, wanted].map(alice));
    log.within(wanted, event(Kind::Answer, "alice", &[]));
    assert_eq!(log.open(), [alice(asked)]);
}

/// Of several questions in one thread the first says since when somebody is
/// waited for.
#[test]
fn a_thread_names_the_first_that_each_was_asked() {
    let mut log = Log::new();
    let root = log.add(event(Kind::Question, "worker", &["speaker"]));
    let mut ask = |to: &[&str]| log.within(root, event(Kind::Question, "worker", to));
    let first = ask(&["chair"]);
    let both = ask(&["chair", "alice"]);
    let later = ask(&["speaker", "alice"]);
    let expected = [
        (root, Address::Speaker),
        (first, Address::Chair),
        (both, who("alice")),
        (later, Address::Speaker),
    ];
    assert_eq!(log.open(), expected);
    // Without a point in time to count from, what an office was asked does not.
    let before = |from| Log::listed(log.0.open(from));
    let persons = [(root, Address::Speaker), (both, who("alice"))];
    assert_eq!(before(None), persons);
    assert_eq!(
        before(Some(Utc::now() + chrono::Duration::hours(1))),
        persons
    );
    // The next one takes its place.
    let seen = event(Kind::Note, "lead", &[]).with_meta(meta::SEEN, json!(first));
    log.within(root, seen);
    let expected = [
        (root, Address::Speaker),
        (both, Address::Chair),
        (both, who("alice")),
        (later, Address::Speaker),
    ];
    assert_eq!(log.open(), expected);
}

fn report(about: &str, to: &[&str]) -> NewEvent {
    let payload = WatchdogPayload {
        root: Seq(2),
        recipient: who(about).to_string(),
        phase: WatchdogPhase::SilentRequest,
        age_secs: 1800,
    };
    event(Kind::Note, "committee", to).with_meta(meta::WATCHDOG, payload.value())
}

/// A report that somebody did not act is for the highest office that it names.
#[test]
fn a_report_waits_for_whoever_can_act_instead() {
    for (about, to, on) in [
        ("worker", &["chair", "alice"][..], Some(Address::Chair)),
        ("worker", &["chair", "speaker"], Some(Address::Speaker)),
        ("chair", &["chair", "speaker"], Some(Address::Speaker)),
        ("chair", &["chair"], None),
        ("worker", &["alice"], None),
        // Nobody could act in their place.
        ("speaker", &["chair", "speaker", "alice"], None),
        ("alice", &["chair", "speaker", "alice"], None),
    ] {
        let mut log = Log::new();
        let root = log.add(event(Kind::Request, "alice", &["worker"]));
        let reported = log.within(root, report(about, to));
        let expected: Vec<_> = on.into_iter().map(|on| (reported, on)).collect();
        assert_eq!(log.open(), expected, "{about}: {to:?}");
    }
}

#[test]
fn a_report_is_over_once_somebody_acts() {
    let covers = |who: &str| {
        let mut event = event(Kind::Answer, "other", &["alice"]);
        event.on_behalf_of = Some(who.parse().unwrap());
        event
    };
    let assigns = status("alice", StatusState::Processing);
    let assigns = assigns.with_meta(meta::THREAD_ASSIGNEE, json!("senator::other"));
    let note = |from: &str| event(Kind::Note, from, &[]);
    for (then, worker, chair) in [
        (note("worker"), true, false),
        (note("lead"), true, true),
        (note("speaker"), true, true),
        (note("other"), false, false),
        (note("alice"), false, false),
        (covers("senator::worker"), true, false),
        (covers("senator::next"), false, false),
        (assigns, true, true),
        (status("other", StatusState::Archived), true, true),
    ] {
        let about = |who, to: &[&str]| Log::ends(&report(who, to), then.clone());
        assert_eq!(about("worker", &["chair"]), worker, "{then:?}");
        assert_eq!(about("chair", &["speaker"]), chair, "{then:?}");
    }
}

/// Only a note that opens a thread says that a Speaker is away. A report inside one
/// is about who did not act there, the Speaker too.
#[test]
fn the_last_note_on_an_absent_speaker_is_kept() {
    let mut log = Log::new();
    let told = |log: &Log| log.0.told_away().map(|(away, _)| away.clone());
    let root = log.add(event(Kind::Question, "worker", &["speaker"]));
    log.within(root, report("claude", &["alice"]));
    assert_eq!(told(&log), None);
    for speaker in ["claude", "next"] {
        log.add(report(speaker, &["alice"]));
        assert_eq!(told(&log), Some(who(speaker)));
        log.within(root, report("worker", &["alice"]));
        assert_eq!(told(&log), Some(who(speaker)));
    }
}

/// Nobody can tell from the log that somebody attended to a terminal.
#[test]
fn only_its_archive_ends_the_prompt_of_a_terminal() {
    for to in ["chair", "speaker", "alice"] {
        let mut log = Log::new();
        let root = log.add(event(Kind::Request, "alice", &["worker"]));
        let prompt = event(Kind::Question, "worker", &[to]);
        let prompt = prompt.with_meta(meta::HOSTED_APPROVAL, json!(true));
        let alone = log.add(prompt.clone());
        let wait = json!({"thread": root, "label": "Bash"});
        let inside = log.within(root, prompt.with_meta(meta::APPROVAL_WAIT, wait));
        let open = [alone, inside].map(|at| (at, who(to)));
        assert_eq!(Log::listed(log.0.open(None)), open, "{to}");
        for from in ["lead", "speaker", "alice", "worker"] {
            for at in [root, alone, inside] {
                log.within(at, event(Kind::Answer, from, &["worker"]));
            }
        }
        log.within(root, status("worker", StatusState::Archived));
        assert_eq!(log.open(), open, "{to}");
        log.within(alone, status("worker", StatusState::Archived));
        log.within(inside, status("worker", StatusState::Archived));
        assert_eq!(log.open(), []);
    }
}
