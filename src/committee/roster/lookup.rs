//! Read the roster and resolve recipients within its scope.
use super::*;

impl Roster {
    pub fn principals(&self) -> &[Principal] {
        &self.principals
    }

    /// The principals' handles, for a fold that must tell principals from agents.
    pub fn people(&self) -> People {
        People::new(self.principals.iter().map(|s| s.handle.clone()))
    }

    /// Strictly human people (`PrincipalKind::Person`), excluding `Team` and
    /// `Service` principals, for human-only authorization folds.
    pub fn human_people(&self) -> People {
        People::new(
            self.principals
                .iter()
                .filter(|p| p.kind.is_person())
                .map(|p| p.handle.clone()),
        )
    }

    /// What the principals are called, where that is not their handle
    /// ([`Principal::display_name`]).
    pub fn person_names(&self) -> PersonNames {
        PersonNames::new(self.principals.iter().filter_map(|p| {
            p.display_name()
                .map(|name| (p.handle.clone(), name.to_owned()))
        }))
    }

    /// The agents seated in this Senate, in the order seated.
    pub fn agents(&self) -> Vec<SenatorName> {
        self.agents.iter().map(|a| a.name.clone()).collect()
    }

    /// The senators, people first, whose name starts with `written` or
    /// contains it, ignoring case: what an unknown name was probably meant
    /// to be. At most `limit`, those starting with it first.
    pub fn named_like(&self, written: &str, limit: usize) -> Vec<SenatorName> {
        let written = written.to_lowercase();
        if written.is_empty() {
            return Vec::new();
        }
        let names: Vec<SenatorName> = self
            .principals
            .iter()
            .map(Principal::path)
            .chain(self.agents())
            .collect();
        let starts = names
            .iter()
            .filter(|n| n.as_str().to_lowercase().starts_with(&written));
        let contains = names.iter().filter(|n| {
            let n = n.as_str().to_lowercase();
            !n.starts_with(&written) && n.contains(&written)
        });
        starts.chain(contains).take(limit).cloned().collect()
    }

    /// The agents seated in this Senate, with who answers for each.
    pub fn seated(&self) -> &[SeatedAgent] {
        &self.agents
    }

    /// The person who answers for `agent`, when it is seated and someone
    /// does.
    pub fn owner_of(&self, agent: &SenatorName) -> Option<&Name> {
        self.agents
            .iter()
            .find(|a| &a.name == agent)
            .and_then(|a| a.owner.as_ref())
    }

    pub fn principal(&self, handle: &Name) -> Option<&Principal> {
        self.principals.iter().find(|s| &s.handle == handle)
    }

    /// Fail-closed check whether `person` may read `committee`:
    /// `false` if unknown, or if `principal.committees` is set and excludes `committee`.
    pub fn can_read_committee(&self, person: &Name, committee: &crate::CommitteeId) -> bool {
        let Some(principal) = self.principal(person) else {
            return false;
        };
        principal
            .committees
            .as_ref()
            .is_none_or(|allowed| allowed.contains(committee))
    }

    /// The only person listed, when there is exactly one: whom a message
    /// for "whichever agent" reaches when there is no agent.
    pub fn only_person(&self) -> Option<&Principal> {
        match self.principals.as_slice() {
            [only] => Some(only),
            _ => None,
        }
    }

    /// Whether `senator` is a listed principal (`person`, `team`, or `service`)
    /// here. Kept under its historical name for non-agent address checks; use
    /// [`Roster::is_human_person`] where human-only confirmation authority is
    /// required.
    pub fn is_person(&self, senator: &SenatorName) -> bool {
        self.principal(senator.name()).is_some()
    }

    /// Whether `senator` is a listed principal (`person`, `team`, or `service`).
    pub fn is_principal(&self, senator: &SenatorName) -> bool {
        self.principal(senator.name()).is_some()
    }

    /// Whether `senator` is a human person (`PrincipalKind::Person`), never a
    /// `Team`, `Service`, or agent.
    pub fn is_human_person(&self, senator: &SenatorName) -> bool {
        self.principal(senator.name())
            .is_some_and(|p| p.kind.is_person())
    }

    /// Whether `senator` is an agent seated here.
    pub fn is_agent(&self, senator: &SenatorName) -> bool {
        self.agents.iter().any(|a| &a.name == senator)
    }

    /// Whether `address` names a person here.
    pub fn is_person_address(&self, address: &Address) -> bool {
        address.as_senator().is_some_and(|s| self.is_person(s))
    }

    /// Whether `address` names a human person (`PrincipalKind::Person`) here,
    /// excluding `Team`, `Service`, agents, and guests.
    pub fn is_human_person_address(&self, address: &Address) -> bool {
        address
            .as_senator()
            .is_some_and(|s| self.is_human_person(s))
    }

    /// Whether `address` names an agent: a senator that is not a person
    /// here. An agent not seated yet counts: a name that is not a person's
    /// is an agent's.
    pub fn is_agent_address(&self, address: &Address) -> bool {
        address.as_senator().is_some_and(|s| !self.is_person(s))
    }

    /// The person behind an account on an outside platform.
    pub fn by_account(&self, platform: &str, id: &str) -> Option<&Principal> {
        self.principals.iter().find(|s| {
            s.accounts
                .iter()
                .any(|a| a.platform == platform && a.id == id)
        })
    }

    /// A person by handle or any of their names.
    pub fn resolve(&self, name: &str) -> Option<&Principal> {
        let lower = name.trim().trim_start_matches('@').to_lowercase();
        self.principals.iter().find(|s| {
            s.handle.as_str() == lower || s.names.iter().any(|n| n.trim().to_lowercase() == lower)
        })
    }

    /// Whether `senator` can be addressed in this Senate: a listed person,
    /// or an agent seated here.
    pub fn knows(&self, senator: &SenatorName) -> bool {
        self.is_person(senator) || self.is_agent(senator)
    }

    /// The agents `owner` answers for, in roster order.
    pub fn agents_of(&self, owner: &Name) -> Vec<&SenatorName> {
        self.agents
            .iter()
            .filter(|a| a.owner.as_ref() == Some(owner))
            .map(|a| &a.name)
            .collect()
    }

    /// Who "whichever agent" means among `candidates` (the agents on the
    /// committee), when the sender did not say which.
    pub fn any_agent_among(&self, candidates: &[SenatorName]) -> AgentOf {
        match candidates {
            [] => AgentOf::None(self.only_person().map(Principal::path)),
            [one] => AgentOf::One(one.clone()),
            several => AgentOf::Several(several.to_vec()),
        }
    }

    /// Turn an address a sender wrote into one that can be stored,
    /// `candidates` being the agents on the committee.
    ///
    /// Only `senator::*` changes: one agent, it; none, the only person
    /// (refused when there are several, [`ResolveError::NoAgent`]);
    /// several, [`ResolveError::Ambiguous`] carrying the candidates. Every
    /// other address is returned as it is; whether a named senator sits
    /// here is [`Roster::knows`]'s question, not this one's.
    pub fn resolve_address_among(
        &self,
        address: &Address,
        candidates: &[SenatorName],
    ) -> Result<Address, ResolveError> {
        if !address.is_wildcard() {
            return Ok(address.clone());
        }
        match self.any_agent_among(candidates) {
            AgentOf::One(agent) => Ok(Address::Senator(agent)),
            AgentOf::None(Some(person)) => Ok(Address::Senator(person)),
            AgentOf::None(None) => Err(ResolveError::NoAgent),
            AgentOf::Several(candidates) => Err(ResolveError::Ambiguous { candidates }),
        }
    }

    /// [`Roster::resolve_address_among`] every agent seated here.
    pub fn resolve_address(&self, address: &Address) -> Result<Address, ResolveError> {
        self.resolve_address_among(address, &self.agents())
    }

    /// [`Roster::resolve_address_among`] over an event's `to`, in order,
    /// dropping an address that resolution made a repeat of an earlier one.
    pub fn resolve_recipients_among(
        &self,
        to: &[Address],
        candidates: &[SenatorName],
    ) -> Result<Vec<Address>, ResolveError> {
        let mut out = Vec::with_capacity(to.len());
        for address in to {
            let resolved = self.resolve_address_among(address, candidates)?;
            if !out.contains(&resolved) {
                out.push(resolved);
            }
        }
        Ok(out)
    }

    /// [`Roster::resolve_recipients_among`] every agent seated here.
    pub fn resolve_recipients(&self, to: &[Address]) -> Result<Vec<Address>, ResolveError> {
        self.resolve_recipients_among(to, &self.agents())
    }

    /// A person's agents are reachable while any one of them is present.
    pub fn delegation_presence(
        &self,
        owner: &Name,
        is_present: impl Fn(&SenatorName) -> bool,
    ) -> DelegationPresence {
        let agents = self.agents_of(owner);
        if agents.is_empty() {
            DelegationPresence::NoAgents
        } else if agents.into_iter().any(is_present) {
            DelegationPresence::Present
        } else {
            DelegationPresence::Absent
        }
    }
}
