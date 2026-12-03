use super::{
    Directory, Graph, Head, Id, Scope, View,
    digest::{Digest, commitment},
    history::{Covered, Evidence, Image, cover},
    transport::Birth,
};
use crate::protocol::{Entry, Key, State};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(super) struct Ballot(pub u64, pub Id);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Election {
    pub old: Head,
    pub qualified: Vec<(Id, Vec<(Id, State, Digest)>)>,
    pub graph: Graph,
}

impl Election {
    pub fn checked(&self, dir: &Directory) -> bool {
        if !self.old.checked(dir)
            || self.old.scope.revision != 0
            || self.qualified.len() < self.old.majority()
            || self.qualified.windows(2).any(|w| w[0].0 >= w[1].0)
            || !self.graph.checked(dir)
        {
            return false;
        }
        let voters = self.old.voters();
        let mut all = BTreeSet::new();
        for (id, evidence) in &self.qualified {
            if !voters.contains(id)
                || !evidence
                    .iter()
                    .map(|(n, _, _)| *n)
                    .eq(self.old.graph.subtree(*id))
                || evidence
                    .iter()
                    .any(|(_, u, _)| *u < self.old.anchor.0 || *u > super::MAX_ROWS)
            {
                return false;
            }
            all.extend(evidence.iter().map(|(n, _, _)| *n));
        }
        let winner = self
            .qualified
            .iter()
            .map(|r| r.0)
            .min_by_key(|&n| dir.priority(n))
            .unwrap();
        self.graph == dir.heap(winner, &all)
    }
    pub fn view(&self) -> View {
        commitment("elected authority", self)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Promise {
    pub voter: Id,
    pub ballot: Ballot,
    pub accepted: Option<(Ballot, Digest)>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Certificate {
    pub value: Election,
    pub ballot: Ballot,
    pub accepted: Vec<Id>,
}

impl Certificate {
    pub fn checked(&self, dir: &Directory) -> bool {
        if !self.value.checked(dir) {
            return false;
        }
        let voters = self.value.old.voters();
        self.ballot.0 > 0
            && voters.contains(&self.ballot.1)
            && self.accepted.len() >= self.value.old.majority()
            && self.accepted.windows(2).all(|w| w[0] < w[1])
            && self.accepted.iter().all(|n| voters.contains(n))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Pair {
    pub a: Head,
    pub b: Head,
    pub attempt: u64,
    pub graph: Graph,
}

impl Pair {
    pub fn checked(&self, dir: &Directory) -> bool {
        if !self.a.checked(dir)
            || !self.b.checked(dir)
            || !self.graph.checked(dir)
            || self.attempt == 0
            || self.a.root() >= self.b.root()
            || self.a.scope.view == self.b.scope.view
            || self.a.graph.members().any(|n| self.b.graph.contains(n))
        {
            return false;
        }
        let root = [self.a.root(), self.b.root()]
            .into_iter()
            .min_by_key(|&n| dir.priority(n))
            .unwrap();
        self.graph
            == dir.heap(
                root,
                &self
                    .a
                    .graph
                    .members()
                    .chain(self.b.graph.members())
                    .collect(),
            )
    }
    pub fn view(&self) -> View {
        commitment("merged authority", self)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Plan {
    Election(Certificate),
    Pair(Pair),
}

impl Plan {
    pub fn view(&self) -> View {
        match self {
            Self::Election(c) => c.value.view(),
            Self::Pair(p) => p.view(),
        }
    }
    pub fn graph(&self) -> &Graph {
        match self {
            Self::Election(c) => &c.value.graph,
            Self::Pair(p) => &p.graph,
        }
    }
    pub fn coordinator(&self) -> Id {
        match self {
            Self::Election(c) => c.value.graph.root(),
            Self::Pair(p) => p.a.root(),
        }
    }
    pub fn checked(&self, dir: &Directory) -> bool {
        match self {
            Self::Election(c) => c.checked(dir),
            Self::Pair(p) => p.checked(dir),
        }
    }
    pub fn source(&self, id: Id) -> Option<&Head> {
        if !self.graph().contains(id) {
            return None;
        }
        Some(match self {
            Self::Election(c) => &c.value.old,
            Self::Pair(p) if p.a.graph.contains(id) => &p.a,
            Self::Pair(p) => &p.b,
        })
    }
    pub fn same(&self, other: &Self) -> bool {
        self.view() == other.view()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Decision {
    pub target: Head,
    pub cuts: Vec<(Scope, State, Digest)>,
    pub evidence: Vec<(Id, Digest)>,
    pub prefix: State,
    pub base: Id,
    pub scores: (u128, u128),
}

impl Decision {
    pub fn id(&self) -> Digest {
        commitment("cutover decision", self)
    }

    pub fn checked(&self, dir: &Directory, plan: &Plan) -> bool {
        if !plan.checked(dir)
            || !self.target.checked(dir)
            || self.target.scope
                != (Scope {
                    view: plan.view(),
                    revision: 0,
                })
            || &self.target.installed != plan.graph()
            || &self.target.graph != plan.graph()
            || !self.evidence.iter().map(|r| r.0).eq(plan.graph().members())
        {
            return false;
        }
        match (plan, self.cuts.as_slice()) {
            (Plan::Election(cert), [(scope, p, image)]) => {
                let old = &cert.value.old;
                *scope == old.scope
                    && *p >= old.anchor.0
                    && *p == self.prefix
                    && self.target.anchor == (*p, *image)
                    && self.base == plan.coordinator()
                    && self.scores == (0, 0)
                    && self.target.exact_predecessor == Some(scope.view)
                    && old.generation.checked_add(1) == Some(self.target.generation)
                    && cover(
                        old.coverage.clone(),
                        [(
                            scope.view,
                            Covered {
                                through: *p,
                                retired: None,
                            },
                        )],
                    ) == Some(self.target.coverage.clone())
            }
            (Plan::Pair(pair), [(left, a, _), (right, b, _)]) => {
                if *left != pair.a.scope
                    || *right != pair.b.scope
                    || *a < pair.a.anchor.0
                    || *b < pair.b.anchor.0
                    || self.prefix > (*a).min(*b)
                    || self.target.anchor.0 < (*a).max(*b)
                    || self.target.anchor.0 > a.saturating_add(*b).saturating_sub(self.prefix)
                    || pair.a.generation.max(pair.b.generation).checked_add(1)
                        != Some(self.target.generation)
                    || self.target.exact_predecessor.is_some()
                {
                    return false;
                }
                let coverage = cover(
                    pair.a.coverage.clone(),
                    pair.b.coverage.iter().copied().chain([
                        (
                            left.view,
                            Covered {
                                through: *a,
                                retired: Some(*a),
                            },
                        ),
                        (
                            right.view,
                            Covered {
                                through: *b,
                                retired: Some(*b),
                            },
                        ),
                    ]),
                );
                self.target.coverage.len() >= 2
                    && coverage == Some(self.target.coverage.clone())
                    && [pair.a.root(), pair.b.root()].contains(&self.base)
            }
            _ => false,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Publication {
    pub plan: Plan,
    pub decision: Decision,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Discovery {
    pub head: Head,
    pub manifest: Digest,
    pub boots: Vec<Birth>,
    pub publication: Option<Box<Publication>>,
    pub residual: Option<Box<(Certificate, Decision)>>,
}

impl Discovery {
    pub fn checked(&self, dir: &Directory, origin: Id, birth: Birth) -> bool {
        if self.boots.len() != dir.nodes.len()
            || self.boots.get(origin as usize) != Some(&birth)
            || self.boots.iter().collect::<BTreeSet<_>>().len() != self.boots.len()
            || self.manifest != commitment("boot enrollment", &(dir.config, &self.boots))
            || !self.head.checked(dir)
            || self.head.root() != origin
        {
            return false;
        }
        let original = match &self.publication {
            Some(p) if p.decision.checked(dir, &p.plan) => p.decision.target.clone(),
            Some(_) => return false,
            None => Head::genesis(dir, self.manifest),
        };
        match self.residual.as_deref() {
            None => self.head == original,
            Some((cert, decision)) => {
                cert.value.old == original
                    && decision.checked(dir, &Plan::Election(cert.clone()))
                    && original
                        .prune(&cert.value.graph.members().collect())
                        .as_ref()
                        == Some(&self.head)
            }
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Proposal {
    pub decision: Decision,
    pub inputs: Vec<Image>,
    pub target: Image,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) enum Request {
    Boot,
    Confirm(Vec<Birth>),
    Genesis(Digest),
    Status,
    Own(Plan),
    Transfer(View),
    Sync(Scope, State),
    Scout(Scope),
    Inspect(Scope),
    Anchor(Scope),
    Prepare(Scope, Ballot),
    AcceptedValue(Scope, Ballot, Digest),
    Accept(Ballot, Election, Vec<Promise>),
    Nominate(Certificate),
    Path(Graph, Id),
    CheckPaths(Graph),
    Reserve(Plan),
    Cancel(Plan),
    Fence(Plan),
    Fenced(View),
    PreSeal(View),
    FrozenAnchor(View),
    Agree(View, Proposal),
    Install(View, Decision, Image),
    Activate(View, Digest),
    ActiveParent(View, Digest),
    Open(View, Digest),
    Release(Certificate, Decision),
    Prune(Certificate, Decision),
    Discover,
    ResultPath(Scope),
    Prove(Scope, View, State, Option<(Key, i64)>),
    Modify(Scope, Key, i64),
    Fetch(Scope, Key, i64, Option<(View, State)>),
    Read(Scope, State, bool, Option<(View, State)>),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) enum Response {
    Error(String),
    Ack,
    Boot,
    Genesis(Vec<Birth>),
    Route(Discovery),
    Transfer(Certificate, Decision),
    Sync(Scope, State, Vec<Entry>),
    Evidence(Evidence),
    Anchor(Image),
    Promise(Promise),
    Value(Election),

    Result(Scope, Entry, i64),
    Read(Scope, State, i64),
}

impl Response {
    pub fn err(code: &str) -> Self {
        Self::Error(code.into())
    }
    pub fn ack(&self) -> bool {
        matches!(self, Self::Ack)
    }
}
