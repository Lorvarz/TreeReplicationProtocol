use crate::{
    protocol::State,
    topology::{Settings, Topology, valid_id},
};
use digest::{Digest, commitment};
use history::{Coverage, Image, MAX_PROOFS, MAX_ROWS};
use serde::{Deserialize, Serialize};
use std::{cmp::Reverse, collections::BTreeSet, net::SocketAddr, time::Duration};

pub(crate) mod client;
mod control;
mod digest;
mod history;
mod server;
mod transport;

pub use server::run;

type Id = u8;
type View = Digest;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Scope {
    view: View,
    revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Graph(Vec<(Id, Option<Id>)>);

impl Graph {
    fn root(&self) -> Id {
        self.0.iter().find(|(_, p)| p.is_none()).unwrap().0
    }
    fn parent(&self, id: Id) -> Option<Id> {
        self.0.iter().find(|(n, _)| *n == id).and_then(|(_, p)| *p)
    }
    fn contains(&self, id: Id) -> bool {
        self.0.iter().any(|(n, _)| *n == id)
    }
    fn members(&self) -> impl Iterator<Item = Id> + '_ {
        self.0.iter().map(|(n, _)| *n)
    }
    fn children(&self, id: Id) -> impl Iterator<Item = Id> + '_ {
        self.0
            .iter()
            .filter(move |(_, p)| *p == Some(id))
            .map(|(n, _)| *n)
    }
    fn leaves(&self) -> impl Iterator<Item = Id> + '_ {
        self.members()
            .filter(|&n| self.children(n).next().is_none())
    }
    fn subtree(&self, head: Id) -> BTreeSet<Id> {
        let mut nodes = BTreeSet::new();
        let mut work = vec![head];
        while let Some(id) = work.pop() {
            if nodes.insert(id) {
                work.extend(self.children(id));
            }
        }
        nodes
    }
    fn checked(&self, directory: &Directory) -> bool {
        if self.0.is_empty()
            || self.0.len() > directory.nodes.len()
            || self.0.windows(2).any(|w| w[0].0 >= w[1].0)
            || self.0.iter().filter(|(_, p)| p.is_none()).count() != 1
        {
            return false;
        }
        self.members()
            .all(|id| directory.node(id).is_some() && self.children(id).count() <= directory.fanout)
            && self.subtree(self.root()).len() == self.0.len()
    }
}

#[derive(Serialize)]
struct Node {
    name: String,
    addr: SocketAddr,
    priority: i64,
}

struct Directory {
    nodes: Vec<Node>,
    genesis: Graph,
    fanout: usize,
    config: Digest,
    settings: Settings,
}

impl Directory {
    fn new(topology: &Topology) -> Result<Self, String> {
        let lineage = topology
            .split_lineage
            .as_deref()
            .filter(|s| valid_id(s))
            .ok_or("invalid split_lineage")?;
        let nodes: Vec<_> = topology
            .nodes
            .iter()
            .map(|(id, n)| Node {
                name: id.clone(),
                addr: n.addr,
                priority: n.priority,
            })
            .collect();
        let genesis = Graph(
            topology
                .nodes
                .values()
                .enumerate()
                .map(|(i, n)| {
                    (
                        i as Id,
                        n.parent.as_ref().map(|p| {
                            nodes.binary_search_by(|node| node.name.cmp(p)).unwrap() as Id
                        }),
                    )
                })
                .collect(),
        );
        let fanout = topology.fanout;
        let s = &topology.settings;
        let settings = (
            s.rpc.as_millis(),
            s.callback_wait.as_millis(),
            s.attempts,
            s.read_hops,
            s.utd_spread,
            s.utd_notify_limit,
            s.read_fallback,
        );
        let config = commitment(
            "genesis manifest",
            &(
                lineage,
                &nodes,
                &genesis,
                fanout,
                settings,
                MAX_ROWS,
                MAX_PROOFS,
                transport::MAX_BODY,
            ),
        );
        let dir = Self {
            nodes,
            genesis,
            fanout,
            config,
            settings: s.clone(),
        };
        dir.genesis
            .checked(&dir)
            .then_some(dir)
            .ok_or_else(|| "split mode requires all bootstrap edges within fanout".into())
    }

    fn node(&self, id: Id) -> Option<&Node> {
        self.nodes.get(id as usize)
    }
    fn id(&self, name: &str) -> Option<Id> {
        self.nodes
            .iter()
            .position(|n| n.name == name)
            .map(|p| p as Id)
    }
    fn ids(&self) -> impl Iterator<Item = Id> + '_ {
        (0..self.nodes.len()).map(|i| i as Id)
    }
    fn priority(&self, id: Id) -> (Reverse<i64>, Id) {
        (Reverse(self.nodes[id as usize].priority), id)
    }
    fn heap(&self, root: Id, members: &BTreeSet<Id>) -> Graph {
        let mut order: Vec<_> = members.iter().copied().filter(|n| *n != root).collect();
        order.sort_by_key(|&n| self.priority(n));
        order.insert(0, root);
        let mut edges: Vec<_> = order
            .iter()
            .enumerate()
            .map(|(i, &id)| (id, i.checked_sub(1).map(|p| order[p / self.fanout])))
            .collect();
        edges.sort_unstable();
        Graph(edges)
    }
    fn probe_limit(&self) -> Duration {
        self.settings.rpc * 4
    }
    fn path_limit(&self) -> Duration {
        self.probe_limit() * 4
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Head {
    scope: Scope,
    generation: u64,
    installed: Graph,
    graph: Graph,
    anchor: (State, Digest),
    coverage: Coverage,
    exact_predecessor: Option<View>,
}

impl Head {
    fn genesis(dir: &Directory, manifest: Digest) -> Self {
        Self {
            scope: Scope {
                view: commitment("genesis authority", &manifest),
                revision: 0,
            },
            generation: 0,
            installed: dir.genesis.clone(),
            graph: dir.genesis.clone(),
            anchor: (0, Image(Vec::new()).id()),
            coverage: Vec::new(),
            exact_predecessor: None,
        }
    }
    fn root(&self) -> Id {
        self.installed.root()
    }
    fn checked(&self, dir: &Directory) -> bool {
        self.installed.checked(dir)
            && self.graph.checked(dir)
            && self.root() == self.graph.root()
            && self
                .graph
                .0
                .iter()
                .all(|edge| self.installed.0.contains(edge))
            && self.anchor.0 <= MAX_ROWS
            && self.coverage.len() <= MAX_PROOFS
            && self.coverage.windows(2).all(|p| p[0].0 < p[1].0)
            && self.coverage.iter().all(|(v, p)| {
                *v != self.scope.view
                    && p.through <= self.anchor.0
                    && p.retired.is_none_or(|u| u == p.through)
            })
    }
    fn voters(&self) -> BTreeSet<Id> {
        self.installed.children(self.root()).collect()
    }
    fn covers(&self, view: View, floor: State) -> bool {
        self.scope.view == view
            || self
                .coverage
                .iter()
                .any(|(v, p)| *v == view && p.through >= floor)
    }
    fn majority(&self) -> usize {
        self.voters().len() / 2 + 1
    }
    fn prune(&self, released: &BTreeSet<Id>) -> Option<Self> {
        if self.scope.revision != 0
            || released.contains(&self.root())
            || !released.iter().all(|n| self.graph.contains(*n))
        {
            return None;
        }
        let mut result = self.clone();
        result.scope.revision = 1;
        result.graph.0.retain(|(id, _)| !released.contains(id));
        Some(result)
    }
}
