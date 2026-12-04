use crate::protocol::{Change, Edge, JoinCut, JoinPlan, RepairCut, State};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    net::SocketAddr,
    path::Path,
    time::Duration,
};

#[derive(Clone)]
pub struct Settings {
    pub rpc: Duration,
    pub callback_wait: Duration,
    pub attempts: usize,
    pub read_hops: usize,
    pub utd_spread: usize,
    pub utd_notify_limit: usize,
    pub read_fallback: usize,
}

#[derive(Clone)]
pub struct Node {
    pub addr: SocketAddr,
    pub(crate) priority: i64,
    pub parent: Option<String>,
    pub children: Vec<String>,
    pub siblings: Vec<String>,
    pub descendants: usize,
    pub(crate) generation: usize,
    pub(crate) base: State,
}

pub(crate) const MAX_NODES: usize = 128;

#[derive(Clone)]
pub struct Topology {
    pub nodes: BTreeMap<String, Node>,
    pub root: String,
    pub leaves: Vec<String>,
    pub settings: Settings,
    pub(crate) fanout: usize,
    pub(crate) split_lineage: Option<String>,
    changes: Vec<Change>,
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Options {
    fanout: usize,
    nodes: Vec<NodeConfig>,
    rpc_timeout_ms: u64,
    callback_wait_ms: u64,
    attempts: usize,
    read_hops: usize,
    utd_spread: usize,
    utd_notify_limit: usize,
    read_fallback: usize,
    split_lineage: Option<String>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            fanout: 2,
            nodes: Vec::new(),
            rpc_timeout_ms: 250,
            callback_wait_ms: 500,
            attempts: 3,
            read_hops: 8,
            utd_spread: 2,
            utd_notify_limit: 8,
            read_fallback: 2,
            split_lineage: None,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NodeConfig {
    id: String,
    addr: SocketAddr,
    #[serde(default)]
    priority: i64,
    #[serde(default, deserialize_with = "parent_field")]
    parent: Option<Option<String>>,
}

fn parent_field<'de, D: serde::Deserializer<'de>>(
    de: D,
) -> Result<Option<Option<String>>, D::Error> {
    Option::<String>::deserialize(de).map(Some)
}

pub fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

pub fn valid_endpoint(addr: SocketAddr) -> bool {
    addr.port() != 0 && !addr.ip().is_unspecified() && !addr.ip().is_multicast()
}

impl Topology {
    pub fn load(path: impl AsRef<Path>) -> Result<Self, String> {
        let data = fs::read(path).map_err(|e| e.to_string())?;
        let mut options: Options = serde_json::from_slice(&data).map_err(|e| e.to_string())?;
        if !(1..=MAX_NODES).contains(&options.nodes.len())
            || !(1..=MAX_NODES).contains(&options.fanout)
        {
            return Err("expected 1–128 nodes and fanout 1–128".into());
        }
        if !(1..=10_000).contains(&options.rpc_timeout_ms)
            || !(1..=30_000).contains(&options.callback_wait_ms)
            || !(1..=10).contains(&options.attempts)
            || !(1..=32).contains(&options.read_hops)
            || options.utd_spread > 128
            || options.read_fallback > 128
            || !(1..=128).contains(&options.utd_notify_limit)
        {
            return Err("timing or peer settings out of range".into());
        }
        let explicit = options.nodes.iter().any(|n| n.parent.is_some());
        if explicit && options.nodes.iter().any(|n| n.parent.is_none()) {
            return Err("explicit layout requires a parent field on every node".into());
        }
        options
            .nodes
            .sort_by(|a, b| b.priority.cmp(&a.priority).then(a.id.cmp(&b.id)));
        let mut nodes = BTreeMap::new();
        let mut addresses = BTreeSet::new();
        for (index, node) in options.nodes.iter().enumerate() {
            let parent = if explicit {
                node.parent.clone().flatten()
            } else {
                index
                    .checked_sub(1)
                    .map(|i| options.nodes[i / options.fanout].id.clone())
            };
            if !valid_id(&node.id)
                || !valid_endpoint(node.addr)
                || !addresses.insert(node.addr)
                || nodes
                    .insert(
                        node.id.clone(),
                        Node {
                            addr: node.addr,
                            priority: node.priority,
                            parent,
                            children: Vec::new(),
                            siblings: Vec::new(),
                            descendants: 0,
                            generation: 0,
                            base: 0,
                        },
                    )
                    .is_some()
            {
                return Err(format!("invalid or duplicate node id/address: {}", node.id));
            }
        }
        let mut roots = nodes.iter().filter(|(_, node)| node.parent.is_none());
        let root = roots
            .next()
            .map(|(id, _)| id.clone())
            .ok_or("missing root")?;
        if roots.next().is_some() {
            return Err("expected exactly one root".into());
        }
        for id in nodes.keys().cloned().collect::<Vec<_>>() {
            let mut next = nodes[&id].parent.clone();
            if let Some(parent) = &next {
                nodes
                    .get_mut(parent)
                    .ok_or("unknown parent")?
                    .children
                    .push(id.clone());
            }
            let mut depth = 0;
            while let Some(ancestor) = next {
                depth += 1;
                if depth >= options.nodes.len() {
                    return Err("cyclic topology".into());
                }
                let node = nodes.get_mut(&ancestor).ok_or("unknown parent")?;
                node.descendants += 1;
                next = node.parent.clone();
            }
        }
        for id in nodes.keys().cloned().collect::<Vec<_>>() {
            let siblings = nodes[&id]
                .parent
                .as_ref()
                .map(|p| {
                    nodes[p]
                        .children
                        .iter()
                        .filter(|child| *child != &id)
                        .cloned()
                        .collect()
                })
                .unwrap_or_default();
            nodes.get_mut(&id).unwrap().siblings = siblings;
        }
        let leaves = nodes
            .iter()
            .filter(|(_, n)| n.children.is_empty())
            .map(|(id, _)| id.clone())
            .collect();
        Ok(Self {
            nodes,
            root,
            leaves,
            fanout: options.fanout,
            split_lineage: options.split_lineage,
            changes: Vec::new(),
            settings: Settings {
                rpc: Duration::from_millis(options.rpc_timeout_ms),
                callback_wait: Duration::from_millis(options.callback_wait_ms),
                attempts: options.attempts,
                read_hops: options.read_hops,
                utd_spread: options.utd_spread,
                utd_notify_limit: options.utd_notify_limit,
                read_fallback: options.read_fallback,
            },
        })
    }

    pub(crate) fn changes(&self) -> &[Change] {
        &self.changes
    }

    pub fn split_enabled(&self) -> bool {
        self.split_lineage.is_some()
    }

    pub(crate) fn version(&self) -> usize {
        self.changes.len()
    }

    pub(crate) fn join_path(&self) -> Vec<String> {
        let mut id = &self.root;
        let mut path = vec![id.clone()];
        while self.nodes[id].children.len() >= self.fanout {
            id = self.nodes[id]
                .children
                .iter()
                .min_by_key(|child| (self.nodes[*child].descendants, *child))
                .unwrap();
            path.push(id.clone());
        }
        path
    }

    pub(crate) fn plan_join(&self, id: String, addr: SocketAddr) -> Result<JoinPlan, &'static str> {
        if !valid_id(&id) || !valid_endpoint(addr) {
            return Err("invalid_join_endpoint");
        }
        if self.nodes.contains_key(&id) || self.nodes.values().any(|node| node.addr == addr) {
            return Err("join_identity_conflict");
        }
        if self.nodes.len() == MAX_NODES {
            return Err("membership_full");
        }
        Ok(JoinPlan {
            version: self.version() + 1,
            parent: self.join_path().pop().unwrap(),
            id,
            addr,
        })
    }

    pub(crate) fn with_join(&self, cut: &JoinCut) -> Result<Self, &'static str> {
        let plan = &cut.plan;
        if self.plan_join(plan.id.clone(), plan.addr)? != *plan {
            return Err("invalid_join_version_or_placement");
        }
        let mut next = self.clone();
        next.nodes.insert(
            plan.id.clone(),
            Node {
                addr: plan.addr,
                priority: 0,
                parent: Some(plan.parent.clone()),
                children: Vec::new(),
                siblings: Vec::new(),
                descendants: 0,
                generation: plan.version,
                base: cut.applied,
            },
        );
        next.reindex()?;
        next.changes.push(Change::Join(cut.clone()));
        Ok(next)
    }

    pub(crate) fn edge(&self, child: &str) -> Option<Edge> {
        let node = self.nodes.get(child)?;
        Some(Edge {
            parent: node.parent.clone()?,
            child: child.into(),
            generation: node.generation,
        })
    }

    pub(crate) fn accepts(&self, child: &str, parent: &str, generation: usize) -> bool {
        self.nodes.get(child).is_some_and(|node| {
            node.parent.as_deref() == Some(parent) && node.generation == generation
        })
    }

    pub(crate) fn attached(&self, id: &str) -> bool {
        let mut id = id;
        while let Some(node) = self.nodes.get(id) {
            match &node.parent {
                Some(parent) => id = parent,
                None => return id == self.root,
            }
        }
        false
    }

    pub(crate) fn retired(&self, id: &str) -> Option<&Edge> {
        let node = self.nodes.get(id)?;
        if node.parent.is_some() {
            return None;
        }
        self.changes.iter().rev().find_map(|change| match change {
            Change::Repair(cut)
                if cut.broken.child == id && cut.broken.generation == node.generation =>
            {
                Some(&cut.broken)
            }
            _ => None,
        })
    }

    pub(crate) fn ancestors(&self, id: &str) -> Vec<Edge> {
        let mut path = Vec::new();
        let mut id = id.to_owned();
        let mut seen = BTreeSet::from([id.clone()]);
        while let Some(edge) = self.edge(&id).or_else(|| self.retired(&id).cloned()) {
            id = edge.parent.clone();
            if !seen.insert(id.clone()) {
                break;
            }
            path.push(edge);
        }
        path
    }

    pub(crate) fn scope(&self, old: &Edge, savior: &str) -> Option<Edge> {
        let path = self.ancestors(&old.child);
        if path.first() != Some(old) || !self.attached(savior) {
            return None;
        }
        let index = path.iter().position(|edge| edge.parent == savior)?;
        // An intact immediate child is not an orphan report for its own edge.
        if index == 0 && self.retired(&old.child) != Some(old) {
            return None;
        }
        let broken = &path[index];
        if path[..index]
            .iter()
            .any(|edge| self.retired(&edge.child) == Some(edge))
        {
            return None;
        }
        Some(broken.clone())
    }

    pub(crate) fn first_cut(&self, broken: &Edge) -> Option<&RepairCut> {
        self.changes.iter().find_map(|change| match change {
            Change::Repair(cut) if cut.broken == *broken => Some(cut),
            _ => None,
        })
    }

    pub(crate) fn vacancies(&self, id: &str, broken: &Edge) -> usize {
        let occupied = self.nodes[id].children.len();
        let retiring =
            usize::from(id == broken.parent && self.accepts(&broken.child, id, broken.generation));
        self.fanout.saturating_sub(occupied - retiring)
    }

    pub(crate) fn with_leaf_retirement(
        &self,
        version: usize,
        edge: &Edge,
    ) -> Result<Self, &'static str> {
        if version != self.version() + 1
            || !self.attached(&edge.parent)
            || !self.accepts(&edge.child, &edge.parent, edge.generation)
            || !self.nodes[&edge.child].children.is_empty()
        {
            return Err("stale_or_invalid_leaf_retirement");
        }
        let mut next = self.clone();
        next.nodes.get_mut(&edge.child).unwrap().parent = None;
        next.reindex()?;
        next.changes.push(Change::RetireLeaf {
            version,
            edge: edge.clone(),
        });
        Ok(next)
    }

    pub(crate) fn with_repair(&self, cut: &RepairCut) -> Result<Self, &'static str> {
        if cut.version != self.version() + 1 || cut.moves.is_empty() {
            return Err("stale_repair_version");
        }
        let mut next = self.clone();
        if self.first_cut(&cut.broken).is_none() {
            if self.edge(&cut.broken.child).as_ref() != Some(&cut.broken) {
                return Err("stale_broken_edge");
            }
            next.nodes.get_mut(&cut.broken.child).unwrap().parent = None;
        }
        let mut moved = BTreeSet::new();
        for adoption in &cut.moves {
            let old = &adoption.old;
            if !moved.insert(&old.child)
                || self
                    .edge(&old.child)
                    .as_ref()
                    .or_else(|| self.retired(&old.child))
                    != Some(old)
                || !self.nodes.contains_key(&adoption.parent)
            {
                return Err("stale_adoption_edge");
            }
            let node = next.nodes.get_mut(&old.child).unwrap();
            node.parent = Some(adoption.parent.clone());
            node.generation = cut.version;
            node.base = cut.applied;
        }
        next.reindex()?;
        if next.nodes.iter().any(|(id, node)| {
            node.children.len() > self.fanout && node.children.len() > self.nodes[id].children.len()
        }) {
            return Err("fanout_exceeded");
        }
        if !next.attached(&cut.broken.parent) || moved.iter().any(|id| !next.attached(id)) {
            return Err("unattached_repair_plan");
        }
        next.changes.push(Change::Repair(cut.clone()));
        Ok(next)
    }

    fn reindex(&mut self) -> Result<(), &'static str> {
        let ids = self.nodes.keys().cloned().collect::<Vec<_>>();
        for node in self.nodes.values_mut() {
            node.children.clear();
            node.descendants = 0;
        }
        for id in &ids {
            let mut parent = self.nodes[id].parent.clone();
            if let Some(parent) = &parent {
                self.nodes
                    .get_mut(parent)
                    .ok_or("unknown_parent")?
                    .children
                    .push(id.clone());
            }
            let mut depth = 0;
            while let Some(id) = parent {
                depth += 1;
                if depth >= ids.len() {
                    return Err("cyclic_topology");
                }
                let node = self.nodes.get_mut(&id).ok_or("unknown_parent")?;
                node.descendants += 1;
                parent = node.parent.clone();
            }
        }
        for id in &ids {
            let siblings = self.nodes[id].parent.as_ref().map_or_else(Vec::new, |p| {
                self.nodes[p]
                    .children
                    .iter()
                    .filter(|child| *child != id)
                    .cloned()
                    .collect()
            });
            self.nodes.get_mut(id).unwrap().siblings = siblings;
        }
        self.leaves = ids
            .into_iter()
            .filter(|id| self.attached(id) && self.nodes[id].children.is_empty())
            .collect();
        Ok(())
    }

    pub(crate) fn shape(&self, anchor: &str) -> (usize, usize) {
        fn height(view: &Topology, id: &str) -> usize {
            view.nodes[id]
                .children
                .iter()
                .map(|child| 1 + height(view, child))
                .max()
                .unwrap_or(0)
        }
        let children = &self.nodes[anchor].children;
        let heights = children.iter().map(|child| 1 + height(self, child));
        let deepest = heights.clone().max().unwrap_or(0);
        let shallowest = if children.len() < self.fanout {
            0
        } else {
            heights.min().unwrap_or(0)
        };
        (deepest, deepest - shallowest)
    }
}
