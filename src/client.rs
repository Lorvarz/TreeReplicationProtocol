use crate::{
    cli::{Args, error},
    protocol::{Entry, Event, Key, Read, Reply, Request, State},
    topology::{MAX_NODES, Topology, valid_endpoint, valid_id},
    wire,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
};
use tokio::{
    net::TcpListener,
    task::JoinSet,
    time::{Instant, timeout, timeout_at},
};

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Command {
    Modify {
        seq: u64,
        delta: i64,
    },
    Read {
        #[serde(default)]
        min_state: State,
        #[serde(default)]
        strict: bool,
    },
}

pub struct Session {
    split: Option<crate::split::client::Session>,
    topology: Topology,
    id: String,
    root: SocketAddr,
    leaves: Vec<String>,
    discovered: BTreeMap<String, SocketAddr>,
    retired_leaves: BTreeSet<String>,
    listener: TcpListener,
    callback: SocketAddr,
    floor: State,
    next_read: u64,
    turn: usize,
}

struct ModifyResult {
    leaf: String,
    addr: SocketAddr,
    entry: Entry,
    value: i64,
}

type ModifyOutcome = Result<Option<ModifyResult>, &'static str>;

impl Session {
    pub async fn connect(topology: Topology, args: &Args) -> Result<Self, String> {
        let split = topology
            .split_enabled()
            .then(|| crate::split::client::Session::new(&topology, args))
            .transpose()?;
        let root = match &args.root {
            Some(root) => topology
                .nodes
                .get(root)
                .map(|n| n.addr)
                .or_else(|| root.parse().ok())
                .filter(|a| valid_endpoint(*a))
                .ok_or("unknown root seed or invalid endpoint")?,
            None => topology.nodes[&topology.root].addr,
        };
        let mut leaves = Vec::new();
        for id in &args.leaves {
            if !topology.nodes.contains_key(id) {
                return Err(format!("unknown leaf seed: {id}"));
            }
            if !leaves.contains(id) {
                leaves.push(id.clone());
            }
        }
        if args.callback.ip().is_unspecified() || args.callback.ip().is_multicast() {
            return Err("callback requires a concrete routable address".into());
        }
        let listener = TcpListener::bind(args.callback)
            .await
            .map_err(|e| e.to_string())?;
        let callback = listener.local_addr().map_err(|e| e.to_string())?;
        Ok(Self {
            split,
            topology,
            id: args.id.clone(),
            root,
            leaves,
            discovered: BTreeMap::new(),
            retired_leaves: BTreeSet::new(),
            listener,
            callback,
            floor: 0,
            next_read: 0,
            turn: 0,
        })
    }

    pub fn callback(&self) -> SocketAddr {
        self.callback
    }

    pub async fn execute(&mut self, command: Command) -> Value {
        if let Some(split) = &mut self.split {
            return split.execute(command).await;
        }
        match command {
            Command::Modify { seq, delta } => self.modify(seq, delta).await,
            Command::Read { min_state, strict } => self.read(min_state, strict).await,
        }
    }

    async fn modify(&mut self, seq: u64, delta: i64) -> Value {
        let key = Key {
            client: self.id.clone(),
            seq,
        };
        let request = Request::Modify {
            key: key.clone(),
            delta,
            callback: self.callback,
            hops: MAX_NODES,
        };
        let attempts = self.topology.settings.attempts;
        let mut fallback_turn = self.turn;
        let mut discovery_turn = self.turn;
        self.turn = self.turn.wrapping_add(1);
        for attempt in 0..attempts * 2 {
            let target = if attempt < attempts {
                self.root
            } else {
                self.leaf_endpoint(&mut fallback_turn)
            };
            let outcome = match self.send_modify(target, &request, &key, delta).await {
                Ok(None) => self.fetch_result(&key, delta, &mut discovery_turn).await,
                outcome => outcome,
            };
            match outcome {
                Ok(Some(result)) => {
                    self.cache_leaf(&result.leaf, result.addr);
                    self.root = self.topology.nodes[&self.topology.root].addr;
                    self.floor = self.floor.max(result.entry.state);
                    return modify_json(&self.topology.root, &result);
                }
                Ok(None) => {}
                Err("sequence_conflict") => {
                    return error(
                        "sequence_conflict",
                        "sequence already used with a different delta; use a new sequence for a different command",
                    );
                }
                Err(code) => return error(code, "root cannot assign a state to a new mutation"),
            }
        }
        error(
            "result_timeout",
            "no complete leaf result within the retry budget; the mutation may have taken effect; retry the same sequence and delta",
        )
    }

    async fn send_modify(
        &self,
        target: SocketAddr,
        request: &Request,
        key: &Key,
        delta: i64,
    ) -> ModifyOutcome {
        let hops = if target == self.topology.nodes[&self.topology.root].addr {
            self.topology.nodes.len()
        } else {
            MAX_NODES
        };
        let limit = self.topology.settings.rpc * (hops as u32 + 1);
        let wait = self.topology.settings.callback_wait;
        let callback = self.modify_callback(Instant::now() + limit + wait, key, delta);
        tokio::pin!(callback);
        tokio::select! {
            result = &mut callback => Ok(result),
            reply = wire::rpc::<_, Reply>(target, request, limit) => {
                if let Ok(Reply::Error { code }) = reply {
                    match code.as_str() {
                        "sequence_conflict" => return Err("sequence_conflict"),
                        "state_exhausted" => return Err("state_exhausted"),
                        _ => {}
                    }
                }
                Ok(timeout(wait, &mut callback).await.ok().flatten())
            }
        }
    }

    async fn modify_callback(
        &self,
        deadline: Instant,
        key: &Key,
        delta: i64,
    ) -> Option<ModifyResult> {
        while let Some(event) = self.event_until(deadline).await {
            let Event::ModifyResult {
                root,
                leaf,
                entry,
                value,
            } = event
            else {
                continue;
            };
            if !self.matches_modify(&root, &entry, key, delta) {
                continue;
            }
            let addr = match self.known_leaf(&leaf) {
                Some(addr) => addr,
                None => match self.find_leaf(Some(&leaf), 0).await {
                    Some((_, addr)) => addr,
                    None => continue,
                },
            };
            return Some(ModifyResult {
                leaf,
                addr,
                entry,
                value,
            });
        }
        None
    }

    async fn fetch_result(&mut self, key: &Key, delta: i64, turn: &mut usize) -> ModifyOutcome {
        let request = Request::FetchAppliedResult {
            key: key.clone(),
            delta,
        };
        let limit = self.topology.settings.rpc;
        let mut queries = JoinSet::new();
        let mut tried = BTreeSet::new();
        for id in self.topology.leaves.iter().chain(self.discovered.keys()) {
            let Some(addr) = self.known_leaf(id) else {
                continue;
            };
            if tried.insert(addr) {
                let id = id.clone();
                let request = request.clone();
                queries.spawn(async move {
                    (id, addr, wire::rpc::<_, Reply>(addr, &request, limit).await)
                });
            }
        }
        while let Some(outcome) = queries.join_next().await {
            if let Ok((id, addr, Ok(reply))) = outcome
                && let Some(result) = self.replay_reply(&id, addr, reply, key, delta)?
            {
                return Ok(Some(result));
            }
        }
        let pick = *turn;
        *turn = turn.wrapping_add(1);
        if let Some((id, addr)) = self.find_leaf(None, pick).await
            && !tried.contains(&addr)
        {
            self.cache_leaf(&id, addr);
            if let Ok(reply) = wire::rpc(addr, &request, limit).await {
                return self.replay_reply(&id, addr, reply, key, delta);
            }
        }
        Ok(None)
    }

    fn replay_reply(
        &mut self,
        id: &str,
        addr: SocketAddr,
        reply: Reply,
        key: &Key,
        delta: i64,
    ) -> ModifyOutcome {
        match reply {
            Reply::ModifyResult {
                root,
                leaf,
                entry,
                value,
            } if leaf == id
                && self.known_leaf(&leaf) == Some(addr)
                && self.matches_modify(&root, &entry, key, delta) =>
            {
                Ok(Some(ModifyResult {
                    leaf,
                    addr,
                    entry,
                    value,
                }))
            }
            Reply::NotLeaf { node } if node == id => {
                self.retire_leaf(node, addr);
                Ok(None)
            }
            Reply::Error { code } if code == "sequence_conflict" => Err("sequence_conflict"),
            _ => Ok(None),
        }
    }

    fn matches_modify(&self, root: &str, entry: &Entry, key: &Key, delta: i64) -> bool {
        root == self.topology.root && entry.state != 0 && entry.key == *key && entry.delta == delta
    }

    async fn read(&mut self, min_state: State, strict: bool) -> Value {
        let Some(seq) = self.next_read.checked_add(1) else {
            return error("read_id_exhausted", "restart this session");
        };
        self.next_read = seq;
        let key = Key {
            client: self.id.clone(),
            seq,
        };
        let min_state = min_state.max(self.floor);
        let read = Read {
            key: key.clone(),
            callback: self.callback,
            min_state,
            strict,
        };
        let request = Request::Read { read };
        let mut tried = Vec::new();
        let root = self.topology.nodes[&self.topology.root].addr;
        for _ in 0..self.topology.settings.attempts * 2 {
            let candidates = self
                .leaves
                .iter()
                .filter_map(|id| self.endpoint(id))
                .filter(|addr| !tried.contains(addr))
                .collect::<Vec<_>>();
            let addr = if candidates.is_empty() {
                if tried.contains(&root) {
                    tried.clear();
                }
                root
            } else {
                let addr = candidates[self.turn % candidates.len()];
                self.turn = self.turn.wrapping_add(1);
                addr
            };
            tried.push(addr);
            if let Ok(Reply::NotLeaf { node }) =
                wire::rpc(addr, &request, self.topology.settings.rpc).await
            {
                self.retire_leaf(node, addr);
            }
            let deadline = Instant::now() + self.topology.settings.callback_wait;
            while let Some(event) = self.event_until(deadline).await {
                match event {
                    Event::UpdateLeaf { leaf, key: source } if source.client == self.id => {
                        self.remember_leaf(&leaf).await;
                    }
                    Event::ReadResult {
                        leaf,
                        key: responded,
                        state,
                        value,
                    } if key == responded && state >= min_state => {
                        if self.remember_leaf(&leaf).await {
                            self.floor = self.floor.max(state);
                            return json!({"event":"result","op":"read","state":state,"value":value,"leaf":leaf});
                        }
                    }
                    _ => {}
                }
            }
        }
        error(
            "read_timeout",
            "no leaf answered within the retry budget at the required state",
        )
    }

    async fn event_until(&self, deadline: Instant) -> Option<Event> {
        while Instant::now() < deadline {
            let (mut stream, _) = timeout_at(deadline, self.listener.accept())
                .await
                .ok()?
                .ok()?;
            if let Ok(Ok(event)) = timeout_at(
                deadline,
                wire::recv(&mut stream, self.topology.settings.rpc),
            )
            .await
            {
                return Some(event);
            }
        }
        None
    }

    fn endpoint(&self, id: &str) -> Option<SocketAddr> {
        self.topology
            .nodes
            .get(id)
            .map(|node| node.addr)
            .or_else(|| self.discovered.get(id).copied())
    }

    fn known_leaf(&self, id: &str) -> Option<SocketAddr> {
        if !self.retired_leaves.contains(id)
            && (self.topology.leaves.iter().any(|leaf| leaf == id)
                || self.discovered.contains_key(id))
        {
            self.endpoint(id)
        } else {
            None
        }
    }

    async fn find_leaf(&self, id: Option<&str>, turn: usize) -> Option<(String, SocketAddr)> {
        let request = Request::FindLeaf {
            id: id.map(str::to_owned),
            turn,
        };
        let root = self.topology.nodes[&self.topology.root].addr;
        match wire::rpc(root, &request, self.topology.settings.rpc * 2).await {
            Ok(Reply::LeafEndpoint { id: leaf, addr })
                if id.is_none_or(|id| id == leaf.as_str())
                    && valid_id(&leaf)
                    && valid_endpoint(addr)
                    && self.endpoint(&leaf).is_none_or(|known| known == addr) =>
            {
                Some((leaf, addr))
            }
            _ => None,
        }
    }

    async fn remember_leaf(&mut self, leaf: &str) -> bool {
        let addr = match self.known_leaf(leaf) {
            Some(addr) => Some(addr),
            None => self.find_leaf(Some(leaf), 0).await.map(|(_, addr)| addr),
        };
        let Some(addr) = addr else {
            return false;
        };
        self.cache_leaf(leaf, addr);
        true
    }

    fn cache_leaf(&mut self, leaf: &str, addr: SocketAddr) {
        self.discovered.insert(leaf.into(), addr);
        self.retired_leaves.remove(leaf);
        if !self.leaves.iter().any(|id| id == leaf) {
            self.leaves.push(leaf.into());
        }
    }

    fn retire_leaf(&mut self, id: String, target: SocketAddr) {
        if self.endpoint(&id) == Some(target) {
            self.leaves.retain(|leaf| leaf != &id);
            self.retired_leaves.insert(id);
        }
    }

    fn leaf_endpoint(&self, cursor: &mut usize) -> SocketAddr {
        let leaves = self
            .leaves
            .iter()
            .chain(
                self.topology
                    .leaves
                    .iter()
                    .filter(|id| !self.leaves.contains(id)),
            )
            .filter_map(|id| self.known_leaf(id))
            .collect::<Vec<_>>();
        let pick = (*cursor).checked_rem(leaves.len());
        *cursor = cursor.wrapping_add(1);
        pick.map(|i| leaves[i])
            .unwrap_or_else(|| self.topology.nodes[&self.topology.root].addr)
    }
}

fn modify_json(root: &str, result: &ModifyResult) -> Value {
    json!({"event":"result","op":"modify","seq":result.entry.key.seq,"state":result.entry.state,"value":result.value,"root":root,"leaf":result.leaf})
}
