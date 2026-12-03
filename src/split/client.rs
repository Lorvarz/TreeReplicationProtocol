use super::{
    Directory, Head, Id, View,
    control::{Request, Response},
    digest::Digest,
    transport::{Birth, Link},
};
use crate::{
    cli::{Args, error},
    client::Command,
    protocol::{Key, State},
    topology::Topology,
};
use serde_json::{Value, json};

use tokio::time::sleep;

pub(crate) struct Session {
    dir: Directory,
    id: String,
    link: Link,
    enrollment: Option<(Digest, Vec<Birth>)>,
    route: Option<Head>,
    observed: Option<View>,
    floor: State,
    pending: Option<(Key, i64)>,
    order: Vec<Id>,
    discover_turn: usize,
    leaf_turn: usize,
}

impl Session {
    pub(crate) fn new(topology: &Topology, args: &Args) -> Result<Self, String> {
        let dir = Directory::new(topology)?;
        let seed = args
            .root
            .as_ref()
            .map_or(Some(dir.genesis.root()), |root| {
                dir.id(root).or_else(|| {
                    root.parse::<std::net::SocketAddr>()
                        .ok()
                        .and_then(|addr| dir.ids().find(|&i| dir.node(i).unwrap().addr == addr))
                })
            })
            .ok_or("split discovery seed must be in the enrollment")?;
        let mut order = vec![seed];
        for leaf in &args.leaves {
            let id = dir
                .id(leaf)
                .ok_or("split leaf seed must be in the enrollment")?;
            if !order.contains(&id) {
                order.push(id);
            }
        }
        for id in dir.ids() {
            if !order.contains(&id) {
                order.push(id);
            }
        }
        Ok(Self {
            dir,
            id: args.id.clone(),
            link: Link::new(),
            enrollment: None,
            route: None,
            observed: None,
            floor: 0,
            pending: None,
            order,
            discover_turn: 0,
            leaf_turn: 0,
        })
    }

    async fn rpc(&self, to: Id, request: Request) -> Option<Response> {
        let boot = self
            .enrollment
            .as_ref()
            .map(|(_, boots)| boots[to as usize]);
        let factor = if matches!(request, Request::Modify(..)) {
            6
        } else {
            1
        };
        self.link
            .call(
                &self.dir,
                None,
                to,
                boot,
                &request,
                self.dir.probe_limit() * factor,
            )
            .await
            .ok()
            .map(|(_, reply)| reply)
    }

    async fn refresh(&mut self, keep: bool) -> Option<Head> {
        if keep && let Some(route) = &self.route {
            return Some(route.clone());
        }
        let old_root = self.route.as_ref().map(Head::root);
        let candidates: Vec<_> = old_root
            .into_iter()
            .chain(
                (0..self.order.len().min(8))
                    .map(|i| self.order[(self.discover_turn + i) % self.order.len()]),
            )
            .collect();
        self.discover_turn = self.discover_turn.wrapping_add(8);
        for id in candidates {
            let boot = self
                .enrollment
                .as_ref()
                .map(|(_, boots)| boots[id as usize]);
            let Ok((peer, Response::Route(route))) = self
                .link
                .call(
                    &self.dir,
                    None,
                    id,
                    boot,
                    &Request::Discover,
                    self.dir.probe_limit(),
                )
                .await
            else {
                continue;
            };
            if !route.checked(&self.dir, id, peer.boot)
                || self
                    .enrollment
                    .as_ref()
                    .is_some_and(|(m, b)| *m != route.manifest || *b != route.boots)
            {
                continue;
            }
            let head = route.head;
            let required = self
                .route
                .as_ref()
                .filter(|_| self.pending.is_some())
                .map(|r| r.scope.view)
                .or(self.observed);
            if let Some(prior) = required.filter(|v| *v != head.scope.view) {
                if !head
                    .coverage
                    .iter()
                    .any(|(v, c)| *v == prior && c.through >= self.floor)
                {
                    continue;
                }
                let proof = Request::Prove(head.scope, prior, self.floor, self.pending.clone());
                if !matches!(
                    self.link
                        .call::<_, Response>(
                            &self.dir,
                            None,
                            id,
                            Some(peer.boot),
                            &proof,
                            self.dir.probe_limit()
                        )
                        .await,
                    Ok((_, Response::Ack))
                ) {
                    continue;
                }
            }
            if self.route.as_ref().is_some_and(|r| {
                r.scope.view == head.scope.view && r.scope.revision > head.scope.revision
            }) {
                continue;
            }
            self.enrollment = Some((route.manifest, route.boots));
            self.route = Some(head.clone());
            return Some(head);
        }
        self.route.clone()
    }

    fn leaves(&mut self, head: &Head) -> Vec<Id> {
        let leaves: Vec<_> = head.graph.leaves().collect();
        let batch = leaves.len().min(self.dir.settings.read_hops.max(1));
        let selected = (0..batch)
            .map(|i| leaves[(self.leaf_turn + i) % leaves.len()])
            .collect();
        self.leaf_turn = self.leaf_turn.wrapping_add(batch);
        selected
    }

    pub(crate) async fn execute(&mut self, command: Command) -> Value {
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
        if self
            .pending
            .as_ref()
            .is_some_and(|(k, d)| k != &key || *d != delta)
        {
            return error(
                "unresolved_mutation",
                "retry the outstanding sequence with its original delta first",
            );
        }
        let unresolved = self.pending.is_some();
        for turn in 0..self.dir.settings.attempts * 2 {
            let Some(head) = self.refresh(turn == 0 && !unresolved).await else {
                continue;
            };
            let root = head.root();
            let previously_sent = self.pending.is_some();
            self.pending = Some((key.clone(), delta));
            match self
                .rpc(root, Request::Modify(head.scope, key.clone(), delta))
                .await
            {
                Some(Response::Error(code))
                    if code == "sequence_conflict"
                        || code == "history_capacity"
                        || code == "state_exhausted" =>
                {
                    if !previously_sent || code == "sequence_conflict" {
                        self.pending = None;
                    }
                    return error(&code, "root did not admit this payload");
                }
                Some(Response::Error(code))
                    if !previously_sent
                        && matches!(
                            code.as_str(),
                            "no_result_path" | "not_ready" | "stale_route"
                        ) =>
                {
                    self.pending = None;
                }
                _ => (),
            }
            for leaf in self.leaves(&head) {
                if let Some(Response::Result(scope, entry, value)) = self
                    .rpc(
                        leaf,
                        Request::Fetch(
                            head.scope,
                            key.clone(),
                            delta,
                            self.observed.map(|v| (v, self.floor)),
                        ),
                    )
                    .await
                    && scope == head.scope
                    && entry.key == key
                    && entry.delta == delta
                    && entry.state > 0
                {
                    self.pending = None;
                    self.observed = Some(scope.view);
                    self.floor = self.floor.max(entry.state);
                    return json!({"event":"result","op":"modify","seq":seq,"state":entry.state,"value":value,"root":self.dir.node(root).unwrap().name,"leaf":self.dir.node(leaf).unwrap().name});
                }
            }
            sleep(self.dir.settings.callback_wait / 4).await;
        }
        error(
            "result_timeout",
            "no complete leaf result; retry the same sequence and delta",
        )
    }

    async fn read(&mut self, min_state: State, strict: bool) -> Value {
        let floor = self.floor.max(min_state);
        for turn in 0..self.dir.settings.attempts * 2 {
            let Some(head) = self.refresh(turn == 0).await else {
                continue;
            };
            for leaf in self.leaves(&head) {
                if let Some(Response::Read(scope, state, value)) = self
                    .rpc(
                        leaf,
                        Request::Read(
                            head.scope,
                            floor,
                            strict,
                            self.observed.map(|v| (v, self.floor)),
                        ),
                    )
                    .await
                    && scope == head.scope
                    && state >= floor
                {
                    self.observed = Some(scope.view);
                    self.floor = self.floor.max(state);
                    return json!({"event":"result","op":"read","state":state,"value":value,"leaf":self.dir.node(leaf).unwrap().name});
                }
            }
            sleep(self.dir.settings.callback_wait / 4).await;
        }
        error(
            "read_timeout",
            "no covered leaf answered at the required state",
        )
    }
}
