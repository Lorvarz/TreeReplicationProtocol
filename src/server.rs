use crate::{
    leaf::LeafState,
    protocol::{Edge, Event, Key, Read, Reply, Request, State, Utd},
    replica::{Job, Machine, Replica},
    topology::{MAX_NODES, Settings, Topology, valid_endpoint, valid_id},
    wire,
};
use std::{
    collections::BTreeMap,
    io,
    net::SocketAddr,
    sync::{Arc, Mutex},
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Mutex as AsyncMutex, Notify, Semaphore, oneshot},
    task::JoinSet,
    time::sleep,
};

mod membership;
mod repair;

use membership::{Hold, Stage};
use repair::Batch;

pub struct Server {
    id: String,
    addr: SocketAddr,
    settings: Settings,
    state: Mutex<Local>,
    work: Notify,
    reports: Mutex<BTreeMap<Edge, Batch>>,
    admission: AsyncMutex<()>,
}

struct Local {
    topology: Arc<Topology>,
    phase: Phase,
    on_ready: Option<Box<dyn FnOnce() -> bool + Send>>,
    attempt: u64,
    hold: Option<Hold>,
    stage: Option<Stage>,
    suspect: bool,
    replica: Replica,
    leaf: Option<LeafState>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Waiting,
    CatchingUp(State),
    Ready,
}

impl Local {
    fn ready(&self, id: &str) -> bool {
        self.phase == Phase::Ready && !self.suspect && self.topology.attached(id)
    }

    fn finish_catchup(&mut self) {
        if matches!(self.phase, Phase::CatchingUp(watermark) if self.replica.read().0 >= watermark)
        {
            self.phase = Phase::Ready;
        }
    }
}

impl Server {
    pub fn new(topology: Topology, id: String, machine: Box<dyn Machine>) -> Result<Self, String> {
        if topology.split_enabled() {
            return Err("split mode requires the fixed-enrollment Counter runtime".into());
        }
        let addr = topology.nodes.get(&id).ok_or("unknown node id")?.addr;
        Ok(Self::at(topology, id, addr, machine, Phase::Ready))
    }

    pub fn joining(
        topology: Topology,
        id: String,
        addr: SocketAddr,
        machine: Box<dyn Machine>,
    ) -> Result<Self, String> {
        if topology.split_enabled() {
            return Err("dynamic join is unavailable in split mode".into());
        }
        topology.plan_join(id.clone(), addr)?;
        Ok(Self::at(topology, id, addr, machine, Phase::Waiting))
    }

    fn at(
        topology: Topology,
        id: String,
        addr: SocketAddr,
        machine: Box<dyn Machine>,
        phase: Phase,
    ) -> Self {
        let leaf = (phase == Phase::Ready && topology.nodes[&id].children.is_empty())
            .then(|| LeafState::new(topology.leaves.clone()));
        Self {
            id,
            addr,
            settings: topology.settings.clone(),
            state: Mutex::new(Local {
                topology: Arc::new(topology),
                phase,
                on_ready: None,
                attempt: 0,
                hold: None,
                stage: None,
                suspect: false,
                replica: Replica::new(machine),
                leaf,
            }),
            work: Notify::new(),
            reports: Mutex::new(BTreeMap::new()),
            admission: AsyncMutex::new(()),
        }
    }

    fn topology(&self) -> Arc<Topology> {
        Arc::clone(&self.state.lock().unwrap().topology)
    }

    pub async fn bind(&self) -> io::Result<TcpListener> {
        TcpListener::bind(self.addr).await
    }

    pub async fn run(self, listener: TcpListener) -> io::Result<()> {
        Arc::new(self).serve(listener).await
    }

    pub async fn run_joining(
        mut self,
        listener: TcpListener,
        ready: impl FnOnce() -> io::Result<()> + Send + 'static,
    ) -> io::Result<()> {
        let (output, emitted) = oneshot::channel();
        self.state.get_mut().unwrap().on_ready = Some(Box::new(move || {
            let result = ready();
            let succeeded = result.is_ok();
            let _ = output.send(result);
            succeeded
        }));
        let server = Arc::new(self);
        tokio::try_join!(server.serve(listener), server.request_admission(), async {
            emitted.await.map_err(io::Error::other)?
        })?;
        Ok(())
    }

    async fn serve(self: &Arc<Self>, listener: TcpListener) -> io::Result<()> {
        let slots = Arc::new(Semaphore::new(512));
        let mut sessions = JoinSet::new();
        let replication = Arc::clone(self).replicate_in_order();
        let sync = self.sync_membership();
        let heartbeat = self.watch_parent();
        let repairs = self.run_batches();
        tokio::pin!(replication, sync, heartbeat, repairs);
        loop {
            tokio::select! {
                outcome = &mut sync => return outcome,
                _ = &mut heartbeat => return Err(io::Error::other("heartbeat stopped")),
                _ = &mut repairs => return Err(io::Error::other("repair coordinator stopped")),
                _ = &mut replication => return Err(io::Error::other("replication worker stopped")),
                _ = sessions.join_next(), if !sessions.is_empty() => {},
                accepted = listener.accept() => {
                    let (stream, _) = accepted?;
                    if let Ok(slot) = Arc::clone(&slots).try_acquire_owned() {
                        let server = Arc::clone(self);
                        sessions.spawn(async move { let _slot = slot; server.handle(stream).await; });
                    }
                }
            }
        }
    }

    async fn handle(&self, mut stream: TcpStream) {
        let limit = self.settings.rpc;
        let Ok(request) = wire::recv::<Request>(&mut stream, limit).await else {
            return;
        };
        let request = match request {
            Request::InstallJoin { from, attempt, cut } => {
                if let Ok(reply) = self.receive_join(&mut stream, &from, attempt, cut).await {
                    let _ = wire::send(&mut stream, &reply, limit).await;
                }
                return;
            }
            Request::PrepareRepair { from, cut } => {
                if let Ok(reply) = self.receive_repair(&mut stream, &from, cut).await {
                    let _ = wire::send(&mut stream, &reply, limit).await;
                }
                return;
            }
            request => request,
        };
        match request {
            Request::Replicate {
                from,
                generation,
                entry,
                callback,
            } => {
                let version = entry.state;
                let result = {
                    let mut local = self.state.lock().unwrap();
                    if local.phase == Phase::Waiting
                        || !local.topology.attached(&self.id)
                        || !local.topology.accepts(&self.id, &from, generation)
                        || !valid_request(&entry.key, callback)
                    {
                        Err("invalid_replication_edge")
                    } else {
                        local.replica.buffer(Job { entry, callback })
                    }
                };
                let reply = result.map_or_else(Reply::error, |_| Reply::Ack);
                let _ = wire::send(&mut stream, &reply, limit).await;
                if result.is_ok() {
                    self.state.lock().unwrap().replica.release(version);
                    self.work.notify_one();
                }
            }
            Request::Read { read } => {
                if !self.state.lock().unwrap().ready(&self.id)
                    || !valid_request(&read.key, read.callback)
                {
                    let _ = wire::send(&mut stream, &Reply::error("invalid_read"), limit).await;
                    return;
                }
                let reply = if self.topology().nodes[&self.id].children.is_empty() {
                    Reply::Ack
                } else {
                    Reply::NotLeaf {
                        node: self.id.clone(),
                    }
                };
                let _ = wire::send(&mut stream, &reply, limit).await;
                self.dispatch_read(read, false).await;
            }
            Request::LeafNotify {
                from,
                generation,
                read,
            } => {
                if !self.accepts_leaf_notify(&from, generation)
                    || !valid_request(&read.key, read.callback)
                {
                    let _ =
                        wire::send(&mut stream, &Reply::error("invalid_leaf_notify"), limit).await;
                    return;
                }
                let _ = wire::send(&mut stream, &Reply::Ack, limit).await;
                self.dispatch_read(read, true).await;
            }
            request => {
                let reply = self.respond(request).await;
                let _ = wire::send(&mut stream, &reply, limit).await;
            }
        }
    }

    async fn respond(&self, request: Request) -> Reply {
        match request {
            Request::Join { id, addr } => self.admit(id, addr).await,
            Request::AttachJoin {
                from,
                attempt,
                plan,
            } => self.prepare_join(&from, attempt, plan).await,
            Request::CheckJoinHold { attempt, cut } => checked(self.has_join_hold(attempt, &cut)),
            Request::CheckRepairHold { attempt, cut } => {
                checked(self.has_repair_hold(attempt, &cut))
            }
            Request::NextChange { version } => {
                let view = self.topology();
                if view.root != self.id {
                    return Reply::error("membership_requires_root");
                }
                view.changes()
                    .get(version)
                    .map_or(Reply::Ack, |change| Reply::MembershipChange {
                        change: change.clone(),
                    })
            }
            Request::Heartbeat { from, generation } => self.heartbeat_reply(&from, generation),
            Request::Inspect { id, version } => self.inspect(&id, version),
            Request::LocateRepair { old, savior } => self.locate(&old, &savior).await,
            Request::ReportOrphan { old, broken } => self.register(old, broken).await,
            Request::ProposeRepair {
                from,
                cut,
                heads,
                inspected,
            } => self.commit_repair(&from, cut, heads, inspected).await,
            Request::FindLeaf { id, turn } => self.find_leaf(id.as_deref(), turn).await,
            Request::LeafAt { version } => checked(self.is_leaf_at(version)),
            Request::UtdQuery => self.leaf_metadata().map_or_else(
                || Reply::error("not_leaf"),
                |meta| Reply::UtdStatus { meta },
            ),
            Request::Modify {
                key,
                delta,
                callback,
                hops,
            } => self.route_modify(None, key, delta, callback, hops).await,
            Request::RelayModify {
                edge,
                key,
                delta,
                callback,
                hops,
            } => {
                self.route_modify(Some(edge), key, delta, callback, hops)
                    .await
            }
            Request::FetchAppliedResult { key, delta } => {
                if !valid_id(&key.client) {
                    return Reply::error("invalid_modify");
                }
                let local = self.state.lock().unwrap();
                if !local.ready(&self.id) {
                    return Reply::error("not_ready");
                }
                if local.leaf.is_none() {
                    return Reply::NotLeaf {
                        node: self.id.clone(),
                    };
                }
                local.replica.applied_result(&key, delta).map_or_else(
                    Reply::error,
                    |(entry, value)| Reply::ModifyResult {
                        root: local.topology.root.clone(),
                        leaf: self.id.clone(),
                        entry: entry.clone(),
                        value,
                    },
                )
            }
            Request::ForwardRead {
                version,
                read,
                visited,
                budget,
            } => {
                let topology = self.topology();
                if !self.state.lock().unwrap().ready(&self.id)
                    || topology.version() != version
                    || !topology.nodes[&self.id].children.is_empty()
                    || !valid_request(&read.key, read.callback)
                    || budget > self.settings.read_hops
                    || visited.len() > self.settings.read_hops
                    || visited.contains(&self.id)
                    || visited.iter().any(|p| !topology.leaves.contains(p))
                {
                    return Reply::error("invalid_forward");
                }
                let delivered = self.read_at_leaf(&read, visited, budget, false).await;
                match (delivered, self.leaf_metadata()) {
                    (Some(delivered), Some(meta)) => Reply::ReadStatus { delivered, meta },
                    _ => Reply::error("not_leaf"),
                }
            }
            Request::UtdNotification {
                version,
                from,
                state,
            } => {
                let mut local = self.state.lock().unwrap();
                if !local.ready(&self.id) || version != local.topology.version() {
                    return Reply::error("not_ready");
                }
                let Some(leaf) = local.leaf.as_mut().filter(|leaf| leaf.allows(&from)) else {
                    return Reply::error("invalid_utd_peer");
                };
                leaf.learn(
                    Utd {
                        highest: state,
                        peers: vec![from],
                    },
                    false,
                );
                Reply::UtdStatus {
                    meta: leaf.metadata(),
                }
            }
            _ => Reply::error("unexpected_request"),
        }
    }

    async fn route_modify(
        &self,
        incoming: Option<Edge>,
        key: Key,
        delta: i64,
        callback: SocketAddr,
        hops: usize,
    ) -> Reply {
        let (edge, addr) = {
            let mut local = self.state.lock().unwrap();
            if !local.ready(&self.id)
                || !valid_request(&key, callback)
                || hops > MAX_NODES
                || incoming.as_ref().is_some_and(|edge| {
                    edge.parent != self.id
                        || !local
                            .topology
                            .accepts(&edge.child, &self.id, edge.generation)
                })
            {
                return Reply::error("invalid_modify_route");
            }
            let Some(edge) = local.topology.edge(&self.id) else {
                if local.topology.root != self.id {
                    return Reply::error("root_unavailable");
                }
                return match local.replica.assign(key, delta, callback) {
                    Ok(new) => {
                        if new {
                            self.work.notify_one();
                        }
                        Reply::Ack
                    }
                    Err(code) => Reply::error(code),
                };
            };
            let addr = local.topology.nodes[&edge.parent].addr;
            (edge, addr)
        };
        if hops == 0 {
            return Reply::error("route_limit");
        }
        let request = Request::RelayModify {
            edge,
            key,
            delta,
            callback,
            hops: hops - 1,
        };
        wire::rpc(addr, &request, self.route_limit(hops))
            .await
            .unwrap_or_else(|_| Reply::error("route_unavailable"))
    }

    async fn replicate_in_order(self: Arc<Self>) {
        let mut receipts = BTreeMap::<Edge, State>::new();
        loop {
            let (deliveries, applied) = {
                let mut local = self.state.lock().unwrap();
                let topology = Arc::clone(&local.topology);
                receipts.retain(|edge, _| topology.accepts(&edge.child, &self.id, edge.generation));
                let mut deliveries = Vec::new();
                let mut applied = None;
                if local.phase != Phase::Waiting && topology.attached(&self.id) {
                    let next = local.replica.next();
                    let tip = next
                        .as_ref()
                        .map_or_else(|| local.replica.read().0, |job| job.entry.state);
                    for id in &topology.nodes[&self.id].children {
                        let child = &topology.nodes[id];
                        let edge = topology.edge(id).unwrap();
                        let cursor = *receipts.entry(edge.clone()).or_insert(child.base);
                        if cursor < tip {
                            let state = cursor + 1;
                            let job = next
                                .as_ref()
                                .filter(|job| job.entry.state == state)
                                .or_else(|| local.replica.applied_job(state))
                                .unwrap();
                            deliveries.push((edge, child.addr, job.clone()));
                        }
                    }
                    if deliveries.is_empty()
                        && let Some(Job { entry, callback }) = next
                    {
                        let value = local.replica.apply_next(&entry);
                        local.finish_catchup();
                        let ready = local.ready(&self.id);
                        let peers = local.leaf.as_mut().map(|leaf| {
                            leaf.on_apply(
                                &self.id,
                                entry.state,
                                self.settings.utd_spread,
                                self.settings.utd_notify_limit,
                            )
                        });
                        applied = Some((
                            entry,
                            value,
                            callback,
                            peers.filter(|_| ready),
                            topology.root.clone(),
                        ));
                    }
                }
                (deliveries, applied)
            };
            if let Some((entry, value, callback, peers, root)) = applied {
                if let Some(peers) = peers {
                    let state = entry.state;
                    self.event(
                        callback,
                        &Event::ModifyResult {
                            root,
                            leaf: self.id.clone(),
                            entry,
                            value,
                        },
                    )
                    .await;
                    self.notify_peers(peers, state).await;
                } else {
                    tokio::task::yield_now().await;
                }
                continue;
            }
            if deliveries.is_empty() {
                self.work.notified().await;
                continue;
            }
            let mut sends = JoinSet::new();
            for (edge, addr, Job { entry, callback }) in deliveries {
                let limit = self.settings.rpc;
                sends.spawn(async move {
                    let state = entry.state;
                    let request = Request::Replicate {
                        from: edge.parent.clone(),
                        generation: edge.generation,
                        entry,
                        callback,
                    };
                    (
                        edge,
                        state,
                        wire::rpc::<_, Reply>(addr, &request, limit).await,
                    )
                });
            }
            let mut stalled = false;
            while let Some(outcome) = sends.join_next().await {
                if let Ok((edge, state, Ok(Reply::Ack))) = outcome {
                    receipts.insert(edge, state);
                } else {
                    stalled = true;
                }
            }
            if stalled {
                tokio::select! { _ = sleep(self.settings.rpc) => {}, _ = self.work.notified() => {} }
            }
        }
    }

    async fn event(&self, endpoint: SocketAddr, event: &Event) -> bool {
        wire::notify(endpoint, event, self.settings.rpc)
            .await
            .is_ok()
    }

    async fn notify_peers(&self, peers: Vec<String>, state: State) {
        let mut jobs = JoinSet::new();
        let limit = self.settings.rpc;
        let attempts = self.settings.attempts;
        let topology = self.topology();
        for peer in peers {
            let request = Request::UtdNotification {
                version: topology.version(),
                from: self.id.clone(),
                state,
            };
            let Some(node) = topology.nodes.get(&peer) else {
                continue;
            };
            if !topology.leaves.contains(&peer) {
                continue;
            }
            let addr = node.addr;
            jobs.spawn(async move {
                for _ in 0..attempts {
                    if let Ok(reply) = wire::rpc::<_, Reply>(addr, &request, limit).await {
                        return Some(reply);
                    }
                }
                None
            });
        }
        while let Some(reply) = jobs.join_next().await {
            if let Ok(Some(Reply::UtdStatus { meta })) = reply {
                self.learn(meta, false);
            }
        }
    }

    async fn dispatch_read(&self, read: Read, discovery: bool) {
        if self
            .read_at_leaf(&read, Vec::new(), self.settings.read_hops, discovery)
            .await
            .is_some()
        {
            return;
        }
        let topology = self.topology();
        if !self.state.lock().unwrap().ready(&self.id) {
            return;
        }
        let mut sends = JoinSet::new();
        for id in &topology.nodes[&self.id].children {
            let child = &topology.nodes[id];
            let addr = child.addr;
            let request = Request::LeafNotify {
                from: self.id.clone(),
                generation: child.generation,
                read: read.clone(),
            };
            let limit = self.settings.rpc;
            let attempts = self.settings.attempts;
            sends.spawn(async move {
                for _ in 0..attempts {
                    if matches!(wire::rpc(addr, &request, limit).await, Ok(Reply::Ack)) {
                        break;
                    }
                }
            });
        }
        while sends.join_next().await.is_some() {}
    }

    fn accepts_leaf_notify(&self, from: &str, generation: usize) -> bool {
        let local = self.state.lock().unwrap();
        local.ready(&self.id) && local.topology.accepts(&self.id, from, generation)
    }

    async fn read_at_leaf(
        &self,
        read: &Read,
        mut visited: Vec<String>,
        mut budget: usize,
        discovery: bool,
    ) -> Option<bool> {
        visited.push(self.id.clone());
        let fallback = self.settings.read_fallback;
        let (snapshot, routes) = {
            let mut local = self.state.lock().unwrap();
            if !local.ready(&self.id) {
                return None;
            }
            let Local { replica, leaf, .. } = &mut *local;
            let leaf = leaf.as_mut()?;
            let (state, value) = replica.read();
            if state >= read.min_state && (!read.strict || state == leaf.highest()) {
                (Some((state, value)), Vec::new())
            } else {
                (None, leaf.routes(&visited, fallback))
            }
        };
        if discovery {
            self.event(
                read.callback,
                &Event::UpdateLeaf {
                    leaf: self.id.clone(),
                    key: read.key.clone(),
                },
            )
            .await;
        }
        if let Some((state, value)) = snapshot {
            let delivered = self
                .event(
                    read.callback,
                    &Event::ReadResult {
                        leaf: self.id.clone(),
                        key: read.key.clone(),
                        state,
                        value,
                    },
                )
                .await;
            return Some(delivered);
        }
        let has_fallback = routes.iter().any(|(_, fallback)| *fallback);
        let mut routes = routes.into_iter().peekable();
        let mut tried_known = false;
        while budget > 0 {
            let Some((peer, fallback)) = routes.next() else {
                break;
            };
            if budget == 1 && !fallback && has_fallback && tried_known {
                continue;
            }
            tried_known |= !fallback;
            let forwarded_budget = if routes.peek().is_some() {
                (budget - 1) / 2
            } else {
                budget - 1
            };
            budget -= 1 + forwarded_budget;
            let request = Request::ForwardRead {
                version: self.topology().version(),
                read: read.clone(),
                visited: visited.clone(),
                budget: forwarded_budget,
            };
            if let Ok(Reply::ReadStatus { delivered, meta }) = self
                .call(&peer, &request, self.route_limit(forwarded_budget + 2))
                .await
            {
                self.learn(meta, fallback);
                if delivered {
                    return Some(true);
                }
            }
        }
        Some(false)
    }

    fn learn(&self, meta: Utd, newer_only: bool) {
        if let Some(leaf) = &mut self.state.lock().unwrap().leaf {
            leaf.learn(meta, newer_only);
        }
    }

    async fn call(
        &self,
        node: &str,
        request: &Request,
        limit: std::time::Duration,
    ) -> io::Result<Reply> {
        let addr = self.topology().nodes[node].addr;
        wire::rpc(addr, request, limit).await
    }

    fn route_limit(&self, hops: usize) -> std::time::Duration {
        self.settings.rpc * (hops as u32 + 1)
    }
}

fn valid_request(key: &Key, callback: SocketAddr) -> bool {
    valid_id(&key.client) && valid_endpoint(callback)
}

fn checked(valid: bool) -> Reply {
    if valid {
        Reply::Ack
    } else {
        Reply::error("stale_membership_control")
    }
}
