use super::{Phase, Server};
use crate::{
    protocol::{Edge, Event, Reply, Request, State},
    replica::{Job, Replica},
    wire,
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::pending,
    net::SocketAddr,
    sync::Arc,
};
use tokio::{
    task::JoinSet,
    time::{Instant, sleep_until},
};

const APPLY_BATCH: usize = 32;
const NOTIFICATION_PIPELINE: usize = 16;
const EDGE_PIPELINE: usize = 8;

struct Receipts {
    through: State,
    later: BTreeSet<State>,
    sending: BTreeSet<State>,
    retry_at: BTreeMap<State, Instant>,
    cursor: State,
}

impl Receipts {
    fn new(base: State) -> Self {
        Self {
            through: base,
            later: BTreeSet::new(),
            sending: BTreeSet::new(),
            retry_at: BTreeMap::new(),
            cursor: base,
        }
    }

    fn acknowledge(&mut self, state: State) {
        self.later.insert(state);
        while let Some(next) = self.through.checked_add(1) {
            if !self.later.remove(&next) {
                break;
            }
            self.through = next;
        }
    }

    fn available(&self, replica: &Replica) -> Vec<Job> {
        let capacity = EDGE_PIPELINE - self.sending.len();
        if capacity == 0 {
            return Vec::new();
        }
        let now = Instant::now();
        replica
            .cascade_after(self.cursor.max(self.through))
            .chain(
                replica
                    .cascade_after(self.through)
                    .take_while(|job| job.entry.state <= self.cursor),
            )
            .filter(|job| {
                let state = &job.entry.state;
                !self.later.contains(state)
                    && !self.sending.contains(state)
                    && self.retry_at.get(state).is_none_or(|when| *when <= now)
            })
            .take(capacity)
            .cloned()
            .collect()
    }
}

impl Server {
    pub(super) async fn apply_in_order(self: &Arc<Self>) {
        let mut changed = self.work.subscribe();
        let mut notifications = JoinSet::new();
        let mut queued = VecDeque::new();
        loop {
            let more = {
                let mut local = self.state.lock().unwrap();
                let mut count = 0;
                if local.phase != Phase::Waiting && local.topology.attached(&self.id) {
                    while count < APPLY_BATCH {
                        let Some(Job { entry, callback }) = local.replica.next() else {
                            break;
                        };
                        count += 1;
                        let value = local.replica.apply_next(&entry);
                        local.finish_catchup();
                        let ready = local.ready(&self.id);
                        if let Some(leaf) = &mut local.leaf {
                            let peers = leaf.on_apply(
                                &self.id,
                                entry.state,
                                self.settings.utd_spread,
                                self.settings.utd_notify_limit,
                            );
                            if ready {
                                queued.push_back((entry, value, callback, peers));
                            }
                        }
                    }
                }
                count == APPLY_BATCH
            };
            while notifications.try_join_next().is_some() {}
            while notifications.len() < NOTIFICATION_PIPELINE {
                let Some((entry, value, callback, peers)) = queued.pop_front() else {
                    break;
                };
                let server = Arc::clone(self);
                notifications.spawn(async move {
                    let root = {
                        let local = server.state.lock().unwrap();
                        if !local.ready(&server.id) || local.leaf.is_none() {
                            return;
                        }
                        local.topology.root.clone()
                    };
                    let state = entry.state;
                    server
                        .event(
                            callback,
                            &Event::ModifyResult {
                                root,
                                leaf: server.id.clone(),
                                entry,
                                value,
                            },
                        )
                        .await;
                    server.notify_peers(peers, state).await;
                });
            }
            if more {
                tokio::task::yield_now().await;
            } else {
                tokio::select! {
                    _ = changed.changed() => {},
                    _ = notifications.join_next(), if !notifications.is_empty() => {},
                }
            }
        }
    }

    pub(super) async fn cascade(self: &Arc<Self>) {
        let mut changed = self.work.subscribe();
        let mut workers = JoinSet::new();
        let mut running = BTreeSet::new();
        let mut installed = None;
        loop {
            {
                let local = self.state.lock().unwrap();
                let view = &local.topology;
                if installed != Some(view.version()) {
                    installed = Some(view.version());
                    if local.phase != Phase::Waiting && view.attached(&self.id) {
                        for id in &view.nodes[&self.id].children {
                            let child = &view.nodes[id];
                            let (addr, base) = (child.addr, child.base);
                            let edge = view.edge(id).unwrap();
                            if running.insert(edge.clone()) {
                                let server = Arc::clone(self);
                                workers.spawn(async move {
                                    server.cascade_edge(&edge, addr, base).await;
                                    edge
                                });
                            }
                        }
                    }
                }
            }
            tokio::select! {
                _ = changed.changed() => {},
                Some(outcome) = workers.join_next(), if !workers.is_empty() => {
                    running.remove(&outcome.expect("cascade edge worker panicked"));
                    installed = None;
                }
            }
        }
    }

    async fn cascade_edge(&self, edge: &Edge, addr: SocketAddr, base: State) {
        let mut changed = self.work.subscribe();
        let mut receipts = Receipts::new(base);
        let mut sends = JoinSet::new();
        let limit = self.settings.rpc;
        loop {
            let available = {
                let local = self.state.lock().unwrap();
                if !local.topology.attached(&self.id)
                    || !local
                        .topology
                        .accepts(&edge.child, &self.id, edge.generation)
                {
                    return;
                }
                receipts.available(&local.replica)
            };
            for Job { entry, callback } in available {
                let state = entry.state;
                receipts.cursor = state;
                receipts.sending.insert(state);
                receipts.retry_at.remove(&state);
                let request = Request::Replicate {
                    from: edge.parent.clone(),
                    generation: edge.generation,
                    entry,
                    callback,
                };
                sends.spawn(async move {
                    let acknowledged =
                        matches!(wire::rpc(addr, &request, limit).await, Ok(Reply::Ack));
                    (state, acknowledged)
                });
            }
            let next_retry = if receipts.sending.len() < EDGE_PIPELINE {
                receipts.retry_at.values().copied().min()
            } else {
                None
            };
            tokio::select! {
                _ = changed.changed() => {},
                Some(outcome) = sends.join_next(), if !sends.is_empty() => {
                    let (state, acknowledged) = outcome.expect("replication send panicked");
                    receipts.sending.remove(&state);
                    if acknowledged {
                        receipts.acknowledge(state);
                    } else {
                        receipts.retry_at.insert(state, Instant::now() + limit);
                    }
                }
                _ = async {
                    match next_retry {
                        Some(when) => sleep_until(when).await,
                        None => pending::<()>().await,
                    }
                } => {},
            }
        }
    }
}
