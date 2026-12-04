use super::{Local, Phase, Server};
use crate::{
    leaf::LeafState,
    protocol::{Change, Entry, JoinCut, JoinPlan, RepairCut, Reply, Request, State, Utd},
    replica::{Job, Replica, Snapshot},
    wire,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{io, net::SocketAddr, sync::Arc};
use tokio::{
    net::TcpStream,
    time::{sleep, timeout},
};

const CHUNK: usize = wire::MAX_FRAME / 8;
const JOIN_BYTES: usize = 32 * 1024 * 1024;
pub(super) const REPAIR_BYTES: usize = 512 * 1024;

#[derive(Serialize, Deserialize)]
struct JoinImage {
    prefix: Snapshot,
    freshness: Vec<Utd>,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Suffix {
    pub after: State,
    pub anchor: Option<(Entry, i64)>,
    pub jobs: Vec<Job>,
}

impl Suffix {
    pub fn matches(&self, replica: &Replica, through: State) -> bool {
        match &self.anchor {
            None if self.after == 0 => {}
            Some((entry, result))
                if entry.state == self.after
                    && replica.applied_result(&entry.key, entry.delta).ok()
                        == Some((entry, *result)) => {}
            _ => return false,
        }
        replica.matches_suffix(self.after, through, &self.jobs)
    }
}

pub(super) enum Hold {
    Join(u64, JoinPlan),
    Repair(RepairCut),
}

pub(super) struct Stage {
    pub attempt: u64,
    pub data: StagedData,
}

pub(super) enum StagedData {
    Join(JoinCut, Vec<Utd>),
    Repair(RepairCut, Suffix),
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Chunk<T> {
    Bytes(T),
    End,
}

impl Server {
    pub(super) fn leaf_metadata(&self) -> Option<Utd> {
        let local = self.state.lock().unwrap();
        if !local.ready(&self.id) {
            return None;
        }
        local.leaf.as_ref().map(LeafState::metadata)
    }

    pub(super) async fn request_admission(&self) -> io::Result<()> {
        let request = Request::Join {
            id: self.id.clone(),
            addr: self.addr,
        };
        let rpc = self.settings.rpc;
        let attempt_limit = rpc * 24;
        let admission_limit = (attempt_limit * 4).max(std::time::Duration::from_secs(5));
        let deadline = tokio::time::Instant::now() + admission_limit;
        loop {
            if self.state.lock().unwrap().phase != Phase::Waiting {
                return Ok(());
            }
            if tokio::time::Instant::now() + attempt_limit > deadline {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "join_admission_timeout",
                ));
            }
            match wire::rpc(self.root_addr(), &request, attempt_limit).await {
                Ok(Reply::Ack) => return Ok(()),
                Ok(Reply::Error { code })
                    if !matches!(
                        code.as_str(),
                        "membership_busy" | "join_prepare_unavailable" | "join_prepare_changed"
                    ) =>
                {
                    return Err(io::Error::other(code));
                }
                _ => {}
            }
            tokio::time::sleep_until((tokio::time::Instant::now() + rpc).min(deadline)).await;
        }
    }

    pub(super) fn root_addr(&self) -> SocketAddr {
        let view = self.topology();
        view.nodes[&view.root].addr
    }

    pub(super) fn has_join_hold(&self, attempt: u64, plan: &JoinPlan) -> bool {
        let local = self.state.lock().unwrap();
        local.topology.root == self.id
            && matches!(&local.hold, Some(Hold::Join(id, p)) if *id == attempt && p == plan)
    }

    pub(super) fn has_repair_hold(&self, attempt: u64, cut: &RepairCut) -> bool {
        let local = self.state.lock().unwrap();
        local.topology.root == self.id
            && cut.attempt == attempt
            && matches!(&local.hold, Some(Hold::Repair(held)) if held == cut)
    }

    pub(super) async fn admit(&self, id: String, addr: SocketAddr) -> Reply {
        if self.topology().root != self.id {
            return Reply::error("join_requires_root");
        }
        let Ok(_admission) = self.admission.try_lock() else {
            return Reply::error("membership_busy");
        };
        let before = self.topology();
        if before.changes().iter().any(|change| {
            matches!(change, Change::Join(cut) if cut.plan.id == id && cut.plan.addr == addr)
        }) {
            return Reply::Ack;
        }
        let plan = match before.plan_join(id, addr) {
            Ok(plan) => plan,
            Err(code) => return Reply::error(code),
        };
        let attempt = {
            let mut local = self.state.lock().unwrap();
            local.attempt += 1;
            let attempt = local.attempt;
            local.hold = Some(Hold::Join(attempt, plan.clone()));
            attempt
        };
        let request = Request::AttachJoin {
            from: self.id.clone(),
            attempt,
            plan: plan.clone(),
        };
        let answer = wire::rpc(
            before.nodes[&plan.parent].addr,
            &request,
            self.settings.rpc * 16,
        )
        .await;
        let mut local = self.state.lock().unwrap();
        let held =
            matches!(local.hold.take(), Some(Hold::Join(id, p)) if id == attempt && p == plan);
        let Ok(Reply::JoinAttached { cut }) = answer else {
            return Reply::error("join_prepare_unavailable");
        };
        if !held
            || cut.attempt != attempt
            || cut.plan != plan
            || local.topology.version() != before.version()
        {
            return Reply::error("join_prepare_changed");
        }
        self.install_change(&mut local, &Change::Join(cut))
            .map_or_else(Reply::error, |()| Reply::Ack)
    }

    pub(super) async fn prepare_join(&self, from: &str, attempt: u64, plan: JoinPlan) -> Reply {
        let check = Request::CheckJoinHold {
            attempt,
            cut: plan.clone(),
        };
        if !matches!(
            wire::rpc(self.root_addr(), &check, self.settings.rpc).await,
            Ok(Reply::Ack)
        ) {
            return Reply::error("join_hold_missing");
        }
        let (cut, mut image, siblings) = {
            let local = self.state.lock().unwrap();
            if from != local.topology.root
                || plan.parent != self.id
                || !local.ready(&self.id)
                || local
                    .topology
                    .plan_join(plan.id.clone(), plan.addr)
                    .as_ref()
                    != Ok(&plan)
            {
                return Reply::error("invalid_join_donor");
            }
            let prefix = local.replica.snapshot();
            (
                JoinCut {
                    attempt,
                    plan,
                    applied: prefix.applied,
                },
                JoinImage {
                    prefix,
                    freshness: local
                        .leaf
                        .as_ref()
                        .map(LeafState::metadata)
                        .into_iter()
                        .collect(),
                },
                local.topology.nodes[&self.id]
                    .children
                    .iter()
                    .filter(|id| local.topology.leaves.contains(id))
                    .map(|id| local.topology.nodes[id].addr)
                    .collect::<Vec<_>>(),
            )
        };
        let mut queries = tokio::task::JoinSet::new();
        for addr in siblings {
            let limit = self.settings.rpc;
            queries
                .spawn(async move { wire::rpc::<_, Reply>(addr, &Request::UtdQuery, limit).await });
        }
        while let Some(outcome) = queries.join_next().await {
            if let Ok(Ok(Reply::UtdStatus { meta })) = outcome {
                image.freshness.push(meta);
            }
        }
        let request = Request::InstallJoin {
            from: self.id.clone(),
            attempt,
            cut: cut.clone(),
        };
        match send_transfer_to(
            self.settings.rpc,
            cut.plan.addr,
            &request,
            &image,
            JOIN_BYTES,
        )
        .await
        {
            Ok(Reply::Ack) => Reply::JoinAttached { cut },
            _ => Reply::error("join_snapshot_unavailable"),
        }
    }

    pub(super) async fn receive_join(
        &self,
        stream: &mut TcpStream,
        from: &str,
        attempt: u64,
        cut: JoinCut,
    ) -> io::Result<Reply> {
        if attempt != cut.attempt
            || from != cut.plan.parent
            || cut.plan.id != self.id
            || cut.plan.addr != self.addr
        {
            return Ok(Reply::error("invalid_snapshot_route"));
        }
        let image: JoinImage = self.read_transfer(stream, JOIN_BYTES).await?;
        let check = Request::CheckJoinHold {
            attempt,
            cut: cut.plan.clone(),
        };
        if image.prefix.applied != cut.applied
            || !matches!(
                wire::rpc(self.root_addr(), &check, self.settings.rpc).await,
                Ok(Reply::Ack)
            )
        {
            return Ok(Reply::error("invalid_join_hold"));
        }
        let mut local = self.state.lock().unwrap();
        if local.phase != Phase::Waiting
            || local.topology.version() >= cut.plan.version
            || local
                .stage
                .as_ref()
                .is_some_and(|stage| stage.attempt >= attempt)
        {
            return Ok(Reply::error("stale_join_prepare"));
        }
        if local.replica.restore(image.prefix).is_err() {
            return Ok(Reply::error("invalid_join_snapshot"));
        }
        local.stage = Some(Stage {
            attempt,
            data: StagedData::Join(cut, image.freshness),
        });
        Ok(Reply::Ack)
    }

    pub(super) async fn read_transfer<T: DeserializeOwned>(
        &self,
        stream: &mut TcpStream,
        cap: usize,
    ) -> io::Result<T> {
        let limit = self.settings.rpc;
        timeout(limit * 12, async {
            let mut bytes = Vec::new();
            loop {
                match wire::recv::<Chunk<Vec<u8>>>(stream, limit).await? {
                    Chunk::Bytes(chunk)
                        if !chunk.is_empty()
                            && chunk.len() <= CHUNK
                            && bytes.len() + chunk.len() <= cap =>
                    {
                        bytes.extend(chunk)
                    }
                    Chunk::End => return serde_json::from_slice(&bytes).map_err(io::Error::other),
                    _ => return Err(io::Error::other("invalid_transfer_chunk")),
                }
            }
        })
        .await?
    }

    pub(super) async fn sync_membership(&self) -> io::Result<()> {
        loop {
            sleep(self.settings.rpc).await;
            if self.topology().root == self.id {
                continue;
            }
            for _ in 0..8 {
                let version = self.topology().version();
                let request = Request::NextChange { version };
                let Ok(Reply::MembershipChange { change }) =
                    wire::rpc(self.root_addr(), &request, self.settings.rpc).await
                else {
                    break;
                };
                let mut local = self.state.lock().unwrap();
                self.install_change(&mut local, &change)
                    .map_err(io::Error::other)?;
            }
        }
    }

    pub(super) fn install_change(
        &self,
        local: &mut Local,
        change: &Change,
    ) -> Result<(), &'static str> {
        let next = match change {
            Change::Join(cut) => local.topology.with_join(cut)?,
            Change::Repair(cut) => local.topology.with_repair(cut)?,
            Change::RetireLeaf { version, edge } => {
                local.topology.with_leaf_retirement(*version, edge)?
            }
        };
        let mut freshness = Vec::new();
        match change {
            Change::Join(cut) if cut.plan.id == self.id => {
                match local.stage.take().map(|stage| stage.data) {
                    Some(StagedData::Join(held, meta)) if held == *cut => freshness = meta,
                    _ => return Err("committed_join_missing_snapshot"),
                }
                if !local.on_ready.take().is_some_and(|ready| ready()) {
                    return Err("join_readiness_failed");
                }
                local.phase = Phase::Ready;
            }
            Change::Repair(cut) if cut.moves.iter().any(|a| a.old.child == self.id) => {
                let Some(Stage {
                    attempt,
                    data: StagedData::Repair(held, suffix),
                }) = local.stage.take()
                else {
                    return Err("committed_repair_missing_suffix");
                };
                if attempt != cut.attempt
                    || held != *cut
                    || !suffix.matches(&local.replica, cut.applied)
                {
                    return Err("committed_repair_prefix_conflict");
                }
                for job in suffix.jobs {
                    let state = job.entry.state;
                    local.replica.buffer(job)?;
                    local.replica.release(state);
                }
            }
            _ => {}
        }
        if local.topology.ancestors(&self.id) != next.ancestors(&self.id)
            || local.topology.attached(&self.id) != next.attached(&self.id)
        {
            local.suspect = false;
        }
        if let Change::Repair(cut) = change {
            let path = next.ancestors(&self.id);
            if cut.moves.iter().any(|a| {
                a.old.child == self.id || path.iter().any(|edge| edge.parent == a.old.child)
            }) {
                let watermark = match local.phase {
                    Phase::CatchingUp(current) => current.max(cut.applied),
                    _ => cut.applied,
                };
                local.phase = Phase::CatchingUp(watermark);
            }
        }
        let applied = local.replica.read().0;
        if next.leaves.contains(&self.id) && local.phase != Phase::Waiting {
            let leaf = local
                .leaf
                .get_or_insert_with(|| LeafState::from_prefix(&self.id, &next.leaves, applied));
            match change {
                Change::Join(cut) => leaf.refresh(&next.leaves, &cut.plan.id, cut.applied),
                Change::Repair(_) | Change::RetireLeaf { .. } => {
                    leaf.refresh(&next.leaves, &self.id, applied);
                }
            }
            for meta in freshness {
                leaf.learn(meta, false);
            }
        } else {
            local.leaf = None;
        }
        local
            .child_heartbeats
            .retain(|edge, _| next.accepts(&edge.child, &self.id, edge.generation));
        local.topology = Arc::new(next);
        local.finish_catchup();
        self.wake_workers();
        Ok(())
    }

    pub(super) fn is_leaf_at(&self, version: usize) -> bool {
        let local = self.state.lock().unwrap();
        local.topology.version() == version && local.ready(&self.id) && local.leaf.is_some()
    }

    pub(super) async fn find_leaf(&self, id: Option<&str>, turn: usize) -> Reply {
        let topology = self.topology();
        if topology.root != self.id {
            return Reply::error("leaf_lookup_requires_root");
        }
        let count = topology.leaves.len();
        let start = turn.checked_rem(count).unwrap_or(0);
        let candidates = topology
            .leaves
            .iter()
            .cycle()
            .skip(start)
            .take(count)
            .filter(|leaf| id.is_none_or(|id| id == leaf.as_str()))
            .take(3);
        let mut queries = tokio::task::JoinSet::new();
        let version = topology.version();
        let limit = self.settings.rpc;
        for id in candidates.cloned() {
            let addr = topology.nodes[&id].addr;
            if id == self.id {
                if self.is_leaf_at(version) {
                    return Reply::LeafEndpoint { id, addr };
                }
                continue;
            }
            queries.spawn(async move {
                let reply = wire::rpc(addr, &Request::LeafAt { version }, limit).await;
                (id, addr, reply)
            });
        }
        while let Some(outcome) = queries.join_next().await {
            if let Ok((id, addr, Ok(Reply::Ack))) = outcome
                && self.topology().version() == version
            {
                return Reply::LeafEndpoint { id, addr };
            }
        }
        Reply::error("unknown_leaf")
    }
}

pub(super) async fn send_transfer_to<T: Serialize>(
    limit: std::time::Duration,
    addr: SocketAddr,
    request: &Request,
    value: &T,
    cap: usize,
) -> io::Result<Reply> {
    let bytes = serde_json::to_vec(value).map_err(io::Error::other)?;
    if bytes.len() > cap {
        return Err(io::Error::other("transfer_budget_exceeded"));
    }
    timeout(limit * 12, async {
        let mut stream = wire::open_control(addr, request, limit).await?;
        for chunk in bytes.chunks(CHUNK) {
            wire::send(&mut stream, &Chunk::Bytes(chunk), limit).await?;
        }
        wire::send(&mut stream, &Chunk::<&[u8]>::End, limit).await?;
        wire::recv(&mut stream, limit * 2).await
    })
    .await?
}
