use super::{
    Phase, Server,
    membership::{Hold, REPAIR_BYTES, Stage, StagedData, Suffix},
};
use crate::{
    protocol::{Adoption, Change, Edge, RepairCut, Reply, Request, State},
    topology::{MAX_NODES, Topology},
    wire,
};
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet, VecDeque},
    io,
    time::Duration,
};
use tokio::{
    net::TcpStream,
    task::JoinSet,
    time::{Instant, sleep},
};

const MISSES: u32 = 3;
const WINDOW: Duration = Duration::from_millis(200);
const HEADS: usize = 8;
const SEARCH_NODES: usize = 24;
const SEARCH_DEPTH: usize = 6;
const LEAF_PROBES: usize = 24;
const BEAM: usize = 12;
const SUFFIX_JOBS: State = 2048;
const REPAIR_LIMIT: usize = 512;

pub(super) struct Batch {
    deadline: Instant,
    pending: VecDeque<(Edge, Instant)>,
}

type Samples = BTreeMap<String, Option<Reply>>;

fn applied(samples: &Samples, id: &str) -> Option<State> {
    match samples.get(id)?.as_ref()? {
        Reply::Inspected { applied } => Some(*applied),
        _ => None,
    }
}

fn attached_path(view: &Topology, id: &str) -> impl Iterator<Item = String> {
    std::iter::once(id.to_owned()).chain(view.ancestors(id).into_iter().map(|edge| edge.parent))
}

fn corridor(view: &Topology, old: &Edge, broken: &Edge) -> Vec<String> {
    view.ancestors(&old.child)
        .into_iter()
        .take_while(|edge| edge.parent != broken.parent)
        .map(|edge| edge.parent)
        .collect()
}

fn component<'a>(view: &'a Topology, head: &'a str) -> Vec<&'a str> {
    let mut nodes = vec![head];
    let mut index = 0;
    while let Some(&id) = nodes.get(index) {
        nodes.extend(view.nodes[id].children.iter().map(String::as_str));
        index += 1;
    }
    nodes
}

fn candidate_families(view: &Topology, heads: &[Edge]) -> Option<BTreeMap<String, Edge>> {
    let mut leaves = BTreeMap::new();
    for head in heads {
        for id in component(view, &head.child) {
            if view.nodes[id].children.is_empty() {
                leaves.insert(id.to_owned(), head.clone());
                if leaves.len() > LEAF_PROBES {
                    return None;
                }
            }
        }
    }
    Some(leaves)
}

fn successor(view: &Topology, heads: &[Edge], samples: &Samples) -> Option<(Edge, Edge)> {
    let family = candidate_families(view, heads)?;
    let mut leaves = Vec::new();
    for (id, head) in family {
        leaves.push((applied(samples, &id)?, id, head));
    }
    let (_, id, head) = leaves.into_iter().min()?;
    Some((view.edge(&id).or_else(|| view.retired(&id).cloned())?, head))
}

impl Server {
    pub(super) fn heartbeat_reply(&self, child: &str, generation: usize) -> Reply {
        let mut local = self.state.lock().unwrap();
        if local.phase != Phase::Waiting
            && !local.suspect
            && local.topology.attached(&self.id)
            && local.topology.accepts(child, &self.id, generation)
        {
            local.child_heartbeats.insert(
                Edge {
                    parent: self.id.clone(),
                    child: child.into(),
                    generation,
                },
                Instant::now(),
            );
            Reply::Ack
        } else {
            Reply::error("stale_heartbeat")
        }
    }

    fn child_heartbeat_timeout(&self) -> Duration {
        self.settings.rpc * (2 * MISSES + 1)
    }

    pub(super) async fn watch_children(&self) {
        loop {
            sleep(self.settings.rpc).await;
            let candidate = {
                let mut local = self.state.lock().unwrap();
                let view = local.topology.clone();
                if local.phase == Phase::Waiting || local.suspect || !view.attached(&self.id) {
                    local.child_heartbeats.clear();
                    continue;
                }
                let now = Instant::now();
                view.nodes[&self.id]
                    .children
                    .iter()
                    .filter_map(|child| {
                        let edge = view.edge(child).unwrap();
                        let last = *local.child_heartbeats.entry(edge.clone()).or_insert(now);
                        (now - last >= self.child_heartbeat_timeout()
                            && view.nodes[child].children.is_empty())
                        .then_some((edge, last))
                    })
                    .min_by_key(|(_, last)| *last)
                    .map(|(edge, _)| (edge, view.version() + 1, view.nodes[&view.root].addr))
            };
            if let Some((edge, version, root)) = candidate {
                if root == self.addr {
                    self.retire_leaf(edge, version).await;
                } else {
                    let request = Request::ReportMissingLeaf { edge, version };
                    let _: io::Result<Reply> = wire::rpc(root, &request, self.settings.rpc).await;
                }
            }
        }
    }

    pub(super) async fn retire_leaf(&self, edge: Edge, version: usize) -> Reply {
        let Ok(_admission) = self.admission.try_lock() else {
            return Reply::error("membership_busy");
        };
        let mut local = self.state.lock().unwrap();
        if local.topology.root != self.id {
            return Reply::error("leaf_retirement_requires_root");
        }
        let expired = edge.parent != self.id
            || local
                .child_heartbeats
                .get(&edge)
                .is_some_and(|last| last.elapsed() >= self.child_heartbeat_timeout());
        let change = Change::RetireLeaf { version, edge };
        if local.topology.changes().get(version.saturating_sub(1)) == Some(&change) {
            return Reply::Ack;
        }
        if !expired {
            return Reply::error("leaf_heartbeat_not_expired");
        }
        self.install_change(&mut local, &change)
            .map_or_else(Reply::error, |()| Reply::Ack)
    }

    pub(super) fn inspect(&self, id: &str, version: usize) -> Reply {
        let local = self.state.lock().unwrap();
        if id == self.id && local.topology.version() == version && local.phase != Phase::Waiting {
            Reply::Inspected {
                applied: local.replica.read().0,
            }
        } else {
            Reply::error("stale_inspection")
        }
    }

    async fn sample(&self, view: &Topology, ids: impl IntoIterator<Item = String>) -> Samples {
        let mut queries = JoinSet::new();
        let mut samples = BTreeMap::new();
        for id in ids.into_iter().collect::<BTreeSet<_>>() {
            if id == self.id {
                samples.insert(id.clone(), Some(self.inspect(&id, view.version())));
                continue;
            }
            let addr = view.nodes[&id].addr;
            let limit = self.settings.rpc;
            let request = Request::Inspect {
                id: id.clone(),
                version: view.version(),
            };
            queries.spawn(async move { (id, wire::rpc(addr, &request, limit).await.ok()) });
        }
        while let Some(Ok((id, result))) = queries.join_next().await {
            samples.insert(id, result);
        }
        samples
    }

    pub(super) async fn watch_parent(&self) {
        let mut incoming = None;
        let mut misses = 0;
        loop {
            sleep(self.settings.rpc).await;
            let view = self.topology();
            let path = view.ancestors(&self.id);
            let Some(old) = path.first() else {
                continue;
            };
            if incoming.as_ref() != Some(old) {
                incoming = Some(old.clone());
                misses = 0;
            }
            let attached = view.attached(&self.id);
            let request = Request::Heartbeat {
                from: self.id.clone(),
                generation: old.generation,
            };
            if attached
                && matches!(
                    wire::rpc(view.nodes[&old.parent].addr, &request, self.settings.rpc).await,
                    Ok(Reply::Ack)
                )
            {
                misses = 0;
            } else {
                misses = (misses + 1).min(MISSES);
            }
            {
                let mut local = self.state.lock().unwrap();
                if local.topology.ancestors(&self.id) != path {
                    continue;
                }
                local.suspect = misses == MISSES;
            }
            if misses < MISSES {
                continue;
            }
            let skip = usize::from(view.retired(&self.id).is_none());
            for broken in path.iter().skip(skip) {
                let request = Request::ReportOrphan {
                    old: old.clone(),
                    broken: broken.clone(),
                };
                if matches!(
                    wire::rpc(
                        view.nodes[&broken.parent].addr,
                        &request,
                        self.settings.rpc * 5
                    )
                    .await,
                    Ok(Reply::Ack)
                ) {
                    break;
                }
            }
        }
    }

    pub(super) async fn locate(&self, old: &Edge, savior: &str) -> Reply {
        let view = self.topology();
        if view.root != self.id {
            return Reply::error("repair_requires_root");
        }
        let Some(broken) = view.scope(old, savior) else {
            return Reply::error("orphan_scope_changed");
        };
        let live: Vec<_> = attached_path(&view, savior)
            .chain([old.child.clone()])
            .collect();
        let missing = corridor(&view, old, &broken);
        let samples = self
            .sample(&view, live.iter().chain(&missing).cloned())
            .await;
        if self.topology().version() == view.version()
            && live.iter().all(|id| applied(&samples, id).is_some())
            && missing
                .iter()
                .all(|id| matches!(samples.get(id), Some(None)))
        {
            Reply::RepairLocated { broken }
        } else {
            Reply::error("repair_path_unverified")
        }
    }

    pub(super) async fn register(&self, old: Edge, broken: Edge) -> Reply {
        if broken.parent != self.id
            || self.topology().scope(&old, &self.id).as_ref() != Some(&broken)
        {
            return Reply::error("orphan_scope_changed");
        }
        if self
            .reports
            .lock()
            .unwrap()
            .get(&broken)
            .is_some_and(|batch| batch.pending.iter().any(|(head, _)| head == &old))
        {
            return Reply::Ack;
        }
        let request = Request::LocateRepair {
            old: old.clone(),
            savior: self.id.clone(),
        };
        if !matches!(wire::rpc(self.root_addr(), &request, self.settings.rpc * 3).await,
            Ok(Reply::RepairLocated { broken: verified }) if verified == broken)
        {
            return Reply::error("repair_anchor_unverified");
        }
        let mut batches = self.reports.lock().unwrap();
        if !batches.contains_key(&broken) && batches.len() >= MAX_NODES {
            return Reply::error("repair_intake_full");
        }
        let batch = batches.entry(broken).or_insert_with(|| Batch {
            deadline: Instant::now() + WINDOW,
            pending: VecDeque::new(),
        });
        if !batch.pending.iter().any(|(head, _)| head == &old) {
            if batch.pending.len() >= MAX_NODES {
                return Reply::error("repair_intake_full");
            }
            batch.pending.push_back((old, Instant::now()));
        }
        Reply::Ack
    }

    pub(super) async fn run_batches(&self) {
        loop {
            sleep(WINDOW).await;
            let view = self.topology();
            let work = {
                let mut batches = self.reports.lock().unwrap();
                batches.retain(|broken, batch| {
                    batch
                        .pending
                        .retain(|(old, _)| view.scope(old, &self.id).as_ref() == Some(broken));
                    !batch.pending.is_empty()
                });
                let now = Instant::now();
                batches
                    .iter_mut()
                    .filter(|(_, batch)| batch.deadline <= now)
                    .min_by_key(|(_, batch)| batch.deadline)
                    .map(|(broken, batch)| {
                        let mut heads = Vec::new();
                        for _ in 0..batch.pending.len() {
                            let (edge, arrived) = batch.pending.pop_front().unwrap();
                            if arrived <= batch.deadline && heads.len() < HEADS {
                                heads.push(edge.clone());
                            }
                            batch.pending.push_back((edge, arrived));
                        }
                        let chosen: BTreeSet<_> = heads.iter().collect();
                        batch
                            .pending
                            .make_contiguous()
                            .sort_by_key(|(edge, _)| chosen.contains(edge));
                        batch.deadline = now + WINDOW;
                        (broken.clone(), heads)
                    })
            };
            if let Some((broken, heads)) = work
                && !heads.is_empty()
            {
                self.propose(&view, broken, heads).await;
            }
        }
    }

    async fn openings(&self, view: &Topology, broken: &Edge) -> Vec<String> {
        let mut level = vec![self.id.clone()];
        let mut left = SEARCH_NODES;
        let mut slots = Vec::new();
        for _ in 0..=SEARCH_DEPTH {
            level.truncate(left);
            if level.is_empty() {
                break;
            }
            left -= level.len();
            let samples = self.sample(view, level.iter().cloned()).await;
            let mut next = Vec::new();
            for id in level {
                if applied(&samples, &id).is_none() {
                    continue;
                }
                next.extend(
                    view.nodes[&id]
                        .children
                        .iter()
                        .filter(|child| view.edge(child).as_ref() != Some(broken))
                        .cloned(),
                );
                if view.vacancies(&id, broken) > 0 {
                    slots.push(id);
                }
            }
            level = next;
        }
        slots
    }

    async fn propose(&self, view: &Topology, broken: Edge, heads: Vec<Edge>) {
        let slots = self.openings(view, &broken).await;
        if slots.is_empty() {
            return;
        }
        let first = view.first_cut(&broken).is_none();
        let ids = heads
            .iter()
            .flat_map(|head| component(view, &head.child))
            .map(str::to_owned)
            .chain([view.root.clone()]);
        let samples = self.sample(view, ids).await;
        let heads: Vec<_> = heads
            .into_iter()
            .filter(|head| {
                component(view, &head.child)
                    .iter()
                    .all(|id| applied(&samples, id).is_some())
            })
            .collect();
        if heads.is_empty() {
            return;
        }
        let Some(watermark) = applied(&samples, &view.root) else {
            return;
        };
        let replacement = if first {
            let Some(chosen) = successor(view, &heads, &samples) else {
                return;
            };
            Some(chosen)
        } else {
            None
        };
        let cut = RepairCut {
            version: view.version() + 1,
            attempt: 0,
            broken,
            replacement: replacement.as_ref().map(|(edge, _)| edge.child.clone()),
            moves: Vec::new(),
            applied: watermark,
        };
        if let Some(cut) = plan(view, cut, &heads, &slots, replacement, &samples) {
            let request = Request::ProposeRepair {
                from: self.id.clone(),
                cut,
                heads,
                inspected: slots,
            };
            let _: io::Result<Reply> =
                wire::rpc(self.root_addr(), &request, self.settings.rpc * 20).await;
        }
    }

    pub(super) async fn commit_repair(
        &self,
        from: &str,
        mut cut: RepairCut,
        heads: Vec<Edge>,
        slots: Vec<String>,
    ) -> Reply {
        if self.topology().root != self.id {
            return Reply::error("repair_requires_root");
        }
        let Ok(_admission) = self.admission.try_lock() else {
            return Reply::error("membership_busy");
        };
        let before = self.topology();
        if before.changes().get(cut.version.saturating_sub(1)).is_some_and(|change| {
            matches!(change, Change::Repair(done) if done.version == cut.version && done.broken == cut.broken
                && done.replacement == cut.replacement && done.moves == cut.moves && done.applied == cut.applied)
        }) { return Reply::Ack; }
        if cut.version != before.version() + 1
            || cut.attempt != 0
            || cut.broken.parent != from
            || heads.is_empty()
            || heads.len() > HEADS
            || slots.len() > SEARCH_NODES
            || cut.moves.len() > HEADS + 1
            || before.version() >= REPAIR_LIMIT
            || heads.iter().collect::<BTreeSet<_>>().len() != heads.len()
            || heads
                .iter()
                .any(|head| before.scope(head, from).as_ref() != Some(&cut.broken))
            || before.with_repair(&cut).is_err()
        {
            return Reply::error("stale_or_invalid_repair_plan");
        }
        let mut live: BTreeSet<_> = attached_path(&before, from).collect();
        let mut missing = BTreeSet::new();
        for head in heads
            .iter()
            .filter(|head| cut.moves.iter().any(|a| a.old == **head))
        {
            missing.extend(corridor(&before, head, &cut.broken));
            live.extend(
                component(&before, &head.child)
                    .into_iter()
                    .map(str::to_owned),
            );
        }
        let first = before.first_cut(&cut.broken).is_none();
        let families = if first {
            candidate_families(&before, &heads)
        } else {
            Some(BTreeMap::new())
        };
        let Some(families) = families else {
            return Reply::error("replacement_scope_exceeds_budget");
        };
        let mut used = BTreeMap::<String, usize>::new();
        for a in &cut.moves {
            live.insert(a.old.child.clone());
            if cut.replacement.as_ref() != Some(&a.parent) {
                if !slots.contains(&a.parent)
                    || !before.attached(&a.parent)
                    || !std::iter::once(a.parent.clone())
                        .chain(
                            before
                                .ancestors(&a.parent)
                                .into_iter()
                                .take(SEARCH_DEPTH)
                                .map(|edge| edge.parent),
                        )
                        .any(|id| id == from)
                    || before.ancestors(&a.parent).contains(&cut.broken)
                {
                    return Reply::error("placement_outside_search_scope");
                }
                let used = used.entry(a.parent.clone()).or_default();
                *used += 1;
                if *used > before.vacancies(&a.parent, &cut.broken) {
                    return Reply::error("placement_slot_not_free");
                }
                live.extend(attached_path(&before, &a.parent));
            }
        }
        let samples = self
            .sample(
                &before,
                live.iter().chain(&missing).chain(families.keys()).cloned(),
            )
            .await;
        let replacement = if first {
            successor(&before, &heads, &samples)
        } else {
            None
        };
        if (first && replacement.is_none())
            || cut.replacement.as_deref()
                != replacement.as_ref().map(|(edge, _)| edge.child.as_str())
            || replacement.as_ref().is_some_and(|(edge, owner)| {
                !cut.moves.iter().any(|a| a.old == *edge)
                    || !cut.moves.iter().any(|a| a.old == *owner)
            })
            || cut.moves.iter().any(|a| {
                !heads.contains(&a.old)
                    && replacement.as_ref().is_none_or(|(edge, _)| a.old != *edge)
            })
            || live.iter().any(|id| applied(&samples, id).is_none())
            || missing
                .iter()
                .any(|id| !matches!(samples.get(id), Some(None)))
        {
            return Reply::error("repair_participants_unverified");
        }
        let transfers = {
            let mut local = self.state.lock().unwrap();
            if cut.applied > local.replica.read().0 {
                return Reply::error("repair_donor_prefix_unavailable");
            }
            let mut transfers = Vec::new();
            for a in &cut.moves {
                let after = applied(&samples, &a.old.child).unwrap().min(cut.applied);
                if cut.applied - after > SUFFIX_JOBS {
                    return Reply::error("repair_suffix_exceeds_budget");
                }
                let Some(jobs) = local.replica.suffix(after, cut.applied) else {
                    return Reply::error("repair_donor_gap");
                };
                let anchor = local
                    .replica
                    .applied_job(after)
                    .and_then(|job| {
                        local
                            .replica
                            .applied_result(&job.entry.key, job.entry.delta)
                            .ok()
                    })
                    .map(|(entry, result)| (entry.clone(), result));
                transfers.push((
                    before.nodes[&a.old.child].addr,
                    Suffix {
                        after,
                        anchor,
                        jobs: jobs.to_vec(),
                    },
                ));
            }
            local.attempt += 1;
            cut.attempt = local.attempt;
            local.hold = Some(Hold::Repair(cut.clone()));
            transfers
        };
        let request = Request::PrepareRepair {
            from: self.id.clone(),
            cut: cut.clone(),
        };
        let mut tasks = JoinSet::new();
        for (addr, suffix) in transfers {
            let limit = self.settings.rpc;
            let request = request.clone();
            tasks.spawn(async move {
                super::membership::send_transfer_to(limit, addr, &request, &suffix, REPAIR_BYTES)
                    .await
            });
        }
        let mut staged = true;
        while let Some(result) = tasks.join_next().await {
            staged &= matches!(result, Ok(Ok(Reply::Ack)));
        }
        if staged {
            let samples = self
                .sample(&before, live.iter().chain(&missing).cloned())
                .await;
            staged = live.iter().all(|id| applied(&samples, id).is_some())
                && missing
                    .iter()
                    .all(|id| matches!(samples.get(id), Some(None)));
        }
        let mut local = self.state.lock().unwrap();
        let held = matches!(local.hold.take(), Some(Hold::Repair(held)) if held == cut);
        if !staged || !held || local.topology.version() != before.version() {
            return Reply::error("repair_prepare_unavailable");
        }
        self.install_change(&mut local, &Change::Repair(cut))
            .map_or_else(Reply::error, |()| Reply::Ack)
    }

    pub(super) async fn receive_repair(
        &self,
        stream: &mut TcpStream,
        from: &str,
        cut: RepairCut,
    ) -> io::Result<Reply> {
        let view = self.topology();
        if from != view.root
            || cut.version != view.version() + 1
            || !cut.moves.iter().any(|a| a.old.child == self.id)
            || view.with_repair(&cut).is_err()
        {
            return Ok(Reply::error("invalid_repair_transfer_route"));
        }
        let suffix: Suffix = self.read_transfer(stream, REPAIR_BYTES).await?;
        let request = Request::CheckRepairHold {
            attempt: cut.attempt,
            cut: cut.clone(),
        };
        if !matches!(
            wire::rpc(self.root_addr(), &request, self.settings.rpc).await,
            Ok(Reply::Ack)
        ) {
            return Ok(Reply::error("repair_hold_missing"));
        }
        let mut local = self.state.lock().unwrap();
        if local.phase == Phase::Waiting
            || local.topology.version() != view.version()
            || local
                .stage
                .as_ref()
                .is_some_and(|stage| stage.attempt >= cut.attempt)
            || !suffix.matches(&local.replica, cut.applied)
        {
            return Ok(Reply::error("stale_repair_transfer"));
        }
        local.stage = Some(Stage {
            attempt: cut.attempt,
            data: StagedData::Repair(cut, suffix),
        });
        Ok(Reply::Ack)
    }
}

fn plan(
    view: &Topology,
    cut: RepairCut,
    heads: &[Edge],
    slots: &[String],
    replacement: Option<(Edge, Edge)>,
    samples: &Samples,
) -> Option<RepairCut> {
    let mut beam = vec![cut];
    let mut targets = slots.to_vec();
    if let Some((leaf, owner)) = &replacement {
        beam = slots
            .iter()
            .map(|parent| {
                let mut draft = beam[0].clone();
                draft.moves.push(Adoption {
                    old: leaf.clone(),
                    parent: parent.clone(),
                });
                draft
            })
            .collect();
        targets.push(leaf.child.clone());
        if !heads.contains(owner) {
            return None;
        }
    }
    let score = |draft: &RepairCut| {
        let mut queued_coverage = 0;
        for head in heads {
            queued_coverage <<= 1;
            queued_coverage |= u32::from(draft.moves.iter().any(|a| a.old == *head));
        }
        let mut occupancy = BTreeMap::<&str, usize>::new();
        let mut lag = 0;
        for a in &draft.moves {
            let count = occupancy.entry(&a.parent).or_default();
            *count += 1;
            if draft.replacement.as_ref() != Some(&a.parent)
                && *count > view.vacancies(&a.parent, &draft.broken)
            {
                return None;
            }
            let delta = draft
                .applied
                .saturating_sub(applied(samples, &a.old.child)?);
            if delta > SUFFIX_JOBS {
                return None;
            }
            lag += delta;
        }
        let (max_depth, depth_spread) = if draft.moves.is_empty() {
            view.shape(&draft.broken.parent)
        } else {
            view.with_repair(draft).ok()?.shape(&draft.broken.parent)
        };
        Some((
            Reverse(queued_coverage.count_ones()),
            max_depth,
            depth_spread,
            draft.moves.len(),
            lag,
            Reverse(queued_coverage),
        ))
    };
    let ordered = replacement
        .as_ref()
        .map(|(_, owner)| owner)
        .into_iter()
        .chain(
            heads
                .iter()
                .filter(|head| replacement.as_ref().is_none_or(|(_, owner)| *head != owner)),
        );
    for head in ordered {
        let mut options = Vec::new();
        for draft in beam {
            let already = draft.moves.iter().any(|a| a.old == *head);
            if !already {
                for parent in &targets {
                    let mut candidate = draft.clone();
                    candidate.moves.push(Adoption {
                        old: head.clone(),
                        parent: parent.clone(),
                    });
                    if let Some(rank) = score(&candidate) {
                        options.push((rank, candidate));
                    }
                }
            }
            let required = replacement.as_ref().is_some_and(|(_, owner)| owner == head);
            if (already || !required)
                && let Some(rank) = score(&draft)
            {
                options.push((rank, draft));
            }
        }
        options.sort_by_key(|(rank, _)| *rank);
        beam = options
            .into_iter()
            .take(BEAM)
            .map(|(_, draft)| draft)
            .collect();
    }
    beam.into_iter().find(|draft| !draft.moves.is_empty())
}
