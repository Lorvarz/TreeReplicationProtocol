use super::*;

const EVIDENCE_ROWS: usize = 100_000;

struct Cancellation {
    plan: Plan,
    pending: BTreeSet<Id>,
}

struct Cutover {
    plan: Plan,
    phase: Phase,
}

enum Phase {
    BeginSeal,
    Seal,
    Agree(Box<Proposal>),
    Install(Box<Proposal>),
    Release(Box<Decision>),
    Activate(Box<Decision>),
    Open(Box<Decision>),
    Complete,
}

impl Server {
    pub(super) async fn coordinate(&self) {
        let mut turn = self.id() as usize;
        let mut cutover: Option<Cutover> = None;
        let mut abandoned = Vec::<Cancellation>::new();
        let mut nominate = None::<Certificate>;
        loop {
            let next = (turn % self.dir.nodes.len()) as Id;
            turn = turn.wrapping_add(1);
            if let Some(cancel) = abandoned.iter_mut().find(|c| c.pending.contains(&next))
                && self.ack(next, Request::Cancel(cancel.plan.clone())).await
            {
                cancel.pending.remove(&next);
            }
            abandoned.retain(|c| !c.pending.is_empty());
            self.residual(next).await;
            if let Some(cut) = &mut cutover {
                self.advance(cut).await;
                if matches!(cut.phase, Phase::Complete) {
                    cutover = None;
                }
            } else {
                let (head, cert, free, suspect) = {
                    let l = self.local.lock().unwrap();
                    (
                        l.head.clone().filter(|_| l.opened),
                        l.nomination.clone(),
                        l.slot.is_none() && l.done.len() < MAX_PROOFS,
                        l.root_misses >= 3,
                    )
                };
                if let Some(cert) = cert {
                    let plan = Plan::Election(cert);
                    if free
                        && self.preflight_paths(plan.graph()).await
                        && self.ack(self.id(), Request::Fence(plan.clone())).await
                    {
                        cutover = Some(Cutover {
                            plan,
                            phase: Phase::BeginSeal,
                        });
                    }
                } else if let Some(head) = head {
                    if let Some(cert) = nominate.as_ref().filter(|c| c.value.old == head) {
                        self.ack(cert.value.graph.root(), Request::Nominate(cert.clone()))
                            .await;
                    } else if head.root() == self.id()
                        && free
                        && next > self.id()
                        && abandoned.len() < MAX_PROOFS
                    {
                        if let Some(plan) = self.pair(head, next).await {
                            if self.prepare_pair(&plan).await {
                                cutover = Some(Cutover {
                                    plan,
                                    phase: Phase::BeginSeal,
                                });
                            } else {
                                let pending: BTreeSet<_> = plan.graph().members().collect();
                                let mut cancel = Cancellation { pending, plan };
                                if self
                                    .ack(self.id(), Request::Cancel(cancel.plan.clone()))
                                    .await
                                {
                                    cancel.pending.remove(&self.id());
                                }
                                abandoned.push(cancel);
                            }
                        }
                    } else if head.scope.revision == 0
                        && head.voters().contains(&self.id())
                        && free
                        && suspect
                    {
                        nominate = self.elect(head, turn % 7 == 0).await;
                        if let Some(cert) = &nominate {
                            self.ack(cert.value.graph.root(), Request::Nominate(cert.clone()))
                                .await;
                        }
                    } else if nominate.as_ref().is_some_and(|c| c.value.old != head) {
                        nominate = None;
                    }
                }
            }
            sleep((self.dir.settings.rpc / 2).max(Duration::from_millis(25))).await;
        }
    }

    fn next_serial(&self) -> Option<u64> {
        let mut local = self.local.lock().unwrap();
        local.serial = local
            .serial
            .max(local.vote.promise.as_ref().map_or(0, |p| p.ballot.0))
            .checked_add(1)?;
        Some(local.serial)
    }

    async fn ack(&self, expected: Id, request: Request) -> bool {
        self.call(expected, request).await.is_some_and(|r| r.ack())
    }

    async fn elect(&self, old: Head, fallback: bool) -> Option<Certificate> {
        let voters = old.voters();
        let mut reporting = BTreeSet::new();
        for &voter in &voters {
            if self.ack(voter, Request::Scout(old.scope)).await {
                reporting.insert(voter);
            }
        }
        if reporting.len() < old.majority() || !reporting.contains(&self.id()) {
            return None;
        }
        if reporting.first() != Some(&self.id()) && !fallback {
            return None;
        }
        let ballot = Ballot(self.next_serial()?, self.id());
        let mut promises = Vec::new();
        for &voter in &reporting {
            if let Some(Response::Promise(p)) =
                self.call(voter, Request::Prepare(old.scope, ballot)).await
                && p.ballot == ballot
                && p.voter == voter
            {
                promises.push(p);
            }
        }
        if promises.len() < old.majority() {
            return None;
        }
        let value = if let Some((voter, (b, digest))) = promises
            .iter()
            .filter_map(|p| p.accepted.map(|a| (p.voter, a)))
            .max_by_key(|(_, (b, _))| *b)
        {
            let Some(Response::Value(value)) = self
                .call(voter, Request::AcceptedValue(old.scope, b, digest))
                .await
            else {
                return None;
            };
            if value.old != old || value.view() != digest || !value.checked(&self.dir) {
                return None;
            }
            value
        } else {
            let Some(Response::Anchor(anchor)) =
                self.call(self.id(), Request::Anchor(old.scope)).await
            else {
                return None;
            };
            if old.anchor != (anchor.through(), anchor.id()) {
                return None;
            }
            let mut qualified = Vec::new();
            let mut all = Vec::new();
            let mut rows: usize = 0;
            for child in reporting {
                let subtree = old.graph.subtree(child);
                let mut reports = Vec::new();
                let mut data = Vec::new();
                for member in subtree.iter().copied() {
                    let Some(Response::Evidence(e)) =
                        self.call(member, Request::Inspect(old.scope)).await
                    else {
                        break;
                    };
                    if e.scope != old.scope || e.assigned.is_some() {
                        return None;
                    }
                    rows = rows.checked_add(e.rows.len())?;
                    if rows > EVIDENCE_ROWS {
                        return None;
                    }
                    reports.push((
                        member,
                        e.frontier(),
                        commitment("qualification evidence", &e),
                    ));
                    data.push(e);
                }
                if reports.len() == subtree.len() {
                    qualified.push((child, reports));
                    all.extend(data);
                }
            }
            if qualified.len() < old.majority() {
                return None;
            }
            let winner = qualified
                .iter()
                .map(|r| r.0)
                .min_by_key(|&id| self.dir.priority(id))?;
            let frontier = all.iter().map(Evidence::frontier).max()?;
            history::reconstruct(old.scope, &anchor, frontier, &all, false)?;
            let members = qualified
                .iter()
                .flat_map(|(_, reports)| reports.iter().map(|r| r.0))
                .collect();
            let graph = self.dir.heap(winner, &members);
            let value = Election {
                old,
                qualified,
                graph,
            };
            if !value.checked(&self.dir) || !self.preflight_paths(&value.graph).await {
                return None;
            }
            value
        };
        {
            let mut local = self.local.lock().unwrap();
            if !self.suspects(&local, value.old.scope, self.id()) {
                return None;
            }
            if local
                .vote
                .proposed
                .is_some_and(|(b, v)| b >= ballot && (b, v) != (ballot, value.view()))
            {
                return None;
            }
            local.vote.proposed = Some((ballot, value.view()));
        }
        let mut accepted = Vec::new();
        for p in &promises {
            if self
                .ack(
                    p.voter,
                    Request::Accept(ballot, value.clone(), promises.clone()),
                )
                .await
            {
                accepted.push(p.voter);
            }
        }
        let cert = Certificate {
            value,
            ballot,
            accepted,
        };
        cert.checked(&self.dir).then_some(cert)
    }

    async fn pair(&self, a: Head, peer: Id) -> Option<Plan> {
        let Some(Response::Route(route)) = self.call(peer, Request::Status).await else {
            return None;
        };
        let (boot, manifest) = {
            let l = self.local.lock().unwrap();
            (l.boots[peer as usize]?, l.manifest?)
        };
        if route.manifest != manifest || !route.checked(&self.dir, peer, boot) {
            return None;
        }
        let b = route.head;
        if !b.checked(&self.dir)
            || b.root() != peer
            || a.scope.view == b.scope.view
            || a.graph.members().any(|m| b.graph.contains(m))
        {
            return None;
        }
        let root = [a.root(), b.root()]
            .into_iter()
            .min_by_key(|&r| self.dir.priority(r))?;
        let graph = self
            .dir
            .heap(root, &a.graph.members().chain(b.graph.members()).collect());
        let p = Pair {
            a,
            b,
            attempt: self.next_serial()?,
            graph,
        };
        p.checked(&self.dir).then_some(Plan::Pair(p))
    }

    async fn prepare_pair(&self, plan: &Plan) -> bool {
        let Plan::Pair(p) = plan else {
            return false;
        };
        let prospective = [&p.a, &p.b].into_iter().map(|h| {
            (
                h.scope.view,
                Covered {
                    through: h.anchor.0,
                    retired: None,
                },
            )
        });
        if history::cover(
            p.a.coverage.clone(),
            p.b.coverage.iter().copied().chain(prospective),
        )
        .is_none()
        {
            return false;
        }
        for head in [&p.a, &p.b] {
            for id in head.graph.members() {
                if !self.ack(id, Request::Own(plan.clone())).await {
                    return false;
                }
            }
        }
        let roots = [p.a.root(), p.b.root()];
        for id in roots
            .into_iter()
            .chain(p.graph.members().filter(|n| !roots.contains(n)))
        {
            if !self.ack(id, Request::Reserve(plan.clone())).await {
                return false;
            }
        }
        let mut keys = std::collections::HashSet::new();
        for head in [&p.a, &p.b] {
            let Some(Response::Evidence(e)) =
                self.call(head.root(), Request::PreSeal(plan.view())).await
            else {
                return false;
            };
            if e.scope != head.scope || e.assigned != Some(e.frontier()) || e.frontier() > MAX_ROWS
            {
                return false;
            }
            keys.extend(e.rows.into_iter().map(|r| r.entry.key));
        }
        keys.len() as State <= MAX_ROWS && self.preflight_paths(plan.graph()).await
    }

    async fn preflight_paths(&self, graph: &crate::split::Graph) -> bool {
        for id in graph.members() {
            if !self.ack(id, Request::CheckPaths(graph.clone())).await {
                return false;
            }
        }
        true
    }

    async fn residual(&self, peer: Id) {
        let (view, root, known, should_check) = {
            let l = self.local.lock().unwrap();
            let Some(h) = &l.head else {
                return;
            };
            if !l.opened || l.slot.is_some() || h.root() != self.id() {
                return;
            }
            (
                h.scope.view,
                h.root(),
                l.transfers.get(&h.scope.view).cloned(),
                h.scope.revision == 0,
            )
        };
        if let Some((cert, decision)) = known {
            if peer != root
                && cert.value.old.graph.contains(peer)
                && !cert.value.graph.contains(peer)
            {
                self.ack(peer, Request::Prune(cert, decision)).await;
            }
        } else if should_check
            && peer != root
            && let Some(Response::Transfer(cert, decision)) =
                self.call(peer, Request::Transfer(view)).await
            && cert.checked(&self.dir)
            && cert.value.old.root() == self.id()
            && cert.value.old.scope.view == view
        {
            let _drained = self.output.write().await;
            let mut l = self.local.lock().unwrap();
            self.prune(&mut l, root, cert, decision);
        }
    }

    async fn advance(&self, cutover: &mut Cutover) {
        let plan = &cutover.plan;
        let view = plan.view();
        let graph = plan.graph();
        match &cutover.phase {
            Phase::BeginSeal => {
                let roots = match plan {
                    Plan::Pair(p) => vec![p.a.root(), p.b.root()],
                    Plan::Election(_) => vec![plan.coordinator()],
                };
                if matches!(plan, Plan::Election(_))
                    && !self
                        .ack(plan.coordinator(), Request::Fence(plan.clone()))
                        .await
                {
                    return;
                }
                let mut all = true;
                for id in roots
                    .iter()
                    .copied()
                    .chain(graph.members().filter(|n| !roots.contains(n)))
                {
                    all &= self.ack(id, Request::Fence(plan.clone())).await;
                }
                if all {
                    cutover.phase = Phase::Seal;
                }
            }
            Phase::Seal => {
                if let Some(proposal) = self.seal(plan).await {
                    cutover.phase = if matches!(plan, Plan::Pair(_)) {
                        Phase::Agree(Box::new(proposal))
                    } else {
                        Phase::Install(Box::new(proposal))
                    };
                }
            }
            Phase::Agree(proposal) => {
                let Plan::Pair(p) = plan else {
                    return;
                };
                if self
                    .ack(p.a.root(), Request::Agree(view, (**proposal).clone()))
                    .await
                    && self
                        .ack(p.b.root(), Request::Agree(view, (**proposal).clone()))
                        .await
                {
                    cutover.phase = Phase::Install(proposal.clone());
                }
            }
            Phase::Install(proposal) => {
                let mut all = true;
                for id in graph.members() {
                    all &= self
                        .ack(
                            id,
                            Request::Install(
                                view,
                                proposal.decision.clone(),
                                proposal.target.clone(),
                            ),
                        )
                        .await;
                }
                if all {
                    let decision = Box::new(proposal.decision.clone());
                    cutover.phase = if matches!(plan, Plan::Election(_)) {
                        Phase::Release(decision)
                    } else {
                        Phase::Activate(decision)
                    };
                }
            }
            Phase::Release(decision) => {
                let Plan::Election(cert) = plan else {
                    return;
                };
                if !self
                    .ack(
                        plan.coordinator(),
                        Request::Release(cert.clone(), (**decision).clone()),
                    )
                    .await
                {
                    return;
                }
                for id in graph.members().filter(|&id| id != plan.coordinator()) {
                    if !self
                        .ack(id, Request::Release(cert.clone(), (**decision).clone()))
                        .await
                    {
                        return;
                    }
                }
                cutover.phase = Phase::Activate(decision.clone());
            }
            Phase::Activate(decision) => {
                let mut queue = vec![graph.root()];
                let mut i = 0;
                while let Some(id) = queue.get(i).copied() {
                    if !self.ack(id, Request::CheckPaths(graph.clone())).await
                        || !self.ack(id, Request::Activate(view, decision.id())).await
                    {
                        return;
                    }
                    queue.extend(graph.children(id));
                    i += 1;
                }
                cutover.phase = Phase::Open(decision.clone());
            }
            Phase::Open(decision) => {
                let root = graph.root();
                for id in graph.members().filter(|&n| n != root).chain([root]) {
                    if !self.ack(id, Request::Open(view, decision.id())).await {
                        return;
                    }
                }
                cutover.phase = Phase::Complete;
            }
            Phase::Complete => (),
        }
    }

    async fn seal(&self, plan: &Plan) -> Option<Proposal> {
        let mut checked = Vec::new();
        let mut input = Vec::new();
        let mut total = 0_usize;
        let sources = match plan {
            Plan::Election(c) => vec![(
                &c.value.old,
                c.value.graph.members().collect::<Vec<_>>(),
                plan.coordinator(),
                false,
            )],
            Plan::Pair(p) => vec![
                (&p.a, p.a.graph.members().collect(), p.a.root(), true),
                (&p.b, p.b.graph.members().collect(), p.b.root(), true),
            ],
        };
        for (head, members, donor, merge) in sources {
            let Some(Response::Anchor(anchor)) =
                self.call(donor, Request::FrozenAnchor(plan.view())).await
            else {
                return None;
            };
            if head.anchor != (anchor.through(), anchor.id()) {
                return None;
            }
            let mut reports = Vec::new();
            let mut assigned = None;
            for member in members {
                let Some(Response::Evidence(e)) =
                    self.call(member, Request::Fenced(plan.view())).await
                else {
                    return None;
                };
                total = total.checked_add(e.rows.len())?;
                if total > EVIDENCE_ROWS {
                    return None;
                }
                if merge && member == head.root() {
                    assigned = Some(e.assigned?);
                } else if e.assigned.is_some() {
                    return None;
                }
                checked.push((member, commitment("fenced evidence", &e)));
                reports.push(e);
            }
            let frontier = if merge {
                assigned?
            } else {
                let Plan::Election(c) = plan else {
                    return None;
                };
                reports
                    .iter()
                    .map(Evidence::frontier)
                    .chain(
                        c.value
                            .qualified
                            .iter()
                            .flat_map(|r| r.1.iter().map(|r| r.1)),
                    )
                    .max()?
            };
            input.push(history::reconstruct(
                head.scope, &anchor, frontier, &reports, merge,
            )?);
        }
        checked.sort_by_key(|r| r.0);
        let candidate = self.derive(plan, &input, checked)?;
        (serde_json::to_vec(&Request::Agree(plan.view(), candidate.clone()))
            .ok()?
            .len()
            <= transport::MAX_BODY)
            .then_some(candidate)
    }
}
