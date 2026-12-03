use super::{
    Directory, Graph, Head, Id, Scope, View,
    control::*,
    digest::{Digest, commitment},
    history::{self, Covered, Evidence, Image, MAX_PROOFS, MAX_ROWS},
    transport::{self, Birth, Incoming, Link, Peer},
};
use crate::{
    cli,
    protocol::State,
    replica::{Counter, Job, NO_CALLBACK, Replica},
    topology::{Topology, valid_id},
    wire,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{RwLock, Semaphore},
    task::JoinSet,
    time::{Instant, sleep},
};

mod coordinator;

#[derive(Default)]
struct Vote {
    promise: Option<Promise>,
    accepted: Option<(Ballot, Election)>,
    proposed: Option<(Ballot, View)>,
}

struct Slot {
    plan: Plan,
    frozen: bool,
    agreed: Option<Digest>,
    installed: Option<Digest>,
    publication: Option<Box<Publication>>,
    frontier: Option<State>,
    active: bool,
}

struct Local {
    boots: Vec<Option<Birth>>,
    manifest: Option<Digest>,
    confirmed: bool,
    genesis: bool,
    head: Option<Head>,
    opened: bool,
    attached: Option<Instant>,
    root_misses: u8,
    highest: State,
    anchor: Image,
    replica: Replica,
    vote: Vote,
    slot: Option<Slot>,
    done: BTreeMap<View, (Id, Digest)>,
    publications: BTreeMap<View, Box<Publication>>,
    transfers: BTreeMap<View, (Certificate, Decision)>,
    cancelled: BTreeMap<Id, u64>,
    nomination: Option<Certificate>,
    serial: u64,
}

struct Server {
    dir: Directory,
    me: Peer,
    link: Link,
    local: Mutex<Local>,
    output: RwLock<()>,
    receives: Semaphore,
    bulk: Semaphore,
    result_turn: AtomicUsize,
}

pub async fn run(topology: Topology, id: String) -> io::Result<()> {
    let dir = Directory::new(&topology).map_err(io::Error::other)?;
    let index = dir
        .id(&id)
        .ok_or_else(|| io::Error::other("unknown split node"))?;
    let addr = dir.node(index).unwrap().addr;
    let listener = TcpListener::bind(addr).await?;
    let me = Peer {
        id: index,
        boot: transport::birth(),
    };
    let mut boots = vec![None; dir.nodes.len()];
    boots[index as usize] = Some(me.boot);
    let server = Arc::new(Server {
        dir,
        me,
        link: Link::new(),
        output: RwLock::new(()),
        receives: Semaphore::new(256),
        bulk: Semaphore::new(4),
        result_turn: AtomicUsize::new(0),
        local: Mutex::new(Local {
            boots,
            manifest: None,
            confirmed: false,
            genesis: false,
            head: None,
            opened: false,
            attached: None,
            root_misses: 0,
            highest: 0,
            anchor: Image(Vec::new()),
            replica: Replica::new(Box::<Counter>::default()),
            vote: Vote::default(),
            slot: None,
            done: BTreeMap::new(),
            publications: BTreeMap::new(),
            transfers: BTreeMap::new(),
            cancelled: BTreeMap::new(),
            nomination: None,
            serial: 0,
        }),
    });
    let maintenance = server.maintain(id, addr);
    let coordination = server.coordinate();
    tokio::pin!(maintenance, coordination);
    let mut tasks = JoinSet::new();
    loop {
        tokio::select! {
            result = &mut maintenance => return result,
            _ = &mut coordination => return Err(io::Error::other("coordination stopped")),
            _ = tasks.join_next(), if !tasks.is_empty() => {},
            r = listener.accept() => {
                let (stream, source) = r?;
                if tasks.len() < 512 {
                    let server = Arc::clone(&server);
                    tasks.spawn(async move { server.handle(stream, source).await; });
                }
            }
        }
    }
}

impl Server {
    fn id(&self) -> Id {
        self.me.id
    }
    fn ready(&self, local: &Local) -> bool {
        let Some(head) = &local.head else {
            return false;
        };
        (local.opened || local.slot.as_ref().is_some_and(|x| x.active))
            && !local
                .slot
                .as_ref()
                .is_some_and(|slot| slot.frozen && !slot.active)
            && (head.root() == self.id()
                || local
                    .attached
                    .is_some_and(|t| t.elapsed() < self.dir.path_limit()))
    }

    fn source_ok(&self, local: &Local, head: &Head) -> bool {
        local.head.as_ref() == Some(head) && local.opened
    }

    fn route(&self, local: &Local) -> Response {
        let head = local.head.as_ref().unwrap();
        Response::Route(Discovery {
            head: head.clone(),
            manifest: local.manifest.unwrap(),
            boots: local.boots.iter().copied().collect::<Option<_>>().unwrap(),
            publication: local.publications.get(&head.scope.view).cloned(),
            residual: (head.scope.revision != 0)
                .then(|| local.transfers.get(&head.scope.view).cloned().map(Box::new))
                .flatten(),
        })
    }

    async fn handle(&self, mut stream: TcpStream, source: SocketAddr) {
        let short = self.dir.probe_limit();
        let Ok(incoming) = wire::recv::<Incoming>(&mut stream, short).await else {
            return;
        };
        let header = match incoming {
            Incoming::Verify(header) => {
                let ok = self.link.verified_outgoing(header, source, &self.dir);
                let _ = wire::send(&mut stream, &ok, short).await;
                return;
            }
            Incoming::Call(h) => h,
        };
        if header.config != self.dir.config
            || header.to != self.id()
            || header.recipient.is_some_and(|b| b != self.me.boot)
        {
            return;
        }
        let Ok(_received) = self.receives.try_acquire() else {
            return;
        };
        if header.from.is_some() && !Link::verify(header, source, &self.dir).await {
            return;
        }
        if header.from.is_none() && header.size > wire::MAX_FRAME as u32 {
            return;
        }
        let Ok(_bulk) = self
            .bulk
            .try_acquire_many(if header.size as usize > wire::MAX_FRAME {
                1
            } else {
                0
            })
        else {
            return;
        };
        let limit = if header.size as usize > wire::MAX_FRAME {
            self.bulk_limit()
        } else {
            short
        };
        let Ok(request) = Link::receive::<Request>(&mut stream, header, limit).await else {
            return;
        };
        let peer = header.from;
        if let Some(from) = peer {
            let mut local = self.local.lock().unwrap();
            let Some(boot) = local.boots.get_mut(from.id as usize) else {
                return;
            };
            if matches!(request, Request::Boot) && boot.is_none() {
                *boot = Some(from.boot);
            }
            if *boot != Some(from.boot)
                || (header.recipient.is_none() && !matches!(request, Request::Boot))
            {
                return;
            }
        }
        let id = peer.map(|p| p.id);
        if let (Some(_), Request::CheckPaths(graph)) = (id, &request) {
            let r = if self.paths(graph).await {
                Response::Ack
            } else {
                Response::err("path_unavailable")
            };
            let _ = Link::answer(&mut stream, header, self.me, &r, short).await;
            return;
        }
        if let (None, Request::Modify(scope, _, _)) = (id, &request)
            && !self.result_path(*scope).await
        {
            let _permit = self.output.read().await;
            let _ = Link::answer(
                &mut stream,
                header,
                self.me,
                &Response::err("no_result_path"),
                short,
            )
            .await;
            return;
        }
        let transition = matches!(
            request,
            Request::Reserve(_)
                | Request::Cancel(_)
                | Request::Fence(_)
                | Request::Install(..)
                | Request::Activate(..)
                | Request::Open(..)
                | Request::Release(..)
                | Request::Prune(..)
        );
        if transition {
            if let (Some(from), Request::Activate(view, decision)) = (id, &request)
                && !self.activation_path(from, *view, *decision).await
            {
                let _ = Link::answer(
                    &mut stream,
                    header,
                    self.me,
                    &Response::err("parent_not_active"),
                    short,
                )
                .await;
                return;
            }
            let response = {
                let _drained = self.output.write().await;
                self.respond(id, request)
            };
            let _ = Link::answer(&mut stream, header, self.me, &response, short).await;
        } else if matches!(
            request,
            Request::Inspect(_)
                | Request::Anchor(_)
                | Request::FrozenAnchor(_)
                | Request::Fenced(_)
                | Request::PreSeal(_)
                | Request::Agree(..)
        ) {
            let Ok(_reply_buffer) =
                self.bulk
                    .try_acquire_many(if header.size as usize > wire::MAX_FRAME {
                        0
                    } else {
                        1
                    })
            else {
                return;
            };
            let _permit = if matches!(
                request,
                Request::Inspect(_) | Request::Anchor(_) | Request::PreSeal(_)
            ) {
                Some(self.output.read().await)
            } else {
                None
            };
            let response = self.respond(id, request);
            let _ = Link::answer(&mut stream, header, self.me, &response, self.bulk_limit()).await;
        } else {
            let _permit = self.output.read().await;
            let response = self.respond(id, request);
            let _ = Link::answer(&mut stream, header, self.me, &response, short).await;
        }
    }

    fn bulk_limit(&self) -> Duration {
        self.dir.probe_limit().max(Duration::from_secs(4))
    }

    async fn call(&self, to: Id, request: Request) -> Option<Response> {
        if to == self.id() {
            if let Request::CheckPaths(graph) = request {
                return self.paths(&graph).await.then_some(Response::Ack);
            }
            if let Request::Activate(view, decision) = &request
                && !self.activation_path(to, *view, *decision).await
            {
                return None;
            }
            let _permit = self.output.write().await;
            return Some(self.respond(Some(to), request));
        }
        self.remote(to, request).await
    }

    async fn remote(&self, to: Id, request: Request) -> Option<Response> {
        let boot = self
            .local
            .lock()
            .unwrap()
            .boots
            .get(to as usize)
            .copied()
            .flatten();
        let limit = match request {
            Request::Inspect(_)
            | Request::Anchor(_)
            | Request::FrozenAnchor(_)
            | Request::Fenced(_)
            | Request::PreSeal(_)
            | Request::Agree(..)
            | Request::Install(..) => self.bulk_limit() * 2,
            Request::Activate(..) => self.dir.probe_limit() * 3,
            Request::CheckPaths(_) => self.dir.probe_limit() * (self.dir.fanout as u32 + 3),
            _ => self.dir.probe_limit(),
        };
        let (peer, reply) = self
            .link
            .call(&self.dir, Some(self.me), to, boot, &request, limit)
            .await
            .ok()?;
        let mut local = self.local.lock().unwrap();
        let pinned = &mut local.boots[to as usize];
        if matches!(request, Request::Boot) && pinned.is_none() {
            *pinned = Some(peer.boot);
        }
        (*pinned == Some(peer.boot)).then_some(reply)
    }

    fn respond(&self, from: Option<Id>, request: Request) -> Response {
        let mut local = self.local.lock().unwrap();
        let active = self.ready(&local);
        let id = self.id();
        let Some(from) = from else {
            return self.client_request(&mut local, request, active);
        };
        let root = self.dir.genesis.root();
        match request {
            Request::Boot => Response::Boot,
            Request::Confirm(boots) if from == root => {
                if local
                    .boots
                    .iter()
                    .copied()
                    .eq(boots.iter().copied().map(Some))
                {
                    let identity = commitment("boot enrollment", &(self.dir.config, &boots));
                    if local.manifest.is_none_or(|m| m == identity) {
                        local.manifest = Some(identity);
                        local.confirmed = true;
                        return Response::Ack;
                    }
                }
                Response::err("unverified_enrollment")
            }
            Request::Genesis(manifest)
                if local.genesis && local.manifest == Some(manifest) && id == root =>
            {
                Response::Genesis(local.boots.iter().copied().collect::<Option<_>>().unwrap())
            }
            Request::Status
                if active
                    && local.opened
                    && local.head.as_ref().is_some_and(|h| h.root() == id) =>
            {
                self.route(&local)
            }
            Request::Own(plan)
                if plan.checked(&self.dir)
                    && plan.coordinator() == from
                    && plan.source(id).is_some_and(|h| self.source_ok(&local, h)) =>
            {
                Response::Ack
            }
            Request::Transfer(view) => local.transfers.get(&view).map_or_else(
                || Response::err("no_transfer"),
                |(c, d)| Response::Transfer(c.clone(), d.clone()),
            ),
            Request::Sync(scope, after) if active => {
                let head = local.head.as_ref().unwrap();
                if head.scope != scope || head.graph.parent(from) != Some(id) {
                    return Response::err("stale_edge");
                }
                let applied = local.replica.read().0;
                let limit = after.saturating_add(16).min(applied);
                let rows = local
                    .replica
                    .suffix(after, limit)
                    .unwrap_or_default()
                    .iter()
                    .map(|job| job.entry.clone())
                    .collect();
                Response::Sync(scope, local.highest.max(applied), rows)
            }
            Request::Scout(scope) if self.suspects(&local, scope, from) => Response::Ack,
            Request::Inspect(scope) | Request::Anchor(scope)
                if local
                    .head
                    .as_ref()
                    .is_some_and(|h| h.scope == scope && h.voters().contains(&from))
                    && local.opened
                    && !local.slot.as_ref().is_some_and(|s| s.frozen) =>
            {
                if matches!(request, Request::Anchor(_)) {
                    Response::Anchor(local.anchor.clone())
                } else {
                    Response::Evidence(Evidence::capture(
                        &local.replica,
                        scope,
                        &local.anchor,
                        local.head.as_ref().unwrap().root() == id,
                    ))
                }
            }
            Request::Prepare(scope, ballot) if ballot.1 == from => {
                self.prepare(&mut local, scope, ballot)
            }
            Request::AcceptedValue(scope, ballot, view)
                if local
                    .head
                    .as_ref()
                    .is_some_and(|h| h.scope == scope && h.voters().contains(&from)) =>
            {
                match &local.vote.accepted {
                    Some((b, v)) if *b == ballot && v.view() == view => Response::Value(v.clone()),
                    _ => Response::err("acceptance_unavailable"),
                }
            }
            Request::Accept(ballot, value, promises) if ballot.1 == from => {
                self.accept(&mut local, ballot, value, promises)
            }
            Request::Nominate(cert)
                if cert.ballot.1 == from
                    && cert.checked(&self.dir)
                    && cert.value.graph.root() == id =>
            {
                let plan = Plan::Election(cert.clone());
                if self.source_ok(&local, &cert.value.old)
                    && local.slot.as_ref().is_none_or(|s| s.plan.same(&plan))
                    && local
                        .nomination
                        .as_ref()
                        .is_none_or(|c| c.value.view() == cert.value.view())
                {
                    local.nomination = Some(cert);
                    Response::Ack
                } else {
                    Response::err("takeover_unavailable")
                }
            }
            Request::Path(graph, at)
                if at == id
                    && graph.checked(&self.dir)
                    && (graph.parent(from) == Some(id) || graph.parent(id) == Some(from)) =>
            {
                Response::Ack
            }
            Request::Reserve(plan)
                if matches!(plan, Plan::Pair(_))
                    && plan.checked(&self.dir)
                    && from == plan.coordinator() =>
            {
                self.reserve(&mut local, plan)
            }
            Request::Cancel(plan)
                if matches!(plan, Plan::Pair(_))
                    && plan.checked(&self.dir)
                    && from == plan.coordinator() =>
            {
                self.cancel(&mut local, &plan)
            }
            Request::Fence(plan) if plan.checked(&self.dir) && from == plan.coordinator() => {
                self.fence(&mut local, plan)
            }
            Request::Fenced(view)
                if local.slot.as_ref().is_some_and(|s| {
                    s.plan.view() == view
                        && s.frozen
                        && s.installed.is_none()
                        && s.plan.coordinator() == from
                }) =>
            {
                let head = local.head.as_ref().unwrap();
                Response::Evidence(Evidence::capture(
                    &local.replica,
                    head.scope,
                    &local.anchor,
                    head.root() == id,
                ))
            }
            Request::FrozenAnchor(view)
                if local.slot.as_ref().is_some_and(|s| {
                    s.plan.view() == view
                        && s.frozen
                        && s.installed.is_none()
                        && s.plan.coordinator() == from
                }) =>
            {
                Response::Anchor(local.anchor.clone())
            }
            Request::Agree(view, proposal) => self.agree(&mut local, from, view, proposal),
            Request::PreSeal(view)
                if local.slot.as_ref().is_some_and(|s| {
                    s.plan.view() == view && !s.frozen && s.plan.coordinator() == from
                }) && local.head.as_ref().is_some_and(|h| h.root() == id) =>
            {
                Response::Evidence(Evidence::capture(
                    &local.replica,
                    local.head.as_ref().unwrap().scope,
                    &local.anchor,
                    true,
                ))
            }
            Request::ResultPath(scope)
                if active
                    && local.head.as_ref().is_some_and(|h| {
                        h.scope == scope && h.root() == from && h.graph.leaves().any(|n| n == id)
                    }) =>
            {
                Response::Ack
            }
            Request::Install(view, decision, image) => {
                self.install(&mut local, from, view, decision, image)
            }
            Request::Activate(view, decision) => self.activate(&mut local, from, view, decision),
            Request::ActiveParent(view, decision)
                if active
                    && local.head.as_ref().is_some_and(|h| {
                        h.scope.view == view && h.graph.parent(from) == Some(id)
                    })
                    && (local
                        .slot
                        .as_ref()
                        .is_some_and(|s| s.active && s.installed == Some(decision))
                        || local.done.get(&view).is_some_and(|(_, d)| *d == decision)) =>
            {
                Response::Ack
            }
            Request::Open(view, decision) => self.open(&mut local, from, view, decision),
            Request::Release(cert, decision) => self.release(&mut local, from, cert, decision),
            Request::Prune(cert, decision) => self.prune(&mut local, from, cert, decision),
            _ => Response::err("invalid_control"),
        }
    }

    fn client_request(&self, local: &mut Local, request: Request, active: bool) -> Response {
        if !active {
            return Response::err("not_ready");
        }
        let head = local.head.as_ref().unwrap();
        let id = self.id();
        let is_leaf = head.graph.leaves().any(|n| n == id);
        match request {
            Request::Discover if head.root() == id && local.opened => self.route(local),
            Request::Prove(scope, prior, floor, pending)
                if scope == head.scope && head.root() == id && local.opened =>
            {
                let ok = prior == scope.view
                    || head
                        .coverage
                        .iter()
                        .find(|(v, _)| *v == prior)
                        .is_some_and(|(_, p)| {
                            p.through >= floor
                                && (p.retired.is_some()
                                    || pending.is_none_or(|(key, delta)| {
                                        head.exact_predecessor == Some(prior)
                                            && local.anchor.covers_key(p.through, &key, delta)
                                    }))
                        });
                if ok {
                    Response::Ack
                } else {
                    Response::err("history_not_covered")
                }
            }
            Request::Modify(scope, key, delta)
                if scope == head.scope
                    && head.root() == id
                    && local.opened
                    && valid_id(&key.client) =>
            {
                if local.replica.assigned() >= MAX_ROWS {
                    match local.replica.applied_result(&key, delta) {
                        Ok(_) => return Response::Ack,
                        Err("sequence_conflict") => return Response::err("sequence_conflict"),
                        Err(_) => return Response::err("history_capacity"),
                    }
                }
                match local.replica.assign(key, delta, NO_CALLBACK) {
                    Ok(_) => {
                        if let Some(job) = local.replica.next() {
                            local.replica.apply_next(&job.entry);
                        }
                        Response::Ack
                    }
                    Err(e) => Response::err(e),
                }
            }
            Request::Fetch(scope, key, delta, observed)
                if scope == head.scope
                    && is_leaf
                    && valid_id(&key.client)
                    && observed.is_none_or(|(v, f)| head.covers(v, f)) =>
            {
                local
                    .replica
                    .applied_result(&key, delta)
                    .map_or_else(Response::err, |(row, value)| {
                        Response::Result(scope, row.clone(), value)
                    })
            }
            Request::Read(scope, floor, strict, observed)
                if scope == head.scope
                    && is_leaf
                    && observed.is_none_or(|(v, f)| floor >= f && head.covers(v, f)) =>
            {
                let (state, value) = local.replica.read();
                if state >= floor && (!strict || state >= local.highest) {
                    Response::Read(scope, state, value)
                } else {
                    Response::err("not_ready")
                }
            }
            _ => Response::err("stale_route"),
        }
    }

    fn suspects(&self, local: &Local, scope: Scope, from: Id) -> bool {
        local.root_misses >= 3
            && local.opened
            && local.head.as_ref().is_some_and(|h| {
                h.scope == scope
                    && h.scope.revision == 0
                    && h.voters().contains(&self.id())
                    && h.voters().contains(&from)
            })
            && !local.slot.as_ref().is_some_and(|s| s.frozen)
    }

    fn prepare(&self, local: &mut Local, scope: Scope, ballot: Ballot) -> Response {
        if ballot.0 == 0 || local.head.as_ref().is_none_or(|h| h.scope != scope) {
            return Response::err("invalid_ballot");
        }
        if let Some(p) = &local.vote.promise {
            if p.ballot == ballot {
                return Response::Promise(p.clone());
            }
            if p.ballot > ballot {
                return Response::err("promised_higher");
            }
        }
        if !self.suspects(local, scope, ballot.1) {
            return Response::err("no_local_suspicion");
        }
        let p = Promise {
            voter: self.id(),
            ballot,
            accepted: local.vote.accepted.as_ref().map(|(b, v)| (*b, v.view())),
        };
        local.vote.promise = Some(p.clone());
        Response::Promise(p)
    }

    fn accept(
        &self,
        local: &mut Local,
        ballot: Ballot,
        value: Election,
        promises: Vec<Promise>,
    ) -> Response {
        if local.head.as_ref() != Some(&value.old) || !value.checked(&self.dir) {
            return Response::err("invalid_elected_value");
        }
        if let Some((b, v)) = &local.vote.accepted {
            if *b == ballot {
                return if v == &value {
                    Response::Ack
                } else {
                    Response::err("conflicting_ballot")
                };
            }
        }
        let voters = value.old.voters();
        let valid = promises.len() >= value.old.majority()
            && promises.windows(2).all(|p| p[0].voter < p[1].voter)
            && promises.iter().all(|p| {
                p.ballot == ballot
                    && voters.contains(&p.voter)
                    && p.accepted.is_none_or(|(b, _)| b < ballot)
            })
            && promises
                .iter()
                .filter_map(|p| p.accepted)
                .max_by_key(|p| p.0)
                .is_none_or(|(_, v)| v == value.view())
            && local
                .vote
                .promise
                .as_ref()
                .is_some_and(|p| p.ballot == ballot && promises.contains(p));
        if !valid || !self.suspects(local, value.old.scope, ballot.1) {
            return Response::err("invalid_promises");
        }
        local.vote.accepted = Some((ballot, value));
        Response::Ack
    }

    async fn paths(&self, graph: &Graph) -> bool {
        if !graph.checked(&self.dir) || !graph.contains(self.id()) {
            return false;
        }
        let neighbors = graph
            .parent(self.id())
            .into_iter()
            .chain(graph.children(self.id()));
        for to in neighbors {
            if !self
                .remote(to, Request::Path(graph.clone(), to))
                .await
                .is_some_and(|r| r.ack())
            {
                return false;
            }
        }
        true
    }

    async fn result_path(&self, scope: Scope) -> bool {
        let leaves: Vec<_> = {
            let l = self.local.lock().unwrap();
            let Some(h) = l
                .head
                .as_ref()
                .filter(|h| h.scope == scope && h.root() == self.id())
            else {
                return false;
            };
            if !l.opened || !self.ready(&l) {
                return false;
            }
            h.graph.leaves().collect()
        };
        let batch = leaves.len().min(4);
        let turn = self.result_turn.fetch_add(batch, Ordering::Relaxed) % leaves.len();
        for leaf in (0..batch).map(|i| leaves[(turn + i) % leaves.len()]) {
            if leaf == self.id()
                || self
                    .remote(leaf, Request::ResultPath(scope))
                    .await
                    .is_some_and(|r| r.ack())
            {
                return true;
            }
        }
        false
    }

    async fn maintain(&self, id: String, addr: SocketAddr) -> io::Result<()> {
        let mut ready = false;
        loop {
            if self.local.lock().unwrap().head.is_none() {
                self.bootstrap().await;
            }
            if !ready {
                let _permit = self.output.read().await;
                let live = {
                    let l = self.local.lock().unwrap();
                    l.opened && self.ready(&l)
                };
                if live {
                    cli::ready(&id, addr)?;
                    ready = true;
                }
            }
            self.sync().await;
            sleep((self.dir.settings.rpc / 5).max(Duration::from_millis(10))).await;
        }
    }

    async fn bootstrap(&self) {
        let unknown: Vec<Id> = {
            let l = self.local.lock().unwrap();
            self.dir
                .ids()
                .filter(|&id| l.boots[id as usize].is_none())
                .collect()
        };
        for id in unknown {
            self.remote(id, Request::Boot).await;
        }
        let (boots, confirmed) = {
            let l = self.local.lock().unwrap();
            (
                l.boots.iter().copied().collect::<Option<Vec<_>>>(),
                l.confirmed,
            )
        };
        let Some(boots) = boots else {
            return;
        };
        let manifest = commitment("boot enrollment", &(self.dir.config, &boots));
        let root = self.dir.genesis.root();
        if root == self.id() {
            for id in self.dir.ids() {
                if !self
                    .call(id, Request::Confirm(boots.clone()))
                    .await
                    .is_some_and(|r| r.ack())
                {
                    return;
                }
            }
        } else if !confirmed
            || !matches!(self.remote(root, Request::Genesis(manifest)).await, Some(Response::Genesis(b)) if b == boots)
        {
            return;
        }
        let _guard = self.output.write().await;
        let mut l = self.local.lock().unwrap();
        if l.head.is_none() && l.manifest == Some(manifest) && l.confirmed {
            l.genesis = true;
            l.head = Some(Head::genesis(&self.dir, manifest));
            l.opened = true;
        }
    }

    async fn sync(&self) {
        let (scope, parent, after) = {
            let local = self.local.lock().unwrap();
            let Some(head) = &local.head else {
                return;
            };
            if !local.opened || local.slot.as_ref().is_some_and(|s| s.frozen) {
                return;
            }
            let Some(parent) = head.graph.parent(self.id()) else {
                return;
            };
            (head.scope, parent, local.replica.read().0)
        };
        let reply = self.remote(parent, Request::Sync(scope, after)).await;
        let _permit = self.output.read().await;
        let mut l = self.local.lock().unwrap();
        let Some(head) = &l.head else {
            return;
        };
        if head.scope != scope
            || head.graph.parent(self.id()) != Some(parent)
            || !l.opened
            || l.slot.as_ref().is_some_and(|s| s.frozen)
        {
            return;
        }
        let root_parent = head.root() == parent;
        if let Some(Response::Sync(s, tip, entries)) = reply
            && s == scope
            && tip <= MAX_ROWS
            && tip >= after
            && entries.len() <= 16
            && entries.iter().enumerate().all(|(i, e)| {
                valid_id(&e.key.client)
                    && after.checked_add(i as State + 1) == Some(e.state)
                    && e.state <= tip
            })
        {
            for entry in entries {
                let state = entry.state;
                if l.replica
                    .buffer(Job {
                        entry,
                        callback: NO_CALLBACK,
                    })
                    .is_err()
                {
                    l.attached = None;
                    return;
                }
                l.replica.release(state);
                if let Some(job) = l.replica.next() {
                    l.replica.apply_next(&job.entry);
                }
            }
            l.highest = l.highest.max(tip);
            l.attached = Some(Instant::now());
            l.root_misses = 0;
        } else if root_parent {
            l.root_misses = l.root_misses.saturating_add(1);
        }
    }

    fn reserve(&self, l: &mut Local, plan: Plan) -> Response {
        let Some(head) = plan.source(self.id()).filter(|_| plan.checked(&self.dir)) else {
            return Response::err("invalid_reservation");
        };
        if l.slot.as_ref().is_some_and(|slot| slot.plan.same(&plan)) {
            return Response::Ack;
        }
        if !self.source_ok(l, head) || l.slot.is_some() || l.done.len() >= MAX_PROOFS {
            return Response::err("ownership_busy");
        }
        if let Plan::Pair(p) = &plan
            && l.cancelled
                .get(&plan.coordinator())
                .is_some_and(|n| *n >= p.attempt)
        {
            return Response::err("cancelled");
        }
        l.slot = Some(Slot {
            plan,
            frozen: false,
            agreed: None,
            installed: None,
            publication: None,
            frontier: None,
            active: false,
        });
        Response::Ack
    }

    fn cancel(&self, l: &mut Local, plan: &Plan) -> Response {
        let Plan::Pair(p) = plan else {
            return Response::err("invalid_cancel");
        };
        if plan.source(self.id()).is_none() || l.done.contains_key(&plan.view()) {
            return Response::err("invalid_cancel");
        }
        if let Some(slot) = &l.slot
            && slot.plan.same(plan)
        {
            if slot.frozen {
                return Response::err("seal_started");
            }
            l.slot = None;
        }
        let n = l.cancelled.entry(plan.coordinator()).or_default();
        *n = (*n).max(p.attempt);
        Response::Ack
    }

    fn fence(&self, l: &mut Local, plan: Plan) -> Response {
        if l.done.contains_key(&plan.view()) {
            return Response::err("already_completed");
        }
        if l.slot.is_none()
            && matches!(plan, Plan::Election(_))
            && !self.reserve(l, plan.clone()).ack()
        {
            return Response::err("takeover_busy");
        }
        let Some(slot) = l.slot.as_mut().filter(|s| s.plan.same(&plan)) else {
            return Response::err("missing_reservation");
        };
        if !slot.frozen {
            slot.frontier = l
                .head
                .as_ref()
                .filter(|h| h.root() == self.id())
                .map(|_| l.replica.assigned());
            slot.frozen = true;
        }
        Response::Ack
    }

    fn agree(&self, l: &mut Local, from: Id, view: View, proposal: Proposal) -> Response {
        let Some(slot) = l
            .slot
            .as_ref()
            .filter(|s| s.plan.view() == view && s.plan.coordinator() == from && s.frozen)
        else {
            return Response::err("no_seal");
        };
        let Plan::Pair(p) = &slot.plan else {
            return Response::err("not_pair");
        };
        let index = if p.a.root() == self.id() {
            0
        } else if p.b.root() == self.id() {
            1
        } else {
            return Response::err("not_input_head");
        };
        let id = proposal.decision.id();
        if proposal.decision.target.anchor != (proposal.target.through(), proposal.target.id())
            || !proposal
                .inputs
                .iter()
                .map(|image| (image.through(), image.id()))
                .eq(proposal.decision.cuts.iter().map(|(_, u, d)| (*u, *d)))
        {
            return Response::err("decision_bytes_mismatch");
        }
        if let Some(agreed) = slot.agreed {
            return if agreed == id {
                Response::Ack
            } else {
                Response::err("decision_conflict")
            };
        }
        let evidence =
            Evidence::capture(&l.replica, l.head.as_ref().unwrap().scope, &l.anchor, true);
        let Some(input) = proposal.inputs.get(index) else {
            return Response::err("missing_input");
        };
        let source = &proposal.decision;
        let verified = evidence.assigned == Some(input.through())
            && source
                .evidence
                .contains(&(self.id(), commitment("fenced evidence", &evidence)))
            && history::reconstruct(
                evidence.scope,
                &l.anchor,
                input.through(),
                &[evidence],
                true,
            )
            .as_ref()
                == Some(input)
            && self
                .derive(&slot.plan, &proposal.inputs, source.evidence.clone())
                .is_some_and(|r| r.decision == proposal.decision && r.target == proposal.target);
        if !verified {
            return Response::err("invalid_decision");
        }
        l.slot.as_mut().unwrap().agreed = Some(id);
        Response::Ack
    }

    fn install(
        &self,
        l: &mut Local,
        from: Id,
        view: View,
        choice: Decision,
        image: Image,
    ) -> Response {
        let decision = choice.id();
        if choice.target.anchor.0 > MAX_ROWS
            || choice.target.anchor != (image.through(), image.id())
        {
            return Response::err("checkpoint_bytes_mismatch");
        }
        if l.done.get(&view) == Some(&(from, decision)) {
            return Response::Ack;
        }
        let Some(slot) = l
            .slot
            .as_ref()
            .filter(|s| s.plan.view() == view && s.plan.coordinator() == from && s.frozen)
        else {
            return Response::err("missing_commit_context");
        };
        if let Some(old) = slot.installed {
            return if old == decision {
                Response::Ack
            } else {
                Response::err("install_conflict")
            };
        }
        let source = slot.plan.source(self.id()).unwrap();
        let Some((_, sealed, _)) = choice
            .cuts
            .iter()
            .find(|(scope, _, _)| *scope == source.scope)
        else {
            return Response::err("source_not_sealed");
        };
        if !choice.checked(&self.dir, &slot.plan)
            || slot.frontier.is_some_and(|u| u != *sealed)
            || (matches!(slot.plan, Plan::Pair(_))
                && source.root() == self.id()
                && slot.agreed != Some(decision))
        {
            return Response::err("unverified_install");
        }
        let evidence = Evidence::capture(
            &l.replica,
            source.scope,
            &l.anchor,
            source.root() == self.id(),
        );
        let target_keys: std::collections::HashMap<_, _> = image
            .0
            .iter()
            .map(|r| (&r.entry.key, r.entry.delta))
            .collect();
        if evidence.frontier() > *sealed
            || !choice
                .evidence
                .contains(&(self.id(), commitment("fenced evidence", &evidence)))
            || evidence
                .rows
                .iter()
                .any(|r| target_keys.get(&r.entry.key) != Some(&r.entry.delta))
            || (matches!(slot.plan, Plan::Election(_))
                && evidence.rows.iter().any(|r| {
                    image.0.get((r.entry.state - 1) as usize).is_none_or(|row| {
                        row.entry != r.entry
                            || row.origin != r.origin
                            || r.result.is_some_and(|v| row.result != Some(v))
                    })
                }))
        {
            return Response::err("checkpoint_does_not_cover_fence");
        }
        let publication = Box::new(Publication {
            plan: slot.plan.clone(),
            decision: choice.clone(),
        });
        let Some(snapshot) = image.snapshot() else {
            return Response::err("invalid_checkpoint");
        };
        if l.replica.restore(snapshot).is_err() {
            return Response::err("invalid_checkpoint");
        }
        l.slot.as_mut().unwrap().installed = Some(decision);
        l.slot.as_mut().unwrap().publication = Some(publication);
        l.anchor = image;
        l.highest = choice.target.anchor.0;
        l.head = Some(choice.target);
        l.opened = false;
        l.attached = None;
        l.root_misses = 0;
        l.vote = Vote::default();
        Response::Ack
    }

    async fn activation_path(&self, from: Id, view: View, decision: Digest) -> bool {
        let parent = {
            let local = self.local.lock().unwrap();
            if local.done.get(&view) == Some(&(from, decision)) {
                return true;
            }
            if local.slot.as_ref().is_none_or(|s| {
                s.plan.coordinator() != from
                    || s.plan.view() != view
                    || s.installed != Some(decision)
            }) {
                return false;
            }
            local.head.as_ref().unwrap().graph.parent(self.id())
        };
        match parent {
            None => true,
            Some(parent) => self
                .remote(parent, Request::ActiveParent(view, decision))
                .await
                .is_some_and(|r| r.ack()),
        }
    }

    fn activate(&self, l: &mut Local, from: Id, view: View, decision: Digest) -> Response {
        if l.done.get(&view) == Some(&(from, decision)) {
            return Response::Ack;
        }
        let Some(slot) = l.slot.as_mut().filter(|s| {
            s.plan.coordinator() == from && s.plan.view() == view && s.installed == Some(decision)
        }) else {
            return Response::err("not_installed");
        };
        slot.active = true;
        l.attached = Some(Instant::now());
        Response::Ack
    }

    fn open(&self, l: &mut Local, from: Id, view: View, decision: Digest) -> Response {
        if l.done.get(&view) == Some(&(from, decision)) {
            return Response::Ack;
        }
        if l.slot.as_ref().is_none_or(|s| {
            s.plan.coordinator() != from
                || s.plan.view() != view
                || s.installed != Some(decision)
                || !s.active
        }) {
            return Response::err("not_active");
        }
        l.opened = true;
        l.attached = Some(Instant::now());
        l.done.insert(view, (from, decision));
        l.publications
            .insert(view, l.slot.take().unwrap().publication.unwrap());
        l.nomination = None;
        Response::Ack
    }

    fn release(&self, l: &mut Local, from: Id, cert: Certificate, decision: Decision) -> Response {
        let plan = Plan::Election(cert.clone());
        if !decision.checked(&self.dir, &plan)
            || plan.coordinator() != from
            || !plan.graph().contains(self.id())
        {
            return Response::err("invalid_transfer");
        }
        let predecessor = cert.value.old.scope.view;
        if l.transfers
            .get(&predecessor)
            .is_some_and(|(_, d)| d == &decision)
        {
            return Response::Ack;
        }
        if l.transfers.len() >= MAX_PROOFS
            || !l
                .slot
                .as_ref()
                .is_some_and(|s| s.plan.same(&plan) && s.installed == Some(decision.id()))
        {
            return Response::err("transfer_not_installed");
        }
        l.transfers.insert(predecessor, (cert, decision));
        Response::Ack
    }

    fn prune(&self, l: &mut Local, from: Id, cert: Certificate, decision: Decision) -> Response {
        if !decision.checked(&self.dir, &Plan::Election(cert.clone()))
            || (from != cert.value.graph.root() && from != cert.value.old.root())
            || decision.target.scope.view != cert.value.view()
            || decision.target.graph != cert.value.graph
            || decision.cuts.len() != 1
            || decision.cuts[0].0 != cert.value.old.scope
            || decision.cuts[0].1 != decision.target.anchor.0
            || !decision
                .evidence
                .iter()
                .map(|p| p.0)
                .eq(cert.value.graph.members())
        {
            return Response::err("invalid_transfer");
        }
        let view = cert.value.old.scope.view;
        if l.transfers
            .get(&view)
            .is_some_and(|(_, prior)| prior == &decision)
        {
            return Response::Ack;
        }
        if !self.source_ok(l, &cert.value.old)
            || l.slot.is_some()
            || cert.value.graph.contains(self.id())
            || l.transfers.len() >= MAX_PROOFS
        {
            return Response::err("stale_transfer");
        }
        let Some(next) = cert.value.old.prune(&cert.value.graph.members().collect()) else {
            return Response::err("invalid_residual");
        };
        if !next.checked(&self.dir) {
            return Response::err("invalid_residual");
        }
        l.head = Some(next);
        l.attached = None;
        l.highest = l.replica.read().0;
        l.root_misses = 0;
        l.transfers.insert(view, (cert, decision));
        Response::Ack
    }

    fn derive(
        &self,
        plan: &Plan,
        inputs: &[Image],
        evidence: Vec<(Id, Digest)>,
    ) -> Option<Proposal> {
        if !evidence.iter().map(|p| p.0).eq(plan.graph().members()) {
            return None;
        }
        let view = plan.view();
        let (generation, coverage, prefix, base, scores, target, cuts) = match (plan, inputs) {
            (Plan::Election(c), [image]) => {
                let old = &c.value.old;
                let p = image.through();
                (
                    old.generation.checked_add(1)?,
                    history::cover(
                        old.coverage.clone(),
                        [(
                            old.scope.view,
                            Covered {
                                through: p,
                                retired: None,
                            },
                        )],
                    )?,
                    p,
                    c.value.graph.root(),
                    (0, 0),
                    image.clone(),
                    vec![(old.scope, p, image.id())],
                )
            }
            (Plan::Pair(pair), [a, b]) => {
                let roster = |h: &Head| -> BTreeSet<String> {
                    h.graph
                        .members()
                        .map(|id| self.dir.node(id).unwrap().name.clone())
                        .collect()
                };
                let branch_a = roster(&pair.a);
                let branch_b = roster(&pair.b);
                let replay = history::reconcile(
                    view,
                    (
                        pair.a.root(),
                        &self.dir.node(pair.a.root())?.name,
                        &branch_a,
                        a,
                    ),
                    (
                        pair.b.root(),
                        &self.dir.node(pair.b.root())?.name,
                        &branch_b,
                        b,
                    ),
                )?;
                let cuts = vec![
                    (pair.a.scope, a.through(), a.id()),
                    (pair.b.scope, b.through(), b.id()),
                ];
                let coverage = history::cover(
                    pair.a.coverage.clone(),
                    pair.b
                        .coverage
                        .iter()
                        .copied()
                        .chain(cuts.iter().map(|(scope, u, _)| {
                            (
                                scope.view,
                                Covered {
                                    through: *u,
                                    retired: Some(*u),
                                },
                            )
                        })),
                )?;
                (
                    pair.a.generation.max(pair.b.generation).checked_add(1)?,
                    coverage,
                    replay.prefix,
                    replay.base,
                    replay.scores,
                    replay.image,
                    cuts,
                )
            }
            _ => return None,
        };
        let graph = plan.graph().clone();
        let head = Head {
            scope: Scope { view, revision: 0 },
            generation,
            installed: graph.clone(),
            graph,
            anchor: (target.through(), target.id()),
            coverage,
            exact_predecessor: match plan {
                Plan::Election(c) => Some(c.value.old.scope.view),
                Plan::Pair(_) => None,
            },
        };
        let decision = Decision {
            target: head,
            cuts,
            evidence,
            prefix,
            base,
            scores,
        };
        decision.checked(&self.dir, plan).then_some(Proposal {
            decision,
            inputs: inputs.to_vec(),
            target,
        })
    }
}
