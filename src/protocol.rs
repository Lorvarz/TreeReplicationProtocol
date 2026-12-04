use serde::{Deserialize, Serialize};
use std::net::SocketAddr;

pub type State = u64;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Key {
    pub client: String,
    pub seq: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub state: State,
    pub key: Key,
    pub delta: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Read {
    pub key: Key,
    pub callback: SocketAddr,
    pub min_state: State,
    pub strict: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Utd {
    pub highest: State,
    pub peers: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinPlan {
    pub version: usize,
    pub parent: String,
    pub id: String,
    pub addr: SocketAddr,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinCut {
    pub attempt: u64,
    pub plan: JoinPlan,
    pub applied: State,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Edge {
    pub parent: String,
    pub child: String,
    pub generation: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Adoption {
    pub old: Edge,
    pub parent: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepairCut {
    pub version: usize,
    pub attempt: u64,
    pub broken: Edge,
    pub replacement: Option<String>,
    pub moves: Vec<Adoption>,
    pub applied: State,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Change {
    Join(JoinCut),
    Repair(RepairCut),
    RetireLeaf { version: usize, edge: Edge },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Request {
    Modify {
        key: Key,
        delta: i64,
        callback: SocketAddr,
        hops: usize,
    },
    RelayModify {
        edge: Edge,
        key: Key,
        delta: i64,
        callback: SocketAddr,
        hops: usize,
    },
    Replicate {
        from: String,
        generation: usize,
        entry: Entry,
        callback: SocketAddr,
    },
    #[serde(skip)]
    FetchResult {
        entry: Entry,
    },
    FetchAppliedResult {
        key: Key,
        delta: i64,
    },
    Read {
        read: Read,
    },
    LeafNotify {
        from: String,
        generation: usize,
        read: Read,
    },
    ForwardRead {
        version: usize,
        read: Read,
        visited: Vec<String>,
        budget: usize,
    },
    UtdNotification {
        version: usize,
        from: String,
        state: State,
    },
    Join {
        id: String,
        addr: SocketAddr,
    },
    AttachJoin {
        from: String,
        attempt: u64,
        plan: JoinPlan,
    },
    InstallJoin {
        from: String,
        attempt: u64,
        cut: JoinCut,
    },
    NextChange {
        version: usize,
    },
    Heartbeat {
        from: String,
        generation: usize,
    },
    ReportMissingLeaf {
        edge: Edge,
        version: usize,
    },
    Inspect {
        id: String,
        version: usize,
    },
    LocateRepair {
        old: Edge,
        savior: String,
    },
    ReportOrphan {
        old: Edge,
        broken: Edge,
    },
    ProposeRepair {
        from: String,
        cut: RepairCut,
        heads: Vec<Edge>,
        inspected: Vec<String>,
    },
    PrepareRepair {
        from: String,
        cut: RepairCut,
    },
    CheckJoinHold {
        attempt: u64,
        cut: JoinPlan,
    },
    CheckRepairHold {
        attempt: u64,
        cut: RepairCut,
    },
    UtdQuery,
    LeafAt {
        version: usize,
    },
    FindLeaf {
        id: Option<String>,
        turn: usize,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Reply {
    Ack,
    #[serde(skip)]
    Assigned {
        root: String,
        entry: Entry,
    },
    NotLeaf {
        node: String,
    },
    ModifyResult {
        root: String,
        leaf: String,
        entry: Entry,
        value: i64,
    },
    ReadStatus {
        delivered: bool,
        meta: Utd,
    },
    UtdStatus {
        meta: Utd,
    },
    JoinAttached {
        cut: JoinCut,
    },
    MembershipChange {
        change: Change,
    },
    Inspected {
        applied: State,
    },
    RepairLocated {
        broken: Edge,
    },
    LeafEndpoint {
        id: String,
        addr: SocketAddr,
    },
    Error {
        code: String,
    },
}

impl Reply {
    pub fn error(code: &str) -> Self {
        Self::Error { code: code.into() }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    #[serde(skip)]
    Assigned {
        root: String,
        entry: Entry,
    },
    ModifyResult {
        root: String,
        leaf: String,
        entry: Entry,
        value: i64,
    },
    UpdateLeaf {
        leaf: String,
        key: Key,
    },
    ReadResult {
        leaf: String,
        key: Key,
        state: State,
        value: i64,
    },
}
