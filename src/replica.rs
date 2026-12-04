use crate::protocol::{Entry, Key, State};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    net::SocketAddr,
    ops::Bound::{Excluded, Unbounded},
};

#[allow(
    dead_code,
    reason = "the live lane captures pending entries as well as applied snapshots"
)]
pub(crate) mod split_root;

pub trait Machine: Send {
    fn apply(&mut self, delta: i64) -> i64;
    fn read(&self) -> i64;
    fn snapshot(&self) -> Vec<u8>;
    fn restore(&mut self, snapshot: &[u8]) -> Result<(), String>;
}

#[derive(Default)]
pub struct Counter(i64);

impl Machine for Counter {
    fn apply(&mut self, delta: i64) -> i64 {
        self.0 = self.0.wrapping_add(delta);
        self.0
    }

    fn read(&self) -> i64 {
        self.0
    }

    fn snapshot(&self) -> Vec<u8> {
        self.0.to_be_bytes().to_vec()
    }

    fn restore(&mut self, snapshot: &[u8]) -> Result<(), String> {
        self.0 = i64::from_be_bytes(
            snapshot
                .try_into()
                .map_err(|_| "invalid counter snapshot")?,
        );
        Ok(())
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Job {
    pub entry: Entry,
    pub callback: SocketAddr,
}

struct Pending {
    job: Job,
    ready: bool,
}

struct Record {
    entry: Entry,
    result: Option<i64>,
}

#[derive(Clone, Serialize, Deserialize)]
struct AppliedRecord {
    job: Job,
    result: i64,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Snapshot {
    pub applied: State,
    application: Vec<u8>,
    records: Vec<AppliedRecord>,
}

pub(crate) struct Replica {
    machine: Box<dyn Machine>,
    applied: State,
    assigned: State,
    pending: BTreeMap<State, Pending>,
    records: HashMap<Key, Record>,
    history: Vec<Job>,
}

impl Replica {
    pub fn new(machine: Box<dyn Machine>) -> Self {
        Self {
            machine,
            applied: 0,
            assigned: 0,
            pending: BTreeMap::new(),
            records: HashMap::new(),
            history: Vec::new(),
        }
    }

    pub fn assign(
        &mut self,
        key: Key,
        delta: i64,
        callback: SocketAddr,
    ) -> Result<bool, &'static str> {
        if let Some(record) = self.records.get(&key) {
            if record.entry.delta != delta {
                return Err("sequence_conflict");
            }
            return Ok(false);
        }
        let state = self.assigned.checked_add(1).ok_or("state_exhausted")?;
        self.insert(
            Job {
                entry: Entry { state, key, delta },
                callback,
            },
            true,
        );
        self.assigned = state;
        Ok(true)
    }

    pub fn buffer(&mut self, job: Job) -> Result<(), &'static str> {
        let entry = &job.entry;
        if let Some(record) = self.records.get(&entry.key) {
            return if &record.entry == entry {
                Ok(())
            } else {
                Err("sequence_conflict")
            };
        }
        if entry.state <= self.applied || self.pending.contains_key(&entry.state) {
            return Err("state_conflict");
        }
        self.insert(job, false);
        Ok(())
    }

    fn insert(&mut self, job: Job, ready: bool) {
        let entry = job.entry.clone();
        self.pending.insert(entry.state, Pending { job, ready });
        self.records.insert(
            entry.key.clone(),
            Record {
                entry,
                result: None,
            },
        );
    }

    pub fn release(&mut self, state: State) {
        if let Some(pending) = self.pending.get_mut(&state) {
            pending.ready = true;
        }
    }

    pub fn next(&self) -> Option<Job> {
        let pending = self.pending.get(&self.applied.checked_add(1)?)?;
        pending.ready.then(|| pending.job.clone())
    }

    pub fn apply_next(&mut self, entry: &Entry) -> i64 {
        assert_eq!(self.applied.checked_add(1), Some(entry.state));
        let pending = self.pending.remove(&entry.state).unwrap();
        assert_eq!(pending.job.entry, *entry);
        assert!(pending.ready);
        let value = self.machine.apply(entry.delta);
        self.history.push(pending.job);
        self.applied = entry.state;
        self.records.get_mut(&entry.key).unwrap().result = Some(value);
        value
    }

    pub fn applied_result(&self, key: &Key, delta: i64) -> Result<(&Entry, i64), &'static str> {
        let record = self.records.get(key).ok_or("not_ready")?;
        let value = record.result.ok_or("not_ready")?;
        if record.entry.delta != delta {
            return Err("sequence_conflict");
        }
        Ok((&record.entry, value))
    }

    pub fn read(&self) -> (State, i64) {
        (self.applied, self.machine.read())
    }

    pub fn applied_job(&self, state: State) -> Option<&Job> {
        self.history
            .get(usize::try_from(state.checked_sub(1)?).ok()?)
    }

    pub fn cascade_after(&self, state: State) -> impl Iterator<Item = &Job> {
        let start = usize::try_from(state).unwrap_or(usize::MAX);
        self.history.get(start..).unwrap_or_default().iter().chain(
            self.pending
                .range((Excluded(state), Unbounded))
                .filter_map(|(_, pending)| pending.ready.then_some(&pending.job)),
        )
    }

    pub fn suffix(&self, after: State, through: State) -> Option<&[Job]> {
        self.history
            .get(usize::try_from(after).ok()?..usize::try_from(through).ok()?)
    }

    pub fn matches_suffix(&self, after: State, through: State, jobs: &[Job]) -> bool {
        let mut keys = HashSet::with_capacity(jobs.len());
        after <= self.applied
            && through.checked_sub(after) == Some(jobs.len() as State)
            && jobs.iter().enumerate().all(|(i, job)| {
                let entry = &job.entry;
                after.checked_add(i as State + 1) == Some(entry.state)
                    && keys.insert(&entry.key)
                    && self
                        .records
                        .get(&entry.key)
                        .is_none_or(|record| record.entry == *entry)
                    && if entry.state <= self.applied {
                        self.applied_job(entry.state)
                            .is_some_and(|old| old.entry == *entry)
                    } else {
                        self.pending
                            .get(&entry.state)
                            .is_none_or(|pending| pending.job.entry == *entry)
                    }
            })
    }

    pub fn snapshot(&self) -> Snapshot {
        let records = self
            .history
            .iter()
            .map(|job| AppliedRecord {
                job: job.clone(),
                result: self.records[&job.entry.key].result.unwrap(),
            })
            .collect();
        Snapshot {
            applied: self.applied,
            application: self.machine.snapshot(),
            records,
        }
    }

    pub(crate) fn assigned(&self) -> State {
        self.assigned
    }

    pub(crate) fn retained(&self, state: State) -> Option<(&Entry, Option<i64>)> {
        let job = self
            .applied_job(state)
            .or_else(|| self.pending.get(&state).map(|p| &p.job))?;
        Some((&job.entry, self.records.get(&job.entry.key)?.result))
    }

    pub(crate) fn pending_states(&self) -> impl Iterator<Item = State> + '_ {
        self.pending.keys().copied()
    }

    pub fn restore(&mut self, snapshot: Snapshot) -> Result<(), String> {
        if usize::try_from(snapshot.applied).ok() != Some(snapshot.records.len()) {
            return Err("incomplete applied record history".into());
        }
        let mut records = HashMap::with_capacity(snapshot.records.len());
        let mut history = Vec::with_capacity(snapshot.records.len());
        for (index, record) in snapshot.records.into_iter().enumerate() {
            if record.job.entry.state != index as State + 1
                || records
                    .insert(
                        record.job.entry.key.clone(),
                        Record {
                            entry: record.job.entry.clone(),
                            result: Some(record.result),
                        },
                    )
                    .is_some()
            {
                return Err("invalid applied record history".into());
            }
            history.push(record.job);
        }
        self.machine.restore(&snapshot.application)?;
        self.applied = snapshot.applied;
        self.assigned = snapshot.applied;
        self.records = records;
        self.history = history;
        self.pending.clear();
        Ok(())
    }
}

impl Snapshot {
    pub(crate) fn counter(rows: impl ExactSizeIterator<Item = (Entry, i64)>) -> Self {
        let applied = rows.len() as State;
        let mut last = 0_i64;
        let records = rows
            .map(|(entry, result)| {
                last = result;
                AppliedRecord {
                    job: Job {
                        entry,
                        callback: NO_CALLBACK,
                    },
                    result,
                }
            })
            .collect();
        Self {
            applied,
            application: last.to_be_bytes().to_vec(),
            records,
        }
    }

    pub(crate) fn semantic_rows(&self) -> impl ExactSizeIterator<Item = (&Entry, i64)> {
        self.records
            .iter()
            .map(|record| (&record.job.entry, record.result))
    }
}

pub(crate) const NO_CALLBACK: SocketAddr = SocketAddr::V4(std::net::SocketAddrV4::new(
    std::net::Ipv4Addr::UNSPECIFIED,
    0,
));
