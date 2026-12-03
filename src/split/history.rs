use super::{
    Id, Scope, View,
    digest::{Digest, commitment},
};
use crate::{
    protocol::{Entry, Key, State},
    replica::{
        Replica, Snapshot,
        split_root::{SealedBranch, Side, merge_counter},
    },
    topology::valid_id,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashSet};

pub(super) const MAX_ROWS: State = 8192;
pub(super) const MAX_PROOFS: usize = 256;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Row {
    pub entry: Entry,
    pub origin: View,
    pub result: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Evidence {
    pub scope: Scope,
    pub applied: State,
    pub value: i64,
    pub assigned: Option<State>,
    pub rows: Vec<Row>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Image(pub Vec<Row>);

impl Image {
    pub fn through(&self) -> State {
        self.0.len() as State
    }
    pub fn id(&self) -> Digest {
        commitment("checkpoint", self)
    }

    pub fn snapshot(&self) -> Option<Snapshot> {
        if self.through() > MAX_ROWS {
            return None;
        }
        let mut keys = HashSet::with_capacity(self.0.len());
        let mut value = 0_i64;
        for (i, row) in self.0.iter().enumerate() {
            value = value.wrapping_add(row.entry.delta);
            if row.entry.state != i as State + 1
                || !valid_id(&row.entry.key.client)
                || !keys.insert(&row.entry.key)
                || row.result != Some(value)
            {
                return None;
            }
        }
        Some(Snapshot::counter(
            self.0.iter().map(|r| (r.entry.clone(), r.result.unwrap())),
        ))
    }

    pub fn covers_key(&self, through: State, key: &Key, delta: i64) -> bool {
        self.0
            .iter()
            .take(through as usize)
            .any(|r| r.entry.key == *key && r.entry.delta == delta)
    }
}

impl Evidence {
    pub fn capture(replica: &Replica, scope: Scope, base: &Image, head: bool) -> Self {
        let (applied, value) = replica.read();
        let rows = (1..=applied)
            .chain(replica.pending_states())
            .map(|state| {
                let (entry, result) = replica.retained(state).unwrap();
                let origin = base
                    .0
                    .get((state - 1) as usize)
                    .map_or(scope.view, |r| r.origin);
                Row {
                    entry: entry.clone(),
                    origin,
                    result,
                }
            })
            .collect();
        Self {
            scope,
            applied,
            value,
            assigned: head.then(|| replica.assigned()),
            rows,
        }
    }

    pub fn frontier(&self) -> State {
        self.rows.last().map_or(0, |r| r.entry.state)
    }

    fn verify(&self, scope: Scope, anchor: &Image) -> bool {
        let frontier = self.frontier();
        if self.scope != scope
            || self.rows.len() as State > MAX_ROWS
            || frontier > MAX_ROWS
            || self.applied < anchor.through()
            || self.applied > frontier
            || self
                .assigned
                .is_some_and(|u| u != frontier || self.rows.len() as State != u)
            || !self.rows.starts_with(&anchor.0)
        {
            return false;
        }
        let mut last = 0;
        let mut value = 0_i64;
        for row in &self.rows {
            let state = row.entry.state;
            if state <= last
                || !valid_id(&row.entry.key.client)
                || (state > anchor.through() && row.origin != scope.view)
            {
                return false;
            }
            if state <= self.applied {
                value = value.wrapping_add(row.entry.delta);
                if state != last + 1 || row.result != Some(value) {
                    return false;
                }
            } else if row.result.is_some() || last < self.applied {
                return false;
            }
            last = state;
        }
        self.value == value
    }
}

pub(super) fn reconstruct(
    scope: Scope,
    anchor: &Image,
    frontier: State,
    evidence: &[Evidence],
    require_head: bool,
) -> Option<Image> {
    if frontier < anchor.through() || frontier > MAX_ROWS || evidence.is_empty() {
        return None;
    }
    if require_head
        && evidence
            .iter()
            .filter(|e| e.assigned == Some(frontier))
            .count()
            != 1
    {
        return None;
    }
    let mut slots = vec![None::<Row>; frontier as usize];
    for e in evidence {
        if !e.verify(scope, anchor) || e.frontier() > frontier {
            return None;
        }
        for row in &e.rows {
            let slot = &mut slots[(row.entry.state - 1) as usize];
            match slot {
                Some(prior)
                    if prior.entry != row.entry
                        || prior.origin != row.origin
                        || matches!((prior.result, row.result), (Some(a), Some(b)) if a != b) =>
                {
                    return None;
                }
                Some(prior) if prior.result.is_none() => prior.result = row.result,
                Some(_) => (),
                None => *slot = Some(row.clone()),
            }
        }
    }
    let mut value = 0_i64;
    let mut rows = Vec::with_capacity(slots.len());
    for slot in slots {
        let mut row = slot?;
        value = value.wrapping_add(row.entry.delta);
        if row.result.is_some_and(|r| r != value) {
            return None;
        }
        row.result = Some(value);
        rows.push(row);
    }
    let image = Image(rows);
    image.snapshot()?;
    Some(image)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Replay {
    pub prefix: State,
    pub base: Id,
    pub scores: (u128, u128),
    pub image: Image,
}

pub(super) fn reconcile(
    target: View,
    a: (Id, &str, &BTreeSet<String>, &Image),
    b: (Id, &str, &BTreeSet<String>, &Image),
) -> Option<Replay> {
    let (left, right) = (a.3, b.3);
    let mut prefix = 0;
    let mut diverged = false;
    for (l, r) in left.0.iter().zip(&right.0) {
        if l.origin == r.origin {
            if l != r {
                return None;
            }
            if !diverged {
                prefix += 1;
            }
        } else {
            diverged = true;
        }
    }
    let mut keys = HashSet::with_capacity(left.0.len() + right.0.len());
    keys.extend(left.0.iter().chain(&right.0).map(|row| &row.entry.key));
    if keys.len() as State > MAX_ROWS {
        return None;
    }
    let left_snapshot = left.snapshot()?;
    let right_snapshot = right.snapshot()?;
    let branches = [(a, &left_snapshot), (b, &right_snapshot)];
    let branch = |i: usize| {
        let ((_, root_id, members, image), checkpoint) = branches[i];
        SealedBranch {
            root_id,
            members,
            sealed_through: image.through(),
            checkpoint,
        }
    };
    let merged = merge_counter(prefix, branch(0), branch(1)).ok()?;
    let base = if merged.base == Side::A { a } else { b };
    let image = Image(
        merged
            .checkpoint
            .semantic_rows()
            .enumerate()
            .map(|(i, (entry, result))| Row {
                entry: entry.clone(),
                origin: base.3.0.get(i).map_or(target, |row| row.origin),
                result: Some(result),
            })
            .collect(),
    );
    if image.through() < left.through().max(right.through()) {
        return None;
    }
    Some(Replay {
        prefix,
        base: base.0,
        scores: (merged.historical_score_a, merged.historical_score_b),
        image,
    })
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Covered {
    pub through: State,
    pub retired: Option<State>,
}

pub(super) type Coverage = Vec<(View, Covered)>;

pub(super) fn cover(
    inherited: Coverage,
    updates: impl IntoIterator<Item = (View, Covered)>,
) -> Option<Coverage> {
    let mut inherited_map = BTreeMap::<View, Covered>::new();
    for (view, next) in inherited.into_iter().chain(updates) {
        let proof = inherited_map.entry(view).or_default();
        if matches!((proof.retired, next.retired), (Some(a),Some(b)) if a != b) {
            return None;
        }
        proof.through = proof.through.max(next.through);
        proof.retired = proof.retired.or(next.retired);
        if proof.retired.is_some_and(|u| u < proof.through) || inherited_map.len() > MAX_PROOFS {
            return None;
        }
    }
    Some(inherited_map.into_iter().collect())
}
