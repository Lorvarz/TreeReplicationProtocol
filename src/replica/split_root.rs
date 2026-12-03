use super::{Counter, Machine, Replica, Snapshot};
use crate::protocol::{Key, State};
use std::collections::{BTreeSet, HashMap};

pub(crate) struct SealedBranch<'a> {
    pub root_id: &'a str,
    pub members: &'a BTreeSet<String>,
    pub sealed_through: State,
    pub checkpoint: &'a Snapshot,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Side {
    A,
    B,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum MergeError {
    InvalidRoster(Side),
    OverlappingRosters,
    InvalidCheckpoint(Side),
    CommonPrefixMismatch,
    ConflictingPayload(Key),
    ScoreOverflow,
    StateExhausted,
    CheckpointCapacity,
}

pub(crate) struct Merged {
    pub base: Side,
    pub historical_score_a: u128,
    pub historical_score_b: u128,
    pub checkpoint: Snapshot,
}

impl Replica {
    pub(crate) fn sealed_snapshot(&self, through: State) -> Option<Snapshot> {
        (self.applied == through && self.assigned <= through && self.pending.is_empty())
            .then(|| self.snapshot())
    }
}

pub(crate) fn merge_counter(
    agreed_split: State,
    a: SealedBranch<'_>,
    b: SealedBranch<'_>,
) -> Result<Merged, MergeError> {
    for (side, branch) in [(Side::A, &a), (Side::B, &b)] {
        if !branch.members.contains(branch.root_id) || branch.members.iter().any(String::is_empty) {
            return Err(MergeError::InvalidRoster(side));
        }
    }
    if !a.members.is_disjoint(b.members) {
        return Err(MergeError::OverlappingRosters);
    }

    let a_keys = validate_checkpoint(a.checkpoint, a.sealed_through, Side::A)?;
    let b_keys = validate_checkpoint(b.checkpoint, b.sealed_through, Side::B)?;
    let split = usize::try_from(agreed_split).map_err(|_| MergeError::CommonPrefixMismatch)?;
    let (Some(a_prefix), Some(b_prefix)) = (
        a.checkpoint.records.get(..split),
        b.checkpoint.records.get(..split),
    ) else {
        return Err(MergeError::CommonPrefixMismatch);
    };
    if !a_prefix
        .iter()
        .zip(b_prefix)
        .all(|(left, right)| left.job.entry == right.job.entry && left.result == right.result)
    {
        return Err(MergeError::CommonPrefixMismatch);
    }

    let r_a = a.sealed_through - agreed_split;
    let r_b = b.sealed_through - agreed_split;
    let mut new_to_a = r_b;
    for record in &b.checkpoint.records[split..] {
        let entry = &record.job.entry;
        match a_keys.get(&entry.key) {
            Some(&delta) if delta != entry.delta => {
                return Err(MergeError::ConflictingPayload(entry.key.clone()));
            }
            Some(_) => new_to_a -= 1,
            None => (),
        }
    }
    let merged_through = a
        .sealed_through
        .checked_add(new_to_a)
        .ok_or(MergeError::StateExhausted)?;
    let merged_len = usize::try_from(merged_through).map_err(|_| MergeError::CheckpointCapacity)?;

    let n_a = a.members.len();
    let n_b = b.members.len();
    let score_a = historical_score(n_a, n_b, r_a, r_b).ok_or(MergeError::ScoreOverflow)?;
    let score_b = historical_score(n_b, n_a, r_b, r_a).ok_or(MergeError::ScoreOverflow)?;
    let (side, base, other, base_keys) = if (score_a, a.root_id) < (score_b, b.root_id) {
        (Side::A, &a, &b, &a_keys)
    } else {
        (Side::B, &b, &a, &b_keys)
    };

    let mut counter = Counter::default();
    counter
        .restore(&base.checkpoint.application)
        .map_err(|_| MergeError::InvalidCheckpoint(side))?;
    let mut records = Vec::new();
    records
        .try_reserve_exact(merged_len)
        .map_err(|_| MergeError::CheckpointCapacity)?;
    records.extend_from_slice(&base.checkpoint.records);
    let mut applied = base.sealed_through;
    for source in &other.checkpoint.records[split..] {
        if base_keys.contains_key(&source.job.entry.key) {
            continue;
        }
        applied = applied.checked_add(1).ok_or(MergeError::StateExhausted)?;
        let mut record = source.clone();
        record.job.entry.state = applied;
        record.result = counter.apply(record.job.entry.delta);
        records.push(record);
    }
    debug_assert_eq!(applied, merged_through);

    Ok(Merged {
        base: side,
        historical_score_a: score_a,
        historical_score_b: score_b,
        checkpoint: Snapshot {
            applied,
            application: counter.snapshot(),
            records,
        },
    })
}

fn validate_checkpoint(
    checkpoint: &Snapshot,
    sealed_through: State,
    side: Side,
) -> Result<HashMap<&Key, i64>, MergeError> {
    let invalid = MergeError::InvalidCheckpoint(side);
    if checkpoint.applied != sealed_through
        || State::try_from(checkpoint.records.len()).ok() != Some(sealed_through)
    {
        return Err(invalid);
    }
    let mut keys = HashMap::new();
    keys.try_reserve(checkpoint.records.len())
        .map_err(|_| MergeError::CheckpointCapacity)?;
    let mut previous = 0_i64;
    for (index, record) in checkpoint.records.iter().enumerate() {
        let entry = &record.job.entry;
        if entry.state != index as State + 1
            || record.result.wrapping_sub(previous) != entry.delta
            || keys.insert(&entry.key, entry.delta).is_some()
        {
            return Err(invalid);
        }
        previous = record.result;
    }
    if checkpoint.application.as_slice() != previous.to_be_bytes().as_slice() {
        return Err(invalid);
    }
    Ok(keys)
}

fn historical_score(n_base: usize, n_other: usize, r_base: State, r_other: State) -> Option<u128> {
    let r_other = u128::from(r_other);
    let total = u128::from(r_base) + r_other;
    (n_base as u128)
        .checked_mul(r_other)?
        .checked_add((n_other as u128).checked_mul(total)?)
}
