use crate::protocol::{State, Utd};
use std::collections::BTreeSet;

pub(crate) struct LeafState {
    eligible: BTreeSet<String>,
    meta: Utd,
    turn: usize,
}

impl LeafState {
    pub fn new(peers: Vec<String>) -> Self {
        Self {
            eligible: peers.iter().cloned().collect(),
            meta: Utd { highest: 0, peers },
            turn: 0,
        }
    }

    pub fn metadata(&self) -> Utd {
        self.meta.clone()
    }

    pub fn highest(&self) -> State {
        self.meta.highest
    }

    pub fn allows(&self, peer: &str) -> bool {
        self.eligible.contains(peer)
    }

    pub fn from_prefix(id: &str, eligible: &[String], applied: State) -> Self {
        Self {
            eligible: eligible.iter().cloned().collect(),
            meta: Utd {
                highest: applied,
                peers: vec![id.into()],
            },
            turn: 0,
        }
    }

    pub fn refresh(&mut self, eligible: &[String], joined: &str, applied: State) {
        self.eligible = eligible.iter().cloned().collect();
        self.meta.peers.retain(|peer| self.eligible.contains(peer));
        self.learn(
            Utd {
                highest: applied,
                peers: vec![joined.into()],
            },
            false,
        );
    }

    pub fn learn(&mut self, message: Utd, newer_only: bool) {
        if message.highest < self.meta.highest
            || (newer_only && message.highest == self.meta.highest)
        {
            return;
        }
        let mut peers: BTreeSet<_> = if message.highest == self.meta.highest {
            self.meta.peers.iter().cloned().collect()
        } else {
            BTreeSet::new()
        };
        peers.extend(message.peers.into_iter().filter(|p| self.allows(p)));
        if !peers.is_empty() {
            self.meta = Utd {
                highest: message.highest,
                peers: peers.into_iter().collect(),
            };
        }
    }

    pub fn on_apply(&mut self, id: &str, state: State, spread: usize, limit: usize) -> Vec<String> {
        if state < self.meta.highest {
            return Vec::new();
        }
        let mut notify = self
            .meta
            .peers
            .iter()
            .filter(|p| *p != id)
            .cloned()
            .collect::<Vec<_>>();
        let mut others = self
            .eligible
            .iter()
            .filter(|p| *p != id && !self.meta.peers.contains(p))
            .cloned()
            .collect::<Vec<_>>();
        let turn = self.next_turn();
        rotate(&mut notify, turn);
        rotate(&mut others, turn);
        let extras =
            spread
                .min(others.len())
                .min(if notify.is_empty() { limit } else { limit - 1 });
        notify.truncate(limit - extras);
        notify.extend(others.into_iter().take(extras));
        self.learn(
            Utd {
                highest: state,
                peers: vec![id.into()],
            },
            false,
        );
        notify
    }

    pub fn routes(&mut self, visited: &[String], fallback_count: usize) -> Vec<(String, bool)> {
        let mut known = self
            .meta
            .peers
            .iter()
            .filter(|p| !visited.contains(p))
            .cloned()
            .collect::<Vec<_>>();
        let mut fallback = self
            .eligible
            .iter()
            .filter(|p| !visited.contains(p) && !known.contains(p))
            .cloned()
            .collect::<Vec<_>>();
        let turn = self.next_turn();
        rotate(&mut known, turn);
        rotate(&mut fallback, turn);
        known
            .into_iter()
            .map(|p| (p, false))
            .chain(fallback.into_iter().take(fallback_count).map(|p| (p, true)))
            .collect()
    }

    fn next_turn(&mut self) -> usize {
        let turn = self.turn;
        self.turn = self.turn.wrapping_add(1);
        turn
    }
}

fn rotate<T>(peers: &mut [T], turn: usize) {
    if !peers.is_empty() {
        peers.rotate_left(turn % peers.len());
    }
}
