use crate::models::OffsetReset;
use std::collections::{HashMap, HashSet};

/// Tracks in-memory consumer membership and committed offsets. Offsets are scoped to topic + group.
#[derive(Default)]
pub struct ConsumerGroupManager { groups: HashMap<String, Group> }
#[derive(Default)]
struct Group { consumers: HashSet<String>, assignments: HashMap<String, Vec<usize>>, offsets: HashMap<usize, u64> }

impl ConsumerGroupManager {
    pub fn join(&mut self, topic: &str, group: &str, consumer: String, partitions: usize, reset: OffsetReset, latest: &[u64]) -> Result<Vec<usize>, String> {
        let key = key(topic, group); let state = self.groups.entry(key).or_default();
        if !state.consumers.insert(consumer.clone()) { return Err(format!("consumer '{consumer}' is already connected to group '{group}'")); }
        for partition in 0..partitions { state.offsets.entry(partition).or_insert_with(|| match reset { OffsetReset::Earliest => 0, OffsetReset::Latest => latest[partition] }); }
        rebalance(state, partitions); Ok(state.assignments.get(&consumer).cloned().unwrap_or_default())
    }
    pub fn assignments(&self, topic: &str, group: &str, consumer: &str) -> Vec<usize> { self.groups.get(&key(topic, group)).and_then(|g| g.assignments.get(consumer)).cloned().unwrap_or_default() }
    pub fn next_offset(&self, topic: &str, group: &str, partition: usize) -> u64 { self.groups.get(&key(topic, group)).and_then(|g| g.offsets.get(&partition)).copied().unwrap_or(0) }
    pub fn commit(&mut self, topic: &str, group: &str, partition: usize, next_offset: u64) { if let Some(state) = self.groups.get_mut(&key(topic, group)) { state.offsets.insert(partition, next_offset); } }
    pub fn leave(&mut self, topic: &str, group: &str, consumer: &str, partitions: usize) { let group_key = key(topic, group); if let Some(state) = self.groups.get_mut(&group_key) { state.consumers.remove(consumer); if state.consumers.is_empty() { self.groups.remove(&group_key); } else { rebalance(state, partitions); } } }
}
fn key(topic: &str, group: &str) -> String { format!("{topic}\u{0}{group}") }
fn rebalance(group: &mut Group, partitions: usize) { let mut consumers: Vec<_> = group.consumers.iter().cloned().collect(); consumers.sort(); group.assignments.clear(); for partition in 0..partitions { group.assignments.entry(consumers[partition % consumers.len()].clone()).or_default().push(partition); } }

#[cfg(test)] mod tests { use super::*; #[test] fn balances_partitions() { let mut groups = ConsumerGroupManager::default(); groups.join("events", "workers", "a".into(), 3, OffsetReset::Earliest, &[0,0,0]).unwrap(); groups.join("events", "workers", "b".into(), 3, OffsetReset::Earliest, &[0,0,0]).unwrap(); assert_eq!(groups.assignments("events", "workers", "a"), vec![0, 2]); assert_eq!(groups.assignments("events", "workers", "b"), vec![1]); } }
