use crate::models::OffsetReset;
use std::collections::{HashMap, HashSet};
use std::{fs, path::PathBuf};

/// Tracks in-memory consumer membership and committed offsets. Offsets are scoped to topic + group.
#[derive(Default)]
pub struct ConsumerGroupManager {
    root: Option<PathBuf>,
    groups: HashMap<String, Group>,
}
#[derive(Default)]
struct Group {
    consumers: HashSet<String>,
    assignments: HashMap<String, Vec<usize>>,
    offsets: HashMap<usize, u64>,
}

impl ConsumerGroupManager {
    pub fn persistent(root: PathBuf) -> Self {
        Self {
            root: Some(root),
            ..Self::default()
        }
    }
    fn checkpoint(&self, topic: &str, group: &str) -> Option<PathBuf> {
        let name = group
            .as_bytes()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        self.root
            .as_ref()
            .map(|root| root.join(topic).join(format!("group-{name}.json")))
    }
    pub fn join(
        &mut self,
        topic: &str,
        group: &str,
        consumer: String,
        reset: OffsetReset,
        latest: &[u64],
    ) -> Result<Vec<usize>, String> {
        if group.trim().is_empty()
            || group.len() > 96
            || consumer.trim().is_empty()
            || consumer.len() > 128
        {
            return Err("group and consumer require 1-96 and 1-128 bytes respectively".into());
        }
        let partitions = latest.len();
        let key = key(topic, group);
        let path = self.checkpoint(topic, group);
        let state = match self.groups.entry(key) {
            std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::hash_map::Entry::Vacant(e) => {
                let mut state = Group::default();
                if let Some(path) = path {
                    match fs::read(path) {
                        Ok(data) => {
                            state.offsets =
                                serde_json::from_slice(&data).map_err(|e| e.to_string())?
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => return Err(e.to_string()),
                    }
                }
                e.insert(state)
            }
        };
        if !state.consumers.insert(consumer.clone()) {
            return Err(format!(
                "consumer '{consumer}' is already connected to group '{group}'"
            ));
        }
        for (partition, &end) in latest.iter().enumerate() {
            state.offsets.entry(partition).or_insert(match reset {
                OffsetReset::Earliest => 0,
                OffsetReset::Latest => end,
            });
        }
        rebalance(state, partitions);
        Ok(state
            .assignments
            .get(&consumer)
            .cloned()
            .unwrap_or_default())
    }
    pub fn assignments(&self, topic: &str, group: &str, consumer: &str) -> Vec<usize> {
        self.groups
            .get(&key(topic, group))
            .and_then(|g| g.assignments.get(consumer))
            .cloned()
            .unwrap_or_default()
    }
    pub fn next_offset(&self, topic: &str, group: &str, partition: usize) -> u64 {
        self.groups
            .get(&key(topic, group))
            .and_then(|g| g.offsets.get(&partition))
            .copied()
            .unwrap_or(0)
    }
    pub fn owns(&self, topic: &str, group: &str, consumer: &str, partition: usize) -> bool {
        self.groups
            .get(&key(topic, group))
            .and_then(|g| g.assignments.get(consumer))
            .is_some_and(|ids| ids.contains(&partition))
    }
    pub fn commit(
        &mut self,
        topic: &str,
        group: &str,
        consumer: &str,
        partition: usize,
        next_offset: u64,
    ) -> anyhow::Result<()> {
        if !self.owns(topic, group, consumer, partition) {
            return Ok(());
        }
        let path = self.checkpoint(topic, group);
        let state = self.groups.get_mut(&key(topic, group)).unwrap();
        if next_offset <= state.offsets[&partition] {
            return Ok(());
        }
        let mut offsets = state.offsets.clone();
        offsets.insert(partition, next_offset);
        if let Some(path) = path {
            let temp = path.with_extension("tmp");
            if temp.is_symlink() {
                anyhow::bail!("invalid checkpoint path");
            }
            let mut file = fs::File::create(&temp)?;
            serde_json::to_writer(&mut file, &offsets)?;
            file.sync_all()?;
            drop(file);
            fs::rename(temp, path)?;
        }
        state.offsets = offsets;
        Ok(())
    }
    pub fn leave(&mut self, topic: &str, group: &str, consumer: &str, partitions: usize) {
        let group_key = key(topic, group);
        if let Some(state) = self.groups.get_mut(&group_key) {
            state.consumers.remove(consumer);
            if state.consumers.is_empty() {
                self.groups.remove(&group_key);
            } else {
                rebalance(state, partitions);
            }
        }
    }
}
fn key(topic: &str, group: &str) -> String {
    format!("{topic}\u{0}{group}")
}
fn rebalance(group: &mut Group, partitions: usize) {
    let mut consumers: Vec<_> = group.consumers.iter().cloned().collect();
    consumers.sort();
    group.assignments.clear();
    for partition in 0..partitions {
        group
            .assignments
            .entry(consumers[partition % consumers.len()].clone())
            .or_default()
            .push(partition);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn balances_partitions() {
        let mut groups = ConsumerGroupManager::default();
        groups
            .join(
                "events",
                "workers",
                "a".into(),
                OffsetReset::Earliest,
                &[0, 0, 0],
            )
            .unwrap();
        groups
            .join(
                "events",
                "workers",
                "b".into(),
                OffsetReset::Earliest,
                &[0, 0, 0],
            )
            .unwrap();
        assert_eq!(groups.assignments("events", "workers", "a"), vec![0, 2]);
        assert_eq!(groups.assignments("events", "workers", "b"), vec![1]);
    }
}
