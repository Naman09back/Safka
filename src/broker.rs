use crate::models::{PartitionInfo, Record, TopicInfo};
use anyhow::{bail, Context, Result};
use std::{
    collections::{HashMap, VecDeque},
    fs::{self, OpenOptions},
    io::{BufRead, BufReader, Write},
    path::PathBuf,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex, RwLock,
    },
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Clone)]
pub struct BrokerConfig {
    pub data_dir: PathBuf,
    pub partitions: usize,
    pub retention: usize,
}
pub struct Broker {
    topics: RwLock<HashMap<String, Arc<Topic>>>,
    config: BrokerConfig,
}
struct Topic {
    name: String,
    partitions: Vec<Mutex<Partition>>,
    round_robin: AtomicUsize,
}
struct Partition {
    records: VecDeque<Record>,
    next_offset: u64,
    log_path: PathBuf,
    retention: usize,
}

impl Broker {
    pub fn new(config: BrokerConfig) -> Result<Self> {
        if config.partitions == 0 || config.retention == 0 {
            bail!("partitions and retention must be greater than zero");
        }
        fs::create_dir_all(&config.data_dir).context("create SAFKA_DATA_DIR")?;
        let broker = Self {
            topics: RwLock::new(HashMap::new()),
            config,
        };
        for entry in fs::read_dir(&broker.config.data_dir)? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                if let Some(name) = entry.file_name().to_str().filter(|n| valid_name(n)) {
                    broker
                        .topic(name)
                        .with_context(|| format!("restore topic {name}"))?;
                }
            }
        }
        Ok(broker)
    }
    pub fn produce(
        &self,
        topic: &str,
        value: String,
        key: Option<String>,
        requested: Option<usize>,
    ) -> Result<(usize, u64)> {
        let topic = self.topic(topic)?;
        let id = requested.unwrap_or_else(|| {
            topic.round_robin.fetch_add(1, Ordering::Relaxed) % topic.partitions.len()
        });
        let mut partition = topic
            .partitions
            .get(id)
            .context("requested partition does not exist")?
            .lock()
            .map_err(|_| anyhow::anyhow!("partition lock poisoned"))?;
        let offset = partition.append(value, key)?;
        Ok((id, offset))
    }
    pub fn fetch(&self, topic: &str, partition: usize, next_offset: u64) -> Result<Vec<Record>> {
        let topic = self.topic(topic)?;
        let partition = topic
            .partitions
            .get(partition)
            .context("partition does not exist")?
            .lock()
            .map_err(|_| anyhow::anyhow!("partition lock poisoned"))?;
        Ok(partition
            .records
            .iter()
            .filter(|r| r.offset >= next_offset)
            .take(16)
            .cloned()
            .collect())
    }
    pub fn partition_count(&self, topic: &str) -> Result<usize> {
        Ok(self.topic(topic)?.partitions.len())
    }
    pub fn latest_offset(&self, topic: &str, partition: usize) -> Result<u64> {
        Ok(self
            .topic(topic)?
            .partitions
            .get(partition)
            .context("partition does not exist")?
            .lock()
            .map_err(|_| anyhow::anyhow!("partition lock poisoned"))?
            .next_offset)
    }
    pub fn topics(&self) -> Vec<TopicInfo> {
        let topics = self.topics.read().expect("topics lock poisoned");
        let mut result: Vec<_> = topics
            .values()
            .map(|topic| TopicInfo {
                name: topic.name.clone(),
                partitions: topic
                    .partitions
                    .iter()
                    .enumerate()
                    .map(|(id, p)| {
                        let p = p.lock().expect("partition lock poisoned");
                        PartitionInfo {
                            id,
                            next_offset: p.next_offset,
                            retained_records: p.records.len(),
                        }
                    })
                    .collect(),
            })
            .collect();
        result.sort_by(|a, b| a.name.cmp(&b.name));
        result
    }
    fn topic(&self, name: &str) -> Result<Arc<Topic>> {
        if !valid_name(name) {
            bail!("topic names may contain only letters, numbers, '.', '_' and '-'");
        }
        if let Some(topic) = self
            .topics
            .read()
            .expect("topics lock poisoned")
            .get(name)
            .cloned()
        {
            return Ok(topic);
        }
        let mut topics = self.topics.write().expect("topics lock poisoned");
        if let Some(topic) = topics.get(name).cloned() {
            return Ok(topic);
        }
        if topics
            .keys()
            .any(|existing| existing.eq_ignore_ascii_case(name))
        {
            bail!("topic already exists with different capitalization");
        }
        let topic = Arc::new(Topic::open(name.to_owned(), &self.config)?);
        topics.insert(name.to_owned(), topic.clone());
        Ok(topic)
    }
}
impl Topic {
    fn open(name: String, config: &BrokerConfig) -> Result<Self> {
        let dir = config.data_dir.join(&name);
        if dir.is_symlink() {
            bail!("topic directory cannot be a symlink");
        }
        fs::create_dir_all(&dir)?;
        let mut partitions = Vec::with_capacity(config.partitions);
        for id in 0..config.partitions {
            partitions.push(Mutex::new(Partition::open(
                dir.join(format!("{id}.jsonl")),
                config.retention,
            )?));
        }
        Ok(Self {
            name,
            partitions,
            round_robin: AtomicUsize::new(0),
        })
    }
}
impl Partition {
    fn open(path: PathBuf, retention: usize) -> Result<Self> {
        let mut records = VecDeque::new();
        if path.is_symlink() {
            bail!("log cannot be a symlink");
        }
        if path.exists() {
            for line in BufReader::new(fs::File::open(&path)?).lines() {
                let record: Record = serde_json::from_str(&line.context("read log line")?)
                    .context("decode log record")?;
                records.push_back(record);
                if records.len() > retention {
                    records.pop_front();
                }
            }
        }

        let next_offset = records.back().map_or(0, |r| r.offset + 1);
        Ok(Self {
            records,
            next_offset,
            log_path: path,
            retention,
        })
    }
    fn append(&mut self, value: String, key: Option<String>) -> Result<u64> {
        let offset = self.next_offset;
        let timestamp_ms = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis();
        let record = Record {
            offset,
            timestamp_ms,
            key,
            value,
        };
        let mut log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log_path)?;
        let mut bytes = serde_json::to_vec(&record)?;
        bytes.push(b'\n');
        log.write_all(&bytes)?;
        log.sync_data()?;
        self.records.push_back(record);
        self.next_offset += 1;
        while self.records.len() > self.retention {
            self.records.pop_front();
        }
        Ok(offset)
    }
}
fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && !name.ends_with('.')
        && name.len() <= 249
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn config() -> BrokerConfig {
        static ID: AtomicUsize = AtomicUsize::new(0);
        BrokerConfig {
            data_dir: std::env::temp_dir().join(format!(
                "safka-test-{}-{}",
                ID.fetch_add(1, Ordering::Relaxed),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            )),
            partitions: 2,
            retention: 2,
        }
    }
    #[test]
    fn restores_topics_and_retained_tail() {
        let cfg = config();
        let broker = Broker::new(cfg.clone()).unwrap();
        for name in [".", "..", "../x", "x.", ""] {
            assert!(broker.partition_count(name).is_err());
        }
        for i in 0..5 {
            broker
                .produce("orders", i.to_string(), None, Some(0))
                .unwrap();
        }
        drop(broker);
        let restored = Broker::new(cfg.clone()).unwrap();
        assert_eq!(restored.topics()[0].partitions[0].next_offset, 5);
        assert_eq!(restored.fetch("orders", 0, 0).unwrap()[0].offset, 3);
        assert_eq!(
            restored
                .produce("orders", "new".into(), None, Some(0))
                .unwrap(),
            (0, 5)
        );
        fs::remove_dir_all(cfg.data_dir).unwrap();
    }
    #[test]
    fn partitions_round_robin_and_retention_work() {
        let broker = Broker::new(config()).unwrap();
        assert_eq!(
            broker.produce("orders", "a".into(), None, None).unwrap().0,
            0
        );
        assert_eq!(
            broker.produce("orders", "b".into(), None, None).unwrap().0,
            1
        );
        for value in ["c", "d", "e"] {
            broker
                .produce("orders", value.into(), None, Some(0))
                .unwrap();
        }
        let records = broker.fetch("orders", 0, 0).unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].value, "d");
    }
}
