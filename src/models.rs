use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientCommand {
    Produce {
        topic: String,
        value: String,
        key: Option<String>,
        partition: Option<usize>,
    },
    Subscribe {
        topic: String,
        group: String,
        consumer: String,
        #[serde(default)]
        from: OffsetReset,
    },
    Ping,
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct Record {
    pub offset: u64,
    pub timestamp_ms: u128,
    pub key: Option<String>,
    pub value: String,
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerEvent {
    Ack {
        topic: String,
        partition: usize,
        offset: u64,
    },
    Record {
        topic: String,
        partition: usize,
        record: Record,
    },
    Subscribed {
        topic: String,
        group: String,
        consumer: String,
        partitions: Vec<usize>,
    },
    Pong,
    Error {
        message: String,
    },
}

#[derive(Debug, Deserialize, Clone, Copy, Default)]
#[serde(rename_all = "snake_case")]
pub enum OffsetReset {
    #[default]
    Earliest,
    Latest,
}

#[derive(Debug, Serialize)]
pub struct TopicInfo {
    pub name: String,
    pub partitions: Vec<PartitionInfo>,
}
#[derive(Debug, Serialize)]
pub struct PartitionInfo {
    pub id: usize,
    pub next_offset: u64,
    pub retained_records: usize,
}
