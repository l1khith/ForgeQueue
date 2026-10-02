use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize)]
pub struct CreateTopicRequest {
    pub name: String,
    pub partitions: Option<u32>,
}

#[derive(Debug, Deserialize)]
pub struct PublishMessageRequest {
    pub key: Option<String>,
    pub payload: String,
    pub partition: Option<u32>,
}

#[derive(Debug, Deserialize)]
pub struct BatchItem {
    pub key: Option<String>,
    pub payload: String,
}

#[derive(Debug, Deserialize)]
pub struct BatchPublishRequest {
    pub partition: u32,
    pub messages: Vec<BatchItem>,
}

#[derive(Debug, Deserialize)]
pub struct FetchMessagesQuery {
    pub offset: Option<u64>,
    pub limit: Option<usize>,
}

#[derive(Debug, Deserialize)]
pub struct CommitOffsetRequest {
    pub topic: String,
    pub partition: u32,
    pub offset: u64,
}

#[derive(Debug, Deserialize)]
pub struct PollMessagesRequest {
    pub topic: String,
    pub partition: u32,
    pub limit: Option<usize>,
    pub auto_commit: Option<bool>,
}

#[derive(Debug, Serialize)]
pub struct RecordDto {
    pub offset: u64,
    pub timestamp_ms: u64,
    pub key: Option<String>,
    pub payload: String,
}

impl RecordDto {
    pub fn from_record(rec: crate::storage::record::Record) -> Self {
        let key = rec.key.map(|k| String::from_utf8_lossy(&k).into_owned());
        let payload = String::from_utf8_lossy(&rec.payload).into_owned();

        Self {
            offset: rec.offset,
            timestamp_ms: rec.timestamp_ms,
            key,
            payload,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct FetchMessagesResponse {
    pub topic: String,
    pub partition: u32,
    pub count: usize,
    pub records: Vec<RecordDto>,
}

#[derive(Debug, Serialize)]
pub struct HealthResponse {
    pub status: &'static str,
    pub service: &'static str,
    pub version: &'static str,
}

#[derive(Debug, Serialize)]
pub struct MetricsResponse {
    pub topic_count: usize,
    pub consumer_offset_count: usize,
}
