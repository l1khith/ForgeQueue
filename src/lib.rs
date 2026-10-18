//! ForgeQueue — Top-level unified facade re-exporting all sub-crates.

pub use forgequeue_core as core;
pub use forgequeue_protocol as protocol;
pub use forgequeue_storage as storage;
pub use forgequeue_broker as broker;
pub use forgequeue_client as client;
pub use forgequeue_server as server;

// Flat ergonomics re-exports
pub use forgequeue_core::{AckLevel, ForgeError, ForgeResult, ProtocolErrorCode, Record};
pub use forgequeue_protocol::{ApiKey, Frame, FrameDecoder, FrameHeader};
pub use forgequeue_storage::{PartitionLog, Segment, SegmentIndex};
pub use forgequeue_broker::{BrokerEngine, PollResult, PublishResult, TopicMetadata};
pub use forgequeue_client::ForgeClient;
pub use forgequeue_server::api;
pub use forgequeue_server::api::create_router;
pub use forgequeue_server::TcpDataServer;
