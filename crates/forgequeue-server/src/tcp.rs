use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::{error, info};

use forgequeue_broker::engine::BrokerEngine;
use forgequeue_core::ProtocolErrorCode;
use forgequeue_core::{ForgeError, ForgeResult};
use forgequeue_protocol::codec::FrameDecoder;
use forgequeue_protocol::frame::{ApiKey, Frame, FrameHeader};
use forgequeue_protocol::messages::{
    BatchFetchRequest, BatchFetchResponse, BatchProduceRequest, BatchProduceResponse, FetchRequest,
    FetchResponse, OffsetCommitRequest, OffsetCommitResponse, OffsetFetchRequest,
    OffsetFetchResponse, ProduceRequest, ProduceResponse, ReplicaFetchRequest,
    ReplicaFetchResponse,
};

/// TCP Data Plane Server handling high-throughput binary protocol requests.
pub struct TcpDataServer {
    broker: Arc<BrokerEngine>,
    addr: SocketAddr,
}

impl TcpDataServer {
    pub fn new(broker: Arc<BrokerEngine>, addr: SocketAddr) -> Self {
        Self { broker, addr }
    }

    /// Runs the TCP accept loop until cancellation.
    pub async fn run(&self) -> ForgeResult<()> {
        let listener = TcpListener::bind(self.addr).await?;
        info!("ForgeQueue TCP Data Plane listening on tcp://{}", self.addr);

        loop {
            match listener.accept().await {
                Ok((socket, remote_addr)) => {
                    let broker = Arc::clone(&self.broker);
                    tokio::spawn(async move {
                        if let Err(e) = Self::handle_connection(broker, socket).await {
                            error!("Connection error from {}: {:?}", remote_addr, e);
                        }
                    });
                }
                Err(e) => {
                    error!("TCP accept error: {:?}", e);
                }
            }
        }
    }

    async fn handle_connection(
        broker: Arc<BrokerEngine>,
        mut socket: TcpStream,
    ) -> ForgeResult<()> {
        let mut decoder = FrameDecoder::new();
        let mut read_buf = [0u8; 16 * 1024];

        loop {
            let n = match socket.read(&mut read_buf).await {
                Ok(0) => break, // Client disconnected cleanly
                Ok(bytes_read) => bytes_read,
                Err(e) => return Err(ForgeError::Io(e)),
            };

            decoder.push_bytes(&read_buf[..n]);

            while let Some(frame) = decoder.decode_next()? {
                let correlation_id = frame.header.correlation_id;
                let response_frame = Self::process_frame(&broker, frame).await;
                let encoded = FrameDecoder::encode(
                    response_frame.header.api_key,
                    correlation_id,
                    0,
                    response_frame.body,
                );
                socket.write_all(&encoded).await?;
            }
        }

        Ok(())
    }

    async fn process_frame(broker: &Arc<BrokerEngine>, frame: Frame) -> Frame {
        match frame.header.api_key {
            ApiKey::Produce => match ProduceRequest::decode(frame.body) {
                Ok(req) => {
                    let topic_name = req.topic.clone();
                    let partition = req.partition;
                    match broker
                        .publish_idempotent(
                            &req.topic,
                            req.key,
                            req.payload,
                            Some(req.partition),
                            req.producer_id,
                            req.producer_epoch,
                            req.sequence_number,
                            req.ack_level,
                        )
                        .await
                    {
                        Ok(res) => {
                            let resp = ProduceResponse {
                                error_code: ProtocolErrorCode::Ok,
                                topic: topic_name,
                                partition: res.partition,
                                offset: res.offset,
                                timestamp_ms: std::time::SystemTime::now()
                                    .duration_since(std::time::UNIX_EPOCH)
                                    .map(|d| d.as_millis() as u64)
                                    .unwrap_or(0),
                            };
                            let header = FrameHeader {
                                magic: frame.header.magic,
                                version: frame.header.version,
                                api_key: ApiKey::ProduceResponse,
                                flags: frame.header.flags,
                                correlation_id: frame.header.correlation_id,
                                message_length: 0,
                            };
                            Frame {
                                header,
                                body: resp.encode(),
                            }
                        }
                        Err(e) => {
                            let code = match e {
                                ForgeError::Storage(s) if s.contains("INVALID_PRODUCER_EPOCH") => {
                                    ProtocolErrorCode::InvalidProducerEpoch
                                }
                                ForgeError::Storage(s) if s.contains("OUT_OF_ORDER_SEQUENCE") => {
                                    ProtocolErrorCode::OutOfOrderSequence
                                }
                                ForgeError::TopicNotFound(_) => ProtocolErrorCode::UnknownTopic,
                                ForgeError::PartitionNotFound { .. } => {
                                    ProtocolErrorCode::UnknownPartition
                                }
                                _ => ProtocolErrorCode::InternalError,
                            };
                            let resp = ProduceResponse {
                                error_code: code,
                                topic: topic_name,
                                partition,
                                offset: 0,
                                timestamp_ms: 0,
                            };
                            let header = FrameHeader {
                                magic: frame.header.magic,
                                version: frame.header.version,
                                api_key: ApiKey::ProduceResponse,
                                flags: frame.header.flags,
                                correlation_id: frame.header.correlation_id,
                                message_length: 0,
                            };
                            Frame {
                                header,
                                body: resp.encode(),
                            }
                        }
                    }
                }
                Err(_) => {
                    let resp = ProduceResponse {
                        error_code: ProtocolErrorCode::InvalidFrame,
                        topic: String::new(),
                        partition: 0,
                        offset: 0,
                        timestamp_ms: 0,
                    };
                    let header = FrameHeader {
                        magic: frame.header.magic,
                        version: frame.header.version,
                        api_key: ApiKey::ProduceResponse,
                        flags: frame.header.flags,
                        correlation_id: frame.header.correlation_id,
                        message_length: 0,
                    };
                    Frame {
                        header,
                        body: resp.encode(),
                    }
                }
            },

            ApiKey::Fetch => match FetchRequest::decode(frame.body) {
                Ok(req) => {
                    let topic_name = req.topic.clone();
                    let partition = req.partition;
                    match broker
                        .read(
                            &req.topic,
                            req.partition,
                            req.offset,
                            req.max_records as usize,
                        )
                        .await
                    {
                        Ok(records) => {
                            let high_watermark =
                                records.last().map_or(req.offset, |r| r.offset + 1);
                            let resp = FetchResponse {
                                error_code: ProtocolErrorCode::Ok,
                                topic: topic_name,
                                partition,
                                high_watermark,
                                records,
                            };
                            let header = FrameHeader {
                                magic: frame.header.magic,
                                version: frame.header.version,
                                api_key: ApiKey::FetchResponse,
                                flags: frame.header.flags,
                                correlation_id: frame.header.correlation_id,
                                message_length: 0,
                            };
                            Frame {
                                header,
                                body: resp.encode(),
                            }
                        }
                        Err(e) => {
                            let code = match e {
                                ForgeError::OffsetOutOfRange { .. } => {
                                    ProtocolErrorCode::OffsetOutOfRange
                                }
                                ForgeError::TopicNotFound(_) => ProtocolErrorCode::UnknownTopic,
                                ForgeError::PartitionNotFound { .. } => {
                                    ProtocolErrorCode::UnknownPartition
                                }
                                _ => ProtocolErrorCode::InternalError,
                            };
                            let resp = FetchResponse {
                                error_code: code,
                                topic: topic_name,
                                partition,
                                high_watermark: 0,
                                records: Vec::new(),
                            };
                            let header = FrameHeader {
                                magic: frame.header.magic,
                                version: frame.header.version,
                                api_key: ApiKey::FetchResponse,
                                flags: frame.header.flags,
                                correlation_id: frame.header.correlation_id,
                                message_length: 0,
                            };
                            Frame {
                                header,
                                body: resp.encode(),
                            }
                        }
                    }
                }
                Err(_) => {
                    let resp = FetchResponse {
                        error_code: ProtocolErrorCode::InvalidFrame,
                        topic: String::new(),
                        partition: 0,
                        high_watermark: 0,
                        records: Vec::new(),
                    };
                    let header = FrameHeader {
                        magic: frame.header.magic,
                        version: frame.header.version,
                        api_key: ApiKey::FetchResponse,
                        flags: frame.header.flags,
                        correlation_id: frame.header.correlation_id,
                        message_length: 0,
                    };
                    Frame {
                        header,
                        body: resp.encode(),
                    }
                }
            },

            ApiKey::OffsetCommit => match OffsetCommitRequest::decode(frame.body) {
                Ok(req) => {
                    let (group, topic, partition, offset) =
                        (req.group, req.topic, req.partition, req.offset);
                    let result = broker.commit_offset(&group, &topic, partition, offset);
                    let (error_code, committed_offset) = match result {
                        Ok(_) => (ProtocolErrorCode::Ok, offset),
                        Err(e) => {
                            let code = match e {
                                ForgeError::GroupNotFound(_) => ProtocolErrorCode::UnknownTopic,
                                ForgeError::Storage(ref s) if s.contains("INV-09 violation") => {
                                    ProtocolErrorCode::OutOfOrderSequence
                                }
                                _ => ProtocolErrorCode::InternalError,
                            };
                            (code, 0)
                        }
                    };

                    let resp = OffsetCommitResponse {
                        error_code,
                        group,
                        topic,
                        partition,
                        committed_offset,
                    };

                    let header = FrameHeader {
                        magic: frame.header.magic,
                        version: frame.header.version,
                        api_key: ApiKey::OffsetCommitResponse,
                        flags: frame.header.flags,
                        correlation_id: frame.header.correlation_id,
                        message_length: 0,
                    };
                    Frame {
                        header,
                        body: resp.encode(),
                    }
                }
                Err(_) => {
                    let resp = OffsetCommitResponse {
                        error_code: ProtocolErrorCode::InvalidFrame,
                        group: String::new(),
                        topic: String::new(),
                        partition: 0,
                        committed_offset: 0,
                    };
                    let header = FrameHeader {
                        magic: frame.header.magic,
                        version: frame.header.version,
                        api_key: ApiKey::OffsetCommitResponse,
                        flags: frame.header.flags,
                        correlation_id: frame.header.correlation_id,
                        message_length: 0,
                    };
                    Frame {
                        header,
                        body: resp.encode(),
                    }
                }
            },

            ApiKey::OffsetFetch => match OffsetFetchRequest::decode(frame.body) {
                Ok(req) => {
                    let offset = broker.get_offset(&req.group, &req.topic, req.partition);
                    let resp = OffsetFetchResponse {
                        error_code: ProtocolErrorCode::Ok,
                        group: req.group,
                        topic: req.topic,
                        partition: req.partition,
                        offset,
                    };
                    let header = FrameHeader {
                        magic: frame.header.magic,
                        version: frame.header.version,
                        api_key: ApiKey::OffsetFetchResponse,
                        flags: frame.header.flags,
                        correlation_id: frame.header.correlation_id,
                        message_length: 0,
                    };
                    Frame {
                        header,
                        body: resp.encode(),
                    }
                }
                Err(_) => {
                    let resp = OffsetFetchResponse {
                        error_code: ProtocolErrorCode::InvalidFrame,
                        group: String::new(),
                        topic: String::new(),
                        partition: 0,
                        offset: None,
                    };
                    let header = FrameHeader {
                        magic: frame.header.magic,
                        version: frame.header.version,
                        api_key: ApiKey::OffsetFetchResponse,
                        flags: frame.header.flags,
                        correlation_id: frame.header.correlation_id,
                        message_length: 0,
                    };
                    Frame {
                        header,
                        body: resp.encode(),
                    }
                }
            },

            ApiKey::ReplicaFetch => match ReplicaFetchRequest::decode(frame.body) {
                Ok(req) => {
                    let topic_name = req.topic.clone();
                    let partition = req.partition;
                    let leader_epoch = req.leader_epoch;

                    // Read records from the requested offset for follower replication
                    match broker
                        .read(&req.topic, req.partition, req.fetch_offset, 1000)
                        .await
                    {
                        Ok(records) => {
                            let high_watermark =
                                records.last().map_or(req.fetch_offset, |r| r.offset + 1);
                            let resp = ReplicaFetchResponse {
                                error_code: ProtocolErrorCode::Ok,
                                topic: topic_name,
                                partition,
                                leader_epoch,
                                high_watermark,
                                records,
                            };
                            let header = FrameHeader {
                                magic: frame.header.magic,
                                version: frame.header.version,
                                api_key: ApiKey::ReplicaFetchResponse,
                                flags: frame.header.flags,
                                correlation_id: frame.header.correlation_id,
                                message_length: 0,
                            };
                            Frame {
                                header,
                                body: resp.encode(),
                            }
                        }
                        Err(e) => {
                            let code = match e {
                                ForgeError::OffsetOutOfRange { .. } => {
                                    ProtocolErrorCode::OffsetOutOfRange
                                }
                                ForgeError::TopicNotFound(_) => ProtocolErrorCode::UnknownTopic,
                                ForgeError::PartitionNotFound { .. } => {
                                    ProtocolErrorCode::UnknownPartition
                                }
                                _ => ProtocolErrorCode::InternalError,
                            };
                            let resp = ReplicaFetchResponse {
                                error_code: code,
                                topic: topic_name,
                                partition,
                                leader_epoch,
                                high_watermark: 0,
                                records: Vec::new(),
                            };
                            let header = FrameHeader {
                                magic: frame.header.magic,
                                version: frame.header.version,
                                api_key: ApiKey::ReplicaFetchResponse,
                                flags: frame.header.flags,
                                correlation_id: frame.header.correlation_id,
                                message_length: 0,
                            };
                            Frame {
                                header,
                                body: resp.encode(),
                            }
                        }
                    }
                }
                Err(_) => {
                    let resp = ReplicaFetchResponse {
                        error_code: ProtocolErrorCode::InvalidFrame,
                        topic: String::new(),
                        partition: 0,
                        leader_epoch: 0,
                        high_watermark: 0,
                        records: Vec::new(),
                    };
                    let header = FrameHeader {
                        magic: frame.header.magic,
                        version: frame.header.version,
                        api_key: ApiKey::ReplicaFetchResponse,
                        flags: frame.header.flags,
                        correlation_id: frame.header.correlation_id,
                        message_length: 0,
                    };
                    Frame {
                        header,
                        body: resp.encode(),
                    }
                }
            },

            ApiKey::BatchProduce => match BatchProduceRequest::decode(frame.body) {
                Ok(req) => {
                    let topic_name = req.topic.clone();
                    let partition = req.partition;
                    let count = req.records.len() as u32;

                    // Convert batch records to internal payload tuples
                    let messages: Vec<(Option<bytes::Bytes>, bytes::Bytes)> = req
                        .records
                        .into_iter()
                        .map(|r| (r.key, r.payload))
                        .collect();

                    match broker
                        .publish_batch_with_ack(&topic_name, partition, messages, req.ack_level)
                        .await
                    {
                        Ok(res) => {
                            let base_offset = res.offsets.first().copied().unwrap_or(0);
                            let resp = BatchProduceResponse {
                                error_code: ProtocolErrorCode::Ok,
                                topic: topic_name,
                                partition,
                                base_offset,
                                count,
                                timestamp_ms: std::time::SystemTime::now()
                                    .duration_since(std::time::UNIX_EPOCH)
                                    .map(|d| d.as_millis() as u64)
                                    .unwrap_or(0),
                            };
                            let header = FrameHeader {
                                magic: frame.header.magic,
                                version: frame.header.version,
                                api_key: ApiKey::BatchProduceResponse,
                                flags: frame.header.flags,
                                correlation_id: frame.header.correlation_id,
                                message_length: 0,
                            };
                            Frame {
                                header,
                                body: resp.encode(),
                            }
                        }
                        Err(e) => {
                            let code = match e {
                                ForgeError::TopicNotFound(_) => ProtocolErrorCode::UnknownTopic,
                                ForgeError::PartitionNotFound { .. } => {
                                    ProtocolErrorCode::UnknownPartition
                                }
                                ForgeError::Storage(ref s) if s.contains("DISK_FULL") => {
                                    ProtocolErrorCode::DiskFull
                                }
                                _ => ProtocolErrorCode::InternalError,
                            };
                            let resp = BatchProduceResponse {
                                error_code: code,
                                topic: topic_name,
                                partition,
                                base_offset: 0,
                                count: 0,
                                timestamp_ms: 0,
                            };
                            let header = FrameHeader {
                                magic: frame.header.magic,
                                version: frame.header.version,
                                api_key: ApiKey::BatchProduceResponse,
                                flags: frame.header.flags,
                                correlation_id: frame.header.correlation_id,
                                message_length: 0,
                            };
                            Frame {
                                header,
                                body: resp.encode(),
                            }
                        }
                    }
                }
                Err(_) => {
                    let resp = BatchProduceResponse {
                        error_code: ProtocolErrorCode::InvalidFrame,
                        topic: String::new(),
                        partition: 0,
                        base_offset: 0,
                        count: 0,
                        timestamp_ms: 0,
                    };
                    let header = FrameHeader {
                        magic: frame.header.magic,
                        version: frame.header.version,
                        api_key: ApiKey::BatchProduceResponse,
                        flags: frame.header.flags,
                        correlation_id: frame.header.correlation_id,
                        message_length: 0,
                    };
                    Frame {
                        header,
                        body: resp.encode(),
                    }
                }
            },

            ApiKey::BatchFetch => match BatchFetchRequest::decode(frame.body) {
                Ok(req) => {
                    let topic_name = req.topic.clone();
                    let partition = req.partition;
                    match broker
                        .read_raw_slice(
                            &req.topic,
                            req.partition,
                            req.offset,
                            req.max_bytes as usize,
                        )
                        .await
                    {
                        Ok(raw_records) => {
                            let resp = BatchFetchResponse {
                                error_code: ProtocolErrorCode::Ok,
                                topic: topic_name,
                                partition,
                                high_watermark: req.offset,
                                raw_records,
                            };
                            let header = FrameHeader {
                                magic: frame.header.magic,
                                version: frame.header.version,
                                api_key: ApiKey::BatchFetchResponse,
                                flags: frame.header.flags,
                                correlation_id: frame.header.correlation_id,
                                message_length: 0,
                            };
                            Frame {
                                header,
                                body: resp.encode(),
                            }
                        }
                        Err(e) => {
                            let code = match e {
                                ForgeError::OffsetOutOfRange { .. } => {
                                    ProtocolErrorCode::OffsetOutOfRange
                                }
                                ForgeError::TopicNotFound(_) => ProtocolErrorCode::UnknownTopic,
                                ForgeError::PartitionNotFound { .. } => {
                                    ProtocolErrorCode::UnknownPartition
                                }
                                _ => ProtocolErrorCode::InternalError,
                            };
                            let resp = BatchFetchResponse {
                                error_code: code,
                                topic: topic_name,
                                partition,
                                high_watermark: 0,
                                raw_records: bytes::Bytes::new(),
                            };
                            let header = FrameHeader {
                                magic: frame.header.magic,
                                version: frame.header.version,
                                api_key: ApiKey::BatchFetchResponse,
                                flags: frame.header.flags,
                                correlation_id: frame.header.correlation_id,
                                message_length: 0,
                            };
                            Frame {
                                header,
                                body: resp.encode(),
                            }
                        }
                    }
                }
                Err(_) => {
                    let resp = BatchFetchResponse {
                        error_code: ProtocolErrorCode::InvalidFrame,
                        topic: String::new(),
                        partition: 0,
                        high_watermark: 0,
                        raw_records: bytes::Bytes::new(),
                    };
                    let header = FrameHeader {
                        magic: frame.header.magic,
                        version: frame.header.version,
                        api_key: ApiKey::BatchFetchResponse,
                        flags: frame.header.flags,
                        correlation_id: frame.header.correlation_id,
                        message_length: 0,
                    };
                    Frame {
                        header,
                        body: resp.encode(),
                    }
                }
            },

            _ => {
                let header = FrameHeader {
                    magic: frame.header.magic,
                    version: frame.header.version,
                    api_key: ApiKey::Unknown,
                    flags: frame.header.flags,
                    correlation_id: frame.header.correlation_id,
                    message_length: 0,
                };
                Frame {
                    header,
                    body: bytes::Bytes::new(),
                }
            }
        }
    }
}
