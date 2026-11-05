use std::net::SocketAddr;
use std::sync::atomic::{AtomicU32, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use forgequeue_core::{ForgeError, ForgeResult};
use forgequeue_protocol::codec::FrameDecoder;
use forgequeue_protocol::frame::ApiKey;
use forgequeue_protocol::messages::{
    BatchFetchRequest, BatchFetchResponse, BatchProduceRequest, BatchProduceResponse, FetchRequest,
    FetchResponse, OffsetCommitRequest, OffsetCommitResponse, OffsetFetchRequest,
    OffsetFetchResponse, ProduceRequest, ProduceResponse, ReplicaFetchRequest,
    ReplicaFetchResponse,
};

/// High-performance asynchronous binary client for ForgeQueue TCP data plane.
pub struct ForgeClient {
    stream: TcpStream,
    decoder: FrameDecoder,
    correlation_seq: AtomicU32,
}

impl ForgeClient {
    /// Connects to a ForgeQueue broker over TCP.
    pub async fn connect(addr: SocketAddr) -> ForgeResult<Self> {
        let stream = TcpStream::connect(addr).await?;
        Ok(Self {
            stream,
            decoder: FrameDecoder::new(),
            correlation_seq: AtomicU32::new(1),
        })
    }

    /// Sends a ProduceRequest and awaits the parsed ProduceResponse.
    pub async fn produce(&mut self, req: ProduceRequest) -> ForgeResult<ProduceResponse> {
        let correlation_id = self.correlation_seq.fetch_add(1, Ordering::Relaxed);
        let encoded_body = req.encode();
        let frame = FrameDecoder::encode(ApiKey::Produce, correlation_id, 0, encoded_body);

        self.stream.write_all(&frame).await?;

        let resp_frame = self.read_frame().await?;
        ProduceResponse::decode(resp_frame.body)
    }

    /// Sends a FetchRequest and awaits the parsed FetchResponse.
    pub async fn fetch(&mut self, req: FetchRequest) -> ForgeResult<FetchResponse> {
        let correlation_id = self.correlation_seq.fetch_add(1, Ordering::Relaxed);
        let encoded_body = req.encode();
        let frame = FrameDecoder::encode(ApiKey::Fetch, correlation_id, 0, encoded_body);

        self.stream.write_all(&frame).await?;

        let resp_frame = self.read_frame().await?;
        FetchResponse::decode(resp_frame.body)
    }

    /// Sends an OffsetCommitRequest and awaits the parsed OffsetCommitResponse.
    pub async fn commit_offset(
        &mut self,
        req: OffsetCommitRequest,
    ) -> ForgeResult<OffsetCommitResponse> {
        let correlation_id = self.correlation_seq.fetch_add(1, Ordering::Relaxed);
        let encoded_body = req.encode();
        let frame = FrameDecoder::encode(ApiKey::OffsetCommit, correlation_id, 0, encoded_body);

        self.stream.write_all(&frame).await?;

        let resp_frame = self.read_frame().await?;
        OffsetCommitResponse::decode(resp_frame.body)
    }

    /// Sends an OffsetFetchRequest and awaits the parsed OffsetFetchResponse.
    pub async fn fetch_offset(
        &mut self,
        req: OffsetFetchRequest,
    ) -> ForgeResult<OffsetFetchResponse> {
        let correlation_id = self.correlation_seq.fetch_add(1, Ordering::Relaxed);
        let encoded_body = req.encode();
        let frame = FrameDecoder::encode(ApiKey::OffsetFetch, correlation_id, 0, encoded_body);

        self.stream.write_all(&frame).await?;

        let resp_frame = self.read_frame().await?;
        OffsetFetchResponse::decode(resp_frame.body)
    }

    /// Sends a ReplicaFetchRequest and awaits the parsed ReplicaFetchResponse (V3 Replication Stream).
    pub async fn replica_fetch(
        &mut self,
        req: ReplicaFetchRequest,
    ) -> ForgeResult<ReplicaFetchResponse> {
        let correlation_id = self.correlation_seq.fetch_add(1, Ordering::Relaxed);
        let encoded_body = req.encode();
        let frame = FrameDecoder::encode(ApiKey::ReplicaFetch, correlation_id, 0, encoded_body);

        self.stream.write_all(&frame).await?;

        let resp_frame = self.read_frame().await?;
        ReplicaFetchResponse::decode(resp_frame.body)
    }

    /// Sends a high-throughput BatchProduceRequest and awaits the BatchProduceResponse.
    pub async fn produce_batch(
        &mut self,
        req: BatchProduceRequest,
    ) -> ForgeResult<BatchProduceResponse> {
        let correlation_id = self.correlation_seq.fetch_add(1, Ordering::Relaxed);
        let encoded_body = req.encode();
        let frame = FrameDecoder::encode(ApiKey::BatchProduce, correlation_id, 0, encoded_body);

        self.stream.write_all(&frame).await?;

        let resp_frame = self.read_frame().await?;
        BatchProduceResponse::decode(resp_frame.body)
    }

    /// Sends a zero-copy BatchFetchRequest and awaits the raw record payload response.
    pub async fn fetch_batch(&mut self, req: BatchFetchRequest) -> ForgeResult<BatchFetchResponse> {
        let correlation_id = self.correlation_seq.fetch_add(1, Ordering::Relaxed);
        let encoded_body = req.encode();
        let frame = FrameDecoder::encode(ApiKey::BatchFetch, correlation_id, 0, encoded_body);

        self.stream.write_all(&frame).await?;

        let resp_frame = self.read_frame().await?;
        BatchFetchResponse::decode(resp_frame.body)
    }

    async fn read_frame(&mut self) -> ForgeResult<forgequeue_protocol::frame::Frame> {
        let mut buf = [0u8; 8192];
        loop {
            if let Some(frame) = self.decoder.decode_next()? {
                return Ok(frame);
            }

            let n = self.stream.read(&mut buf).await?;
            if n == 0 {
                return Err(ForgeError::Storage(
                    "Connection closed unexpectedly by broker".to_string(),
                ));
            }
            self.decoder.push_bytes(&buf[..n]);
        }
    }
}
