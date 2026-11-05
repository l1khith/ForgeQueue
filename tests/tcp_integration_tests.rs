use bytes::Bytes;
use std::net::SocketAddr;
use std::sync::Arc;
use tempfile::tempdir;

use forgequeue::broker::engine::BrokerEngine;
use forgequeue::client::ForgeClient;
use forgequeue::core::ProtocolErrorCode;
use forgequeue::protocol::messages::{
    AckLevel, FetchRequest, OffsetCommitRequest, OffsetFetchRequest, ProduceRequest,
    ReplicaFetchRequest,
};
use forgequeue::server::TcpDataServer;

#[tokio::test]
async fn test_tcp_data_plane_end_to_end() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let broker = BrokerEngine::start(dir.path(), 2, None, None)?;
    broker.create_topic("telemetry", Some(2))?;

    // Bind to an ephemeral port
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let local_addr: SocketAddr = listener.local_addr()?;
    drop(listener); // Free for TcpDataServer

    let server = TcpDataServer::new(Arc::clone(&broker), local_addr);
    tokio::spawn(async move {
        let _ = server.run().await;
    });

    // Allow server socket to bind
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Connect client
    let mut client = ForgeClient::connect(local_addr).await?;

    // 1. Produce sequence 0
    let req0 = ProduceRequest {
        topic: "telemetry".to_string(),
        partition: 0,
        ack_level: AckLevel::Appended,
        producer_id: 5001,
        producer_epoch: 1,
        sequence_number: 0,
        key: Some(Bytes::from_static(b"device-9")),
        payload: Bytes::from_static(b"temperature=22.5C"),
    };
    let res0 = client.produce(req0).await?;
    assert_eq!(res0.error_code, ProtocolErrorCode::Ok);
    assert_eq!(res0.offset, 0);

    // 2. Duplicate retry (seq 0) -> deduplication returns existing offset 0
    let req0_retry = ProduceRequest {
        topic: "telemetry".to_string(),
        partition: 0,
        ack_level: AckLevel::Appended,
        producer_id: 5001,
        producer_epoch: 1,
        sequence_number: 0,
        key: Some(Bytes::from_static(b"device-9")),
        payload: Bytes::from_static(b"temperature=22.5C"),
    };
    let res0_retry = client.produce(req0_retry).await?;
    assert_eq!(res0_retry.error_code, ProtocolErrorCode::Ok);
    assert_eq!(res0_retry.offset, 0);

    // 3. Monotonic next sequence (seq 1) -> offset 1
    let req1 = ProduceRequest {
        topic: "telemetry".to_string(),
        partition: 0,
        ack_level: AckLevel::Appended,
        producer_id: 5001,
        producer_epoch: 1,
        sequence_number: 1,
        key: Some(Bytes::from_static(b"device-9")),
        payload: Bytes::from_static(b"temperature=22.8C"),
    };
    let res1 = client.produce(req1).await?;
    assert_eq!(res1.error_code, ProtocolErrorCode::Ok);
    assert_eq!(res1.offset, 1);

    // 4. Fetch records from partition 0
    let fetch_req = FetchRequest {
        topic: "telemetry".to_string(),
        partition: 0,
        offset: 0,
        max_records: 10,
    };
    let fetch_res = client.fetch(fetch_req).await?;
    assert_eq!(fetch_res.error_code, ProtocolErrorCode::Ok);
    assert_eq!(fetch_res.records.len(), 2);
    assert_eq!(fetch_res.records[0].offset, 0);
    assert_eq!(
        fetch_res.records[0].payload,
        Bytes::from_static(b"temperature=22.5C")
    );
    assert_eq!(fetch_res.records[1].offset, 1);
    assert_eq!(
        fetch_res.records[1].payload,
        Bytes::from_static(b"temperature=22.8C")
    );

    // 5. Out of order sequence (seq 5 instead of 2) -> rejected
    let req_ooo = ProduceRequest {
        topic: "telemetry".to_string(),
        partition: 0,
        ack_level: AckLevel::Appended,
        producer_id: 5001,
        producer_epoch: 1,
        sequence_number: 5,
        key: None,
        payload: Bytes::from_static(b"out of order"),
    };
    let res_ooo = client.produce(req_ooo).await?;
    assert_eq!(res_ooo.error_code, ProtocolErrorCode::OutOfOrderSequence);

    // 6. Stale epoch (epoch 0 vs active 1) -> rejected
    let req_stale = ProduceRequest {
        topic: "telemetry".to_string(),
        partition: 0,
        ack_level: AckLevel::Appended,
        producer_id: 5001,
        producer_epoch: 0,
        sequence_number: 0,
        key: None,
        payload: Bytes::from_static(b"stale epoch"),
    };
    let res_stale = client.produce(req_stale).await?;
    assert_eq!(
        res_stale.error_code,
        ProtocolErrorCode::InvalidProducerEpoch
    );

    // 7. TCP Consumer Group Offset Commit
    let commit_req = OffsetCommitRequest {
        group: "stream-workers".to_string(),
        topic: "telemetry".to_string(),
        partition: 0,
        offset: 1,
    };
    let commit_res = client.commit_offset(commit_req).await?;
    assert_eq!(commit_res.error_code, ProtocolErrorCode::Ok);
    assert_eq!(commit_res.committed_offset, 1);

    // 8. TCP Consumer Group Offset Fetch
    let fetch_off_req = OffsetFetchRequest {
        group: "stream-workers".to_string(),
        topic: "telemetry".to_string(),
        partition: 0,
    };
    let fetch_off_res = client.fetch_offset(fetch_off_req).await?;
    assert_eq!(fetch_off_res.error_code, ProtocolErrorCode::Ok);
    assert_eq!(fetch_off_res.offset, Some(1));

    // 9. Monotonicity violation over TCP (attempt backward commit: 0 < 1)
    let bad_commit = OffsetCommitRequest {
        group: "stream-workers".to_string(),
        topic: "telemetry".to_string(),
        partition: 0,
        offset: 0,
    };
    let bad_res = client.commit_offset(bad_commit).await?;
    assert_eq!(bad_res.error_code, ProtocolErrorCode::OutOfOrderSequence);

    // 10. Follower ReplicaFetch stream over TCP
    let replica_req = ReplicaFetchRequest {
        replica_id: 102,
        topic: "telemetry".to_string(),
        partition: 0,
        fetch_offset: 0,
        leader_epoch: 1,
        max_bytes: 65536,
    };
    let replica_res = client.replica_fetch(replica_req).await?;
    assert_eq!(replica_res.error_code, ProtocolErrorCode::Ok);
    assert_eq!(replica_res.topic, "telemetry");
    assert_eq!(replica_res.partition, 0);
    assert!(replica_res.records.len() >= 2);
    assert_eq!(
        replica_res.records[0].payload,
        Bytes::from_static(b"temperature=22.5C")
    );

    // 11. High-Throughput BatchProduce over TCP
    let batch_produce_req = forgequeue::protocol::messages::BatchProduceRequest {
        topic: "telemetry".to_string(),
        partition: 0,
        ack_level: AckLevel::Appended,
        producer_id: 5001,
        producer_epoch: 1,
        base_sequence: 100,
        base_timestamp_ms: 1700000000,
        records: vec![
            forgequeue::protocol::messages::BatchRecord {
                key: Some(Bytes::from_static(b"sensor-1")),
                payload: Bytes::from_static(b"batch-payload-1"),
                timestamp_delta_ms: 0,
            },
            forgequeue::protocol::messages::BatchRecord {
                key: Some(Bytes::from_static(b"sensor-2")),
                payload: Bytes::from_static(b"batch-payload-2"),
                timestamp_delta_ms: 1,
            },
        ],
    };
    let batch_produce_res = client.produce_batch(batch_produce_req).await?;
    assert_eq!(batch_produce_res.error_code, ProtocolErrorCode::Ok);
    assert_eq!(batch_produce_res.count, 2);
    assert_eq!(batch_produce_res.partition, 0);

    // 12. Zero-Copy BatchFetch over TCP
    let batch_fetch_req = forgequeue::protocol::messages::BatchFetchRequest {
        topic: "telemetry".to_string(),
        partition: 0,
        offset: 0,
        max_bytes: 1024 * 1024,
    };
    let batch_fetch_res = client.fetch_batch(batch_fetch_req).await?;
    assert_eq!(batch_fetch_res.error_code, ProtocolErrorCode::Ok);
    assert_eq!(batch_fetch_res.partition, 0);
    assert!(!batch_fetch_res.raw_records.is_empty());

    Ok(())
}
