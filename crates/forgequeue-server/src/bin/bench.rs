use bytes::Bytes;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;
use tempfile::tempdir;

use forgequeue_broker::engine::BrokerEngine;
use forgequeue_client::ForgeClient;
use forgequeue_protocol::messages::{
    AckLevel, BatchFetchRequest, BatchProduceRequest, BatchRecord, ProduceRequest,
};
use forgequeue_server::TcpDataServer;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!(
        r#"
========================================================================
     ForgeQueue Evidence-Driven Performance Benchmark (Phase V7)
========================================================================
"#
    );

    let count: usize = match std::env::var("BENCH_COUNT") {
        Ok(s) => match s.parse() {
            Ok(v) => v,
            Err(_) => 100_000,
        },
        Err(_) => 100_000,
    };

    let dir = tempdir()?;
    let bench_dir: PathBuf = dir.path().join("bench_data");

    println!(
        "Initializing BrokerEngine at temporary path: {:?}",
        bench_dir
    );
    println!("Target message count: {}", count);
    println!("Payload size: 128 bytes per message");
    println!("------------------------------------------------------------------------\n");

    let broker = BrokerEngine::start(&bench_dir, 4, Some(50 * 1024 * 1024), Some(50_000))?;
    broker.create_topic("bench-topic", Some(4))?;

    let payload_bytes = Bytes::from(vec![0xAA; 128]);

    // =========================================================================
    // V7.5: Durability & Fsync Trade-Off Matrix
    // =========================================================================
    println!(">> [V7.5] Durability & Fsync Trade-Off Matrix (10,000 records, batch size 100)...");
    broker.create_topic("durability-none", Some(1))?;
    broker.create_topic("durability-appended", Some(1))?;
    broker.create_topic("durability-flushed", Some(1))?;

    let dur_total_records = 10_000usize;
    let dur_batch_size = 100usize;
    let dur_batches = dur_total_records / dur_batch_size;

    // Helper closure to benchmark a specific durability mode
    let run_durability_bench = |topic: &'static str, ack: AckLevel| {
        let b = Arc::clone(&broker);
        let payload = payload_bytes.clone();
        async move {
            let mut latencies = Vec::with_capacity(dur_batches);
            let start = Instant::now();

            for i in 0..dur_batches {
                let mut batch = Vec::with_capacity(dur_batch_size);
                for j in 0..dur_batch_size {
                    let k = Some(Bytes::from(format!("k-{}", (i * dur_batch_size + j) % 500)));
                    batch.push((k, payload.clone()));
                }

                let batch_start = Instant::now();
                b.publish_batch_with_ack(topic, 0, batch, ack).await?;
                latencies.push(batch_start.elapsed().as_micros() as u64);
            }

            let elapsed = start.elapsed();
            latencies.sort_unstable();
            let p50 = latencies[latencies.len() * 50 / 100];
            let p95 = latencies[latencies.len() * 95 / 100];
            let p99 = latencies[latencies.len() * 99 / 100];
            let throughput = dur_total_records as f64 / elapsed.as_secs_f64();
            let mb_sec =
                (dur_total_records * (128 + 29)) as f64 / (1024.0 * 1024.0) / elapsed.as_secs_f64();

            Ok::<(f64, f64, u64, u64, u64), Box<dyn std::error::Error>>((
                throughput, mb_sec, p50, p95, p99,
            ))
        }
    };

    let (none_tps, none_mb, none_p50, none_p95, none_p99) =
        run_durability_bench("durability-none", AckLevel::None).await?;
    let (app_tps, app_mb, app_p50, app_p95, app_p99) =
        run_durability_bench("durability-appended", AckLevel::Appended).await?;
    let (flush_tps, flush_mb, flush_p50, flush_p95, flush_p99) =
        run_durability_bench("durability-flushed", AckLevel::Flushed).await?;

    println!(
        "   Mode A (AckLevel::None - Mem only):    {:.1} msgs/s ({:.2} MB/s) | p50: {} µs, p95: {} µs, p99: {} µs",
        none_tps, none_mb, none_p50, none_p95, none_p99
    );
    println!(
        "   Mode B (AckLevel::Appended - PageCache): {:.1} msgs/s ({:.2} MB/s) | p50: {} µs, p95: {} µs, p99: {} µs",
        app_tps, app_mb, app_p50, app_p95, app_p99
    );
    println!(
        "   Mode C (AckLevel::Flushed - Sync Disk):  {:.1} msgs/s ({:.2} MB/s) | p50: {} µs, p95: {} µs, p99: {} µs\n",
        flush_tps, flush_mb, flush_p50, flush_p95, flush_p99
    );

    // =========================================================================
    // Component Benchmark: In-Process High-Throughput Batched Writes
    // =========================================================================
    println!(">> In-Process Batched Ingestion (Batch Size: 500 across 4 partitions)...");
    broker.create_topic("bench-batch-topic", Some(4))?;

    let batch_size = 500;
    let total_batches = count / batch_size;
    let mut batch_latencies_micros = Vec::with_capacity(total_batches);

    let start_batch = Instant::now();
    for b in 0..total_batches {
        let mut batch = Vec::with_capacity(batch_size);
        for i in 0..batch_size {
            let k = Some(Bytes::from(format!("k-{}", (b * batch_size + i) % 1000)));
            batch.push((k, payload_bytes.clone()));
        }

        let batch_start = Instant::now();
        let target_partition = (b % 4) as u32;
        broker
            .publish_batch("bench-batch-topic", target_partition, batch)
            .await?;
        batch_latencies_micros.push(batch_start.elapsed().as_micros() as u64);
    }
    let batch_elapsed = start_batch.elapsed();
    let total_batch_msgs = total_batches * batch_size;
    let batch_throughput = total_batch_msgs as f64 / batch_elapsed.as_secs_f64();
    let batch_mb_sec =
        (total_batch_msgs * (128 + 29)) as f64 / (1024.0 * 1024.0) / batch_elapsed.as_secs_f64();

    batch_latencies_micros.sort_unstable();
    let bp50 = batch_latencies_micros[batch_latencies_micros.len() * 50 / 100];
    let bp95 = batch_latencies_micros[batch_latencies_micros.len() * 95 / 100];
    let bp99 = batch_latencies_micros[batch_latencies_micros.len() * 99 / 100];

    println!("   Messages:     {}", total_batch_msgs);
    println!(
        "   Throughput:   {:.1} msgs/sec ({:.2} MB/sec)",
        batch_throughput, batch_mb_sec
    );
    println!(
        "   Batch p50:    {} µs ({:.2} µs/msg)",
        bp50,
        bp50 as f64 / batch_size as f64
    );
    println!("   Batch p95:    {} µs", bp95);
    println!("   Batch p99:    {} µs\n", bp99);

    // =========================================================================
    // V7.6: Consumer Read Latency Percentile Tracking
    // =========================================================================
    println!(">> [V7.6] Consumer Read Latency Percentile Tracking (Fetch limit: 1,000)...");
    let mut total_read_records = 0;
    let mut current_offset = 0u64;
    let mut fetch_latencies_micros = Vec::new();

    let start_read = Instant::now();
    while total_read_records < (total_batch_msgs / 4) {
        let fetch_start = Instant::now();
        let records = broker
            .read("bench-batch-topic", 0, current_offset, 1000)
            .await?;
        fetch_latencies_micros.push(fetch_start.elapsed().as_micros() as u64);

        if records.is_empty() {
            break;
        }
        total_read_records += records.len();
        if let Some(last) = records.last() {
            current_offset = last.offset + 1;
        }
    }
    let read_elapsed = start_read.elapsed();
    let read_throughput = total_read_records as f64 / read_elapsed.as_secs_f64();
    let read_mb_sec =
        (total_read_records * (128 + 29)) as f64 / (1024.0 * 1024.0) / read_elapsed.as_secs_f64();

    fetch_latencies_micros.sort_unstable();
    let fp50 = fetch_latencies_micros[fetch_latencies_micros.len() * 50 / 100];
    let fp95 = fetch_latencies_micros[fetch_latencies_micros.len() * 95 / 100];
    let fp99 = fetch_latencies_micros[fetch_latencies_micros.len() * 99 / 100];
    let fmax = fetch_latencies_micros[fetch_latencies_micros.len() - 1];

    println!("   Messages read: {}", total_read_records);
    println!(
        "   Read Rate:     {:.1} msgs/sec ({:.2} MB/sec)",
        read_throughput, read_mb_sec
    );
    println!(
        "   Fetch p50:     {} µs ({:.3} µs/record)",
        fp50,
        fp50 as f64 / 1000.0
    );
    println!("   Fetch p95:     {} µs", fp95);
    println!("   Fetch p99:     {} µs", fp99);
    println!("   Fetch max:     {} µs\n", fmax);

    // =========================================================================
    // V7.4: End-to-End TCP Wire Benchmark Harness
    // =========================================================================
    println!(">> [V7.4] End-to-End TCP Wire Benchmark Harness (ForgeClient -> TcpDataServer)...");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let tcp_addr: SocketAddr = listener.local_addr()?;
    drop(listener);

    let tcp_server = TcpDataServer::new(Arc::clone(&broker), tcp_addr);
    tokio::spawn(async move {
        if let Err(e) = tcp_server.run().await {
            eprintln!("TCP Server error: {:?}", e);
        }
    });

    // Brief yield to guarantee accept loop is active
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let mut client = ForgeClient::connect(tcp_addr).await?;
    broker.create_topic("tcp-bench-topic", Some(2))?;

    // 1. TCP Single-Message Roundtrip Ingestion
    println!("   1. TCP Single-Message Ingestion (2,500 messages)...");
    let tcp_single_count = 2500usize;
    let mut tcp_single_latencies = Vec::with_capacity(tcp_single_count);

    let start_tcp_single = Instant::now();
    for i in 0..tcp_single_count {
        let req = ProduceRequest {
            topic: "tcp-bench-topic".to_string(),
            partition: 0,
            ack_level: AckLevel::Appended,
            producer_id: 8888,
            producer_epoch: 1,
            sequence_number: i as u64,
            key: Some(Bytes::from(format!("tcp-k-{}", i % 200))),
            payload: payload_bytes.clone(),
        };

        let req_start = Instant::now();
        let resp = client.produce(req).await?;
        if resp.error_code != forgequeue_core::ProtocolErrorCode::Ok {
            return Err(format!("TCP produce error: {:?}", resp.error_code).into());
        }
        tcp_single_latencies.push(req_start.elapsed().as_micros() as u64);
    }
    let tcp_single_elapsed = start_tcp_single.elapsed();
    let tcp_single_tps = tcp_single_count as f64 / tcp_single_elapsed.as_secs_f64();
    let tcp_single_mb = (tcp_single_count * (128 + 29)) as f64
        / (1024.0 * 1024.0)
        / tcp_single_elapsed.as_secs_f64();

    tcp_single_latencies.sort_unstable();
    let tcp_s_p50 = tcp_single_latencies[tcp_single_latencies.len() * 50 / 100];
    let tcp_s_p95 = tcp_single_latencies[tcp_single_latencies.len() * 95 / 100];
    let tcp_s_p99 = tcp_single_latencies[tcp_single_latencies.len() * 99 / 100];

    println!(
        "      Rate:       {:.1} msgs/sec ({:.2} MB/sec)",
        tcp_single_tps, tcp_single_mb
    );
    println!("      RTT p50:    {} µs", tcp_s_p50);
    println!("      RTT p95:    {} µs", tcp_s_p95);
    println!("      RTT p99:    {} µs", tcp_s_p99);

    // 2. TCP Batched Roundtrip Ingestion (BatchProduce over socket)
    println!("   2. TCP Batched Ingestion (25,000 messages, 250 records/batch)...");
    let tcp_batch_size = 250usize;
    let tcp_total_records = 25_000usize;
    let tcp_batches = tcp_total_records / tcp_batch_size;
    let mut tcp_batch_latencies = Vec::with_capacity(tcp_batches);

    let start_tcp_batch = Instant::now();
    for b in 0..tcp_batches {
        let mut records = Vec::with_capacity(tcp_batch_size);
        for j in 0..tcp_batch_size {
            records.push(BatchRecord {
                key: Some(Bytes::from(format!(
                    "bk-{}",
                    (b * tcp_batch_size + j) % 500
                ))),
                payload: payload_bytes.clone(),
                timestamp_delta_ms: 0,
            });
        }

        let req = BatchProduceRequest {
            topic: "tcp-bench-topic".to_string(),
            partition: 0,
            ack_level: AckLevel::Appended,
            producer_id: 9999,
            producer_epoch: 1,
            base_sequence: (b * tcp_batch_size) as u64,
            base_timestamp_ms: 1000,
            records,
        };

        let b_start = Instant::now();
        let resp = client.produce_batch(req).await?;
        if resp.error_code != forgequeue_core::ProtocolErrorCode::Ok {
            return Err(format!("TCP batch produce error: {:?}", resp.error_code).into());
        }
        tcp_batch_latencies.push(b_start.elapsed().as_micros() as u64);
    }
    let tcp_batch_elapsed = start_tcp_batch.elapsed();
    let tcp_batch_tps = tcp_total_records as f64 / tcp_batch_elapsed.as_secs_f64();
    let tcp_batch_mb = (tcp_total_records * (128 + 29)) as f64
        / (1024.0 * 1024.0)
        / tcp_batch_elapsed.as_secs_f64();

    tcp_batch_latencies.sort_unstable();
    let tcp_b_p50 = tcp_batch_latencies[tcp_batch_latencies.len() * 50 / 100];
    let tcp_b_p95 = tcp_batch_latencies[tcp_batch_latencies.len() * 95 / 100];
    let tcp_b_p99 = tcp_batch_latencies[tcp_batch_latencies.len() * 99 / 100];

    println!(
        "      Rate:       {:.1} msgs/sec ({:.2} MB/sec)",
        tcp_batch_tps, tcp_batch_mb
    );
    println!(
        "      Batch p50:  {} µs ({:.2} µs/record)",
        tcp_b_p50,
        tcp_b_p50 as f64 / tcp_batch_size as f64
    );
    println!("      Batch p95:  {} µs", tcp_b_p95);
    println!("      Batch p99:  {} µs", tcp_b_p99);

    // 3. TCP Zero-Copy Batched Fetch over socket (BatchFetch)
    println!("   3. TCP Zero-Copy BatchFetch over socket (64KB chunks)...");
    let mut tcp_fetch_bytes = 0usize;
    let mut tcp_fetch_latencies = Vec::new();
    let mut current_fetch_offset = 0u64;

    let start_tcp_fetch = Instant::now();
    for _ in 0..100 {
        let f_start = Instant::now();
        let req = BatchFetchRequest {
            topic: "tcp-bench-topic".to_string(),
            partition: 0,
            offset: current_fetch_offset,
            max_bytes: 65536,
        };
        let resp = client.fetch_batch(req).await?;
        tcp_fetch_latencies.push(f_start.elapsed().as_micros() as u64);

        if resp.raw_records.is_empty() {
            break;
        }
        tcp_fetch_bytes += resp.raw_records.len();
        current_fetch_offset += 250;
    }
    let tcp_fetch_elapsed = start_tcp_fetch.elapsed();
    let tcp_fetch_mb_sec =
        (tcp_fetch_bytes as f64) / (1024.0 * 1024.0) / tcp_fetch_elapsed.as_secs_f64();

    tcp_fetch_latencies.sort_unstable();
    let tcp_f_p50 = tcp_fetch_latencies[tcp_fetch_latencies.len() * 50 / 100];
    let tcp_f_p95 = tcp_fetch_latencies[tcp_fetch_latencies.len() * 95 / 100];
    let tcp_f_p99 = tcp_fetch_latencies[tcp_fetch_latencies.len() * 99 / 100];

    println!(
        "      Fetched:    {} bytes in {:.3}s",
        tcp_fetch_bytes,
        tcp_fetch_elapsed.as_secs_f64()
    );
    println!(
        "      Rate:       {:.2} MB/sec ({:.2} GB/sec)",
        tcp_fetch_mb_sec,
        tcp_fetch_mb_sec / 1024.0
    );
    println!("      Fetch p50:  {} µs", tcp_f_p50);
    println!("      Fetch p95:  {} µs", tcp_f_p95);
    println!("      Fetch p99:  {} µs\n", tcp_f_p99);

    // =========================================================================
    // Master Summary Matrix
    // =========================================================================
    println!(
        r#"
+=======================================================================================+
|                   FORGEQUEUE EMPIRICAL BENCHMARK MATRIX (PHASE V7)                    |
+--------------------------+-----------------------+------------+-----------+-----------+
| Benchmark Stage          | Throughput            | p50 (µs)   | p95 (µs)  | p99 (µs)  |
+--------------------------+-----------------------+------------+-----------+-----------+
| V7.5 Durability: None    | {:>10.1} msgs/sec | {:>10} | {:>9} | {:>9} |
| V7.5 Durability: Appended| {:>10.1} msgs/sec | {:>10} | {:>9} | {:>9} |
| V7.5 Durability: Flushed | {:>10.1} msgs/sec | {:>10} | {:>9} | {:>9} |
+--------------------------+-----------------------+------------+-----------+-----------+
| In-Process Batch Write   | {:>10.1} msgs/sec | {:>10} | {:>9} | {:>9} |
| V7.6 Consumer Batch Read | {:>10.1} msgs/sec | {:>10} | {:>9} | {:>9} |
+--------------------------+-----------------------+------------+-----------+-----------+
| V7.4 TCP Single Ingest   | {:>10.1} msgs/sec | {:>10} | {:>9} | {:>9} |
| V7.4 TCP Batched Ingest  | {:>10.1} msgs/sec | {:>10} | {:>9} | {:>9} |
| V7.4 TCP Raw Fetch Stream| {:>10.2} MB/sec   | {:>10} | {:>9} | {:>9} |
+=======================================================================================+
"#,
        none_tps,
        none_p50,
        none_p95,
        none_p99,
        app_tps,
        app_p50,
        app_p95,
        app_p99,
        flush_tps,
        flush_p50,
        flush_p95,
        flush_p99,
        batch_throughput,
        bp50,
        bp95,
        bp99,
        read_throughput,
        fp50,
        fp95,
        fp99,
        tcp_single_tps,
        tcp_s_p50,
        tcp_s_p95,
        tcp_s_p99,
        tcp_batch_tps,
        tcp_b_p50,
        tcp_b_p95,
        tcp_b_p99,
        tcp_fetch_mb_sec,
        tcp_f_p50,
        tcp_f_p95,
        tcp_f_p99,
    );

    Ok(())
}
