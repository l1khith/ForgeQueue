use std::path::PathBuf;
use std::time::Instant;
use bytes::Bytes;
use tempfile::tempdir;

use forgequeue::broker::engine::BrokerEngine;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!(
        r#"
========================================================================
                 ForgeQueue Performance Benchmark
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

    println!("Initializing BrokerEngine at temporary path: {:?}", bench_dir);
    println!("Target message count: {}", count);
    println!("Payload size: 128 bytes per message");
    println!("------------------------------------------------------------------------\n");

    let broker = BrokerEngine::start(&bench_dir, 4, Some(50 * 1024 * 1024), Some(50_000))?;
    broker.create_topic("bench-topic", Some(4))?;

    let payload_bytes = Bytes::from(vec![0xAA; 128]);

    // -------------------------------------------------------------------------
    // Benchmark 1: Sequential Appends (Single Record Publish)
    // -------------------------------------------------------------------------
    println!(">> Benchmark 1: Sequential Ingestion (Single Record)...");
    let single_count = count.min(25_000);
    let mut latencies_micros = Vec::with_capacity(single_count);

    let start_single = Instant::now();
    for i in 0..single_count {
        let msg_start = Instant::now();
        let key = Some(Bytes::from(format!("key-{}", i % 1000)));
        broker
            .publish("bench-topic", key, payload_bytes.clone(), None)
            .await?;
        latencies_micros.push(msg_start.elapsed().as_micros() as u64);
    }
    let single_elapsed = start_single.elapsed();
    let single_throughput = single_count as f64 / single_elapsed.as_secs_f64();
    let single_mb_sec =
        (single_count * (128 + 29)) as f64 / (1024.0 * 1024.0) / single_elapsed.as_secs_f64();

    latencies_micros.sort_unstable();
    let p50 = latencies_micros[latencies_micros.len() * 50 / 100];
    let p95 = latencies_micros[latencies_micros.len() * 95 / 100];
    let p99 = latencies_micros[latencies_micros.len() * 99 / 100];
    let max = latencies_micros[latencies_micros.len() - 1];

    println!("   Messages:     {}", single_count);
    println!("   Total time:   {:.3}s", single_elapsed.as_secs_f64());
    println!("   Throughput:   {:.1} msgs/sec ({:.2} MB/sec)", single_throughput, single_mb_sec);
    println!("   Latency p50:  {} µs", p50);
    println!("   Latency p95:  {} µs", p95);
    println!("   Latency p99:  {} µs", p99);
    println!("   Latency max:  {} µs\n", max);

    // -------------------------------------------------------------------------
    // Benchmark 2: High-Throughput Batched Writes
    // -------------------------------------------------------------------------
    println!(">> Benchmark 2: Batched Ingestion (Batch Size: 500)...");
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
    println!("   Total time:   {:.3}s", batch_elapsed.as_secs_f64());
    println!("   Throughput:   {:.1} msgs/sec ({:.2} MB/sec)", batch_throughput, batch_mb_sec);
    println!("   Batch p50:    {} µs ({:.2} µs/msg)", bp50, bp50 as f64 / batch_size as f64);
    println!("   Batch p95:    {} µs", bp95);
    println!("   Batch p99:    {} µs\n", bp99);

    // -------------------------------------------------------------------------
    // Benchmark 3: Sequential Consumer Read Throughput
    // -------------------------------------------------------------------------
    println!(">> Benchmark 3: Sequential Consumer Reads (Limit: 1,000)...");
    let start_read = Instant::now();
    let mut total_read_records = 0;
    let mut current_offset = 0u64;

    while total_read_records < (total_batch_msgs / 4) {
        let records = broker.read("bench-batch-topic", 0, current_offset, 1000).await?;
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

    println!("   Messages:     {}", total_read_records);
    println!("   Total time:   {:.3}s", read_elapsed.as_secs_f64());
    println!("   Read Rate:    {:.1} msgs/sec ({:.2} MB/sec)\n", read_throughput, read_mb_sec);

    // -------------------------------------------------------------------------
    // Benchmark 4: Zero-Copy Raw Batch Fetching
    // -------------------------------------------------------------------------
    println!(">> Benchmark 4: Zero-Copy Raw Batch Fetching (64KB chunks)...");
    let start_raw = Instant::now();
    let mut total_raw_bytes = 0usize;
    let mut current_raw_offset = 0u64;

    while total_raw_bytes < 50 * 1024 * 1024 {
        let raw_chunk = broker
            .read_raw_slice("bench-batch-topic", 0, current_raw_offset, 65536)
            .await?;
        if raw_chunk.is_empty() {
            break;
        }
        total_raw_bytes += raw_chunk.len();
        current_raw_offset += 100;
    }
    let raw_elapsed = start_raw.elapsed();
    let raw_mb_sec = (total_raw_bytes as f64) / (1024.0 * 1024.0) / raw_elapsed.as_secs_f64();

    println!("   Bytes fetched: {} bytes ({:.2} MB)", total_raw_bytes, total_raw_bytes as f64 / (1024.0 * 1024.0));
    println!("   Total time:    {:.3}s", raw_elapsed.as_secs_f64());
    println!("   Zero-Copy Rate:{:.2} MB/sec ({:.2} GB/sec)\n", raw_mb_sec, raw_mb_sec / 1024.0);

    // -------------------------------------------------------------------------
    // Summary Table
    // -------------------------------------------------------------------------
    println!(
        r#"
+----------------------------------------------------------------------+
|                         BENCHMARK RESULTS                            |
+--------------------------+--------------------+----------------------+
| Metric                   | Ingestion (Single) | Ingestion (Batched)  |
+--------------------------+--------------------+----------------------+
| Messages Processed       | {:<18} | {:<20} |
| Total Elapsed Time       | {:<17.3}s | {:<19.3}s |
| Throughput (msgs/sec)    | {:<18.1} | {:<20.1} |
| Throughput (MB/sec)      | {:<18.2} | {:<20.2} |
| p50 Latency              | {:<15} µs | {:<17} µs |
| p95 Latency              | {:<15} µs | {:<17} µs |
| p99 Latency              | {:<15} µs | {:<17} µs |
+--------------------------+--------------------+----------------------+
"#,
        single_count,
        total_batch_msgs,
        single_elapsed.as_secs_f64(),
        batch_elapsed.as_secs_f64(),
        single_throughput,
        batch_throughput,
        single_mb_sec,
        batch_mb_sec,
        p50,
        bp50,
        p95,
        bp95,
        p99,
        bp99
    );

    Ok(())
}
