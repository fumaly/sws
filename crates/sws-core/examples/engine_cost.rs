//! Measures the CPU cost of the engine alone (no Node.js, no sockets):
//! a writer task feeds `count` unmasked frames of `size` bytes through an
//! in-memory pipe to a `Connection`, whose events a consumer task counts and
//! releases right away.
//!
//! Run with `cargo run --release --example engine_cost -- [size] [count]`.
use std::time::{Duration, Instant};

use sws_core::{connect, ConnectionConfig, Role};
use tokio::io::AsyncWriteExt;

/// CPU time of this process (user + system) from `/proc/self/stat`.
fn cpu_time() -> Duration {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap();
    let fields: Vec<&str> = stat.split(' ').collect();
    let utime: u64 = fields[13].parse().unwrap();
    let stime: u64 = fields[14].parse().unwrap();
    let ticks = utime + stime;
    Duration::from_millis(ticks * 10)
}

/// A masked binary frame, as a client would send it.
fn frame(size: usize) -> Vec<u8> {
    let key = [0x01u8, 0x02, 0x03, 0x05];
    let mut buf = Vec::with_capacity(size + 14);
    buf.push(0x82);
    let mask_bit = 0x80;
    if size < 126 {
        buf.push(mask_bit | size as u8);
    } else {
        buf.push(mask_bit | 126);
        buf.extend_from_slice(&(size as u16).to_be_bytes());
    }
    buf.extend_from_slice(&key);
    for index in 0..size {
        buf.push(65u8 ^ key[index % 4]);
    }
    buf
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() {
    let size: usize = std::env::args()
        .nth(1)
        .map(|s| s.parse().unwrap())
        .unwrap_or(16);
    let count: usize = std::env::args()
        .nth(2)
        .map(|s| s.parse().unwrap())
        .unwrap_or(200_000);

    let (mut client, server) = tokio::io::duplex(256 * 1024);
    // The engine's writes go nowhere: a pipe drained by a helper task.
    let (write_client, write_server) = tokio::io::duplex(64 * 1024);
    // The handle must outlive the run: dropping it closes the engine's write queue.
    let (connection, _handle) = connect(
        server,
        write_server,
        Role::Server,
        ConnectionConfig::default(),
    );
    std::mem::forget(_handle.clone());
    let budget = connection.inbound_budget();
    let (tx, mut rx) = tokio::sync::mpsc::channel(connection.event_queue_capacity());
    let engine = tokio::spawn(connection.run(tx));
    let drain = tokio::spawn(async move {
        let mut sink = write_client;
        let mut buf = [0u8; 4096];
        loop {
            use tokio::io::AsyncReadExt;
            match sink.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
        }
    });
    let consumer = tokio::spawn(async move {
        let mut received = 0usize;
        while let Some(event) = rx.recv().await {
            received += 1;
            budget.release(event.payload_len());
        }
        received
    });

    let one = frame(size);
    let warmup = 20_000;
    for _ in 0..warmup {
        client.write_all(&one).await.unwrap();
    }
    let cpu_before = cpu_time();
    let started = Instant::now();
    for _ in 0..count {
        client.write_all(&one).await.unwrap();
    }
    // Closing the pipe ends the engine, which in turn ends the consumer.
    drop(client);
    let received = consumer.await.unwrap();
    let elapsed = started.elapsed();
    let cpu = cpu_time() - cpu_before;
    let received = received.saturating_sub(warmup);
    engine.abort();
    drain.abort();
    println!(
        "{} messages of {} bytes: {:?} wall, {:?} CPU, {:.3} us CPU per message (received {})",
        count,
        size,
        elapsed,
        cpu,
        cpu.as_secs_f64() * 1e6 / received.max(1) as f64,
        received
    );
}
