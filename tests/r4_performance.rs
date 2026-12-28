use bytes::Bytes;
use rudis::{
    cmd::Dispatcher,
    persistence::{replay_with_diagnostics, AofWriter, AppendFsync},
    protocol::Frame,
    storage::ShardedDb,
    CommandExecutor,
};
use std::{
    sync::atomic::{AtomicU64, Ordering},
    sync::Arc,
    time::Instant,
};
use tokio::fs;

const LATENCY_SAMPLES: usize = 2_000;
const BIG_KEY_BYTES: usize = 1024 * 1024;
const RECOVERY_WRITE_COUNT: usize = 20_000;
const AOF_QUEUE_CAPACITY: usize = 65_536;

static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

fn temporary_path(label: &str) -> std::path::PathBuf {
    let sequence = TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "rudis-r4-{label}-{}-{sequence}.resp",
        std::process::id(),
    ))
}

fn command(args: &[&[u8]]) -> Frame {
    Frame::Array(Some(
        args.iter()
            .map(|arg| Frame::BulkString(Some(Bytes::copy_from_slice(arg))))
            .collect(),
    ))
}

fn owned_command(args: impl IntoIterator<Item = Bytes>) -> Frame {
    Frame::Array(Some(
        args.into_iter()
            .map(|arg| Frame::BulkString(Some(arg)))
            .collect(),
    ))
}

fn assert_success(response: Frame) {
    assert!(
        !matches!(response, Frame::Error(_)),
        "command failed: {response:?}"
    );
}

fn elapsed_nanos(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

fn percentile(samples: &mut [u64], ratio: f64) -> u64 {
    samples.sort_unstable();
    let index = (((samples.len() - 1) as f64) * ratio).round() as usize;
    samples[index]
}

fn summarize(samples: &[u64]) -> (u64, u64, u64, u64) {
    let mut sorted = samples.to_vec();
    (
        percentile(&mut sorted, 0.50),
        percentile(&mut sorted, 0.95),
        percentile(&mut sorted, 0.99),
        percentile(&mut sorted, 0.999),
    )
}

fn measure_sync(
    dispatcher: &Dispatcher,
    sample_count: usize,
    mut request: impl FnMut(usize) -> Frame,
) -> Vec<u64> {
    (0..sample_count)
        .map(|index| {
            let started = Instant::now();
            let response = dispatcher.execute_sync(request(index));
            assert_success(response);
            elapsed_nanos(started)
        })
        .collect()
}

#[test]
fn r4_latency_baseline_reports_core_command_percentiles() {
    let dispatcher = Dispatcher::new(Arc::new(ShardedDb::new(64).expect("create database")));
    let big_value = Bytes::from(vec![b'x'; BIG_KEY_BYTES]);

    for index in 0..100 {
        assert_success(dispatcher.execute_sync(owned_command([
            Bytes::from_static(b"SET"),
            Bytes::from(format!("r4:set:{index}")),
            Bytes::from_static(b"warmup"),
        ])));
    }
    assert_success(dispatcher.execute_sync(command(&[b"SET", b"r4:get", b"value"])));
    assert_success(dispatcher.execute_sync(owned_command([
        Bytes::from_static(b"SET"),
        Bytes::from_static(b"r4:big"),
        big_value.clone(),
    ])));
    for index in 0..256 {
        assert_success(dispatcher.execute_sync(owned_command([
            Bytes::from_static(b"ZADD"),
            Bytes::from_static(b"r4:zset"),
            Bytes::from(index.to_string()),
            Bytes::from(format!("member-{index}")),
        ])));
        assert_success(dispatcher.execute_sync(owned_command([
            Bytes::from_static(b"XADD"),
            Bytes::from_static(b"r4:stream"),
            Bytes::from_static(b"*"),
            Bytes::from_static(b"field"),
            Bytes::from(format!("warmup-{index}")),
        ])));
    }

    let set = measure_sync(&dispatcher, LATENCY_SAMPLES, |index| {
        owned_command([
            Bytes::from_static(b"SET"),
            Bytes::from_static(b"r4:set"),
            Bytes::from(format!("value-{index}")),
        ])
    });
    let get = measure_sync(&dispatcher, LATENCY_SAMPLES, |_| {
        command(&[b"GET", b"r4:get"])
    });
    let zadd = measure_sync(&dispatcher, LATENCY_SAMPLES, |index| {
        owned_command([
            Bytes::from_static(b"ZADD"),
            Bytes::from_static(b"r4:zset"),
            Bytes::from(index.to_string()),
            Bytes::from(format!("sample-{index}")),
        ])
    });
    let zrange = measure_sync(&dispatcher, LATENCY_SAMPLES, |_| {
        command(&[b"ZRANGE", b"r4:zset", b"0", b"127"])
    });
    let xadd = measure_sync(&dispatcher, LATENCY_SAMPLES, |index| {
        owned_command([
            Bytes::from_static(b"XADD"),
            Bytes::from_static(b"r4:stream"),
            Bytes::from_static(b"*"),
            Bytes::from_static(b"field"),
            Bytes::from(format!("sample-{index}")),
        ])
    });
    let xread = measure_sync(&dispatcher, LATENCY_SAMPLES, |_| {
        command(&[b"XREAD", b"COUNT", b"1", b"STREAMS", b"r4:stream", b"0"])
    });
    let big_get = measure_sync(&dispatcher, 64, |_| command(&[b"GET", b"r4:big"]));

    let (set_p50, set_p95, set_p99, set_p999) = summarize(&set);
    let (get_p50, get_p95, get_p99, get_p999) = summarize(&get);
    let (zadd_p50, zadd_p95, zadd_p99, zadd_p999) = summarize(&zadd);
    let (zrange_p50, zrange_p95, zrange_p99, zrange_p999) = summarize(&zrange);
    let (xadd_p50, xadd_p95, xadd_p99, xadd_p999) = summarize(&xadd);
    let (xread_p50, xread_p95, xread_p99, xread_p999) = summarize(&xread);
    let (big_get_p50, big_get_p95, big_get_p99, big_get_p999) = summarize(&big_get);
    println!(
        "R4_PERFORMANCE_BASELINE samples={} set_ns={set_p50}/{set_p95}/{set_p99}/{set_p999} get_ns={get_p50}/{get_p95}/{get_p99}/{get_p999} zadd_ns={zadd_p50}/{zadd_p95}/{zadd_p99}/{zadd_p999} zrange_ns={zrange_p50}/{zrange_p95}/{zrange_p99}/{zrange_p999} xadd_ns={xadd_p50}/{xadd_p95}/{xadd_p99}/{xadd_p999} xread_ns={xread_p50}/{xread_p95}/{xread_p99}/{xread_p999} big_get_1mib_ns={big_get_p50}/{big_get_p95}/{big_get_p99}/{big_get_p999}",
        LATENCY_SAMPLES
    );
}

#[tokio::test]
async fn r4_long_recovery_preserves_state_after_sustained_writes() {
    let path = temporary_path("recovery");
    let database = Arc::new(ShardedDb::new(64).expect("create source database"));
    let (writer, writer_task) = AofWriter::start(&path, AppendFsync::No, AOF_QUEUE_CAPACITY)
        .await
        .expect("start AOF writer");
    let dispatcher = Dispatcher::with_aof(Arc::clone(&database), writer.clone());
    let large_value = Bytes::from(vec![b'y'; BIG_KEY_BYTES]);

    assert_success(
        dispatcher
            .execute(owned_command([
                Bytes::from_static(b"SET"),
                Bytes::from_static(b"r4:recovery:big"),
                large_value.clone(),
            ]))
            .await,
    );
    for index in 0..RECOVERY_WRITE_COUNT {
        assert_success(
            dispatcher
                .execute(owned_command([
                    Bytes::from_static(b"SET"),
                    Bytes::from(format!("r4:recovery:string:{:03}", index % 64)),
                    Bytes::from(format!("value-{index}")),
                ]))
                .await,
        );
        if index % 4 == 0 {
            assert_success(
                dispatcher
                    .execute(owned_command([
                        Bytes::from_static(b"ZADD"),
                        Bytes::from_static(b"r4:recovery:zset"),
                        Bytes::from(index.to_string()),
                        Bytes::from(format!("member-{index}")),
                    ]))
                    .await,
            );
        }
        if index % 8 == 0 {
            assert_success(
                dispatcher
                    .execute(owned_command([
                        Bytes::from_static(b"XADD"),
                        Bytes::from_static(b"r4:recovery:stream"),
                        Bytes::from_static(b"*"),
                        Bytes::from_static(b"sequence"),
                        Bytes::from(index.to_string()),
                    ]))
                    .await,
            );
        }
    }

    let mut expected_strings = Vec::with_capacity(64);
    for index in 0..64 {
        expected_strings.push(dispatcher.execute_sync(owned_command([
            Bytes::from_static(b"GET"),
            Bytes::from(format!("r4:recovery:string:{index:03}")),
        ])));
    }
    let expected_zset =
        dispatcher.execute_sync(command(&[b"ZRANGE", b"r4:recovery:zset", b"0", b"-1"]));
    let expected_stream_length =
        dispatcher.execute_sync(command(&[b"XLEN", b"r4:recovery:stream"]));

    drop(dispatcher);
    drop(writer);
    writer_task
        .await
        .expect("join AOF writer")
        .expect("flush AOF writer");

    let restored_database = Arc::new(ShardedDb::new(64).expect("create restored database"));
    let restored_dispatcher = Dispatcher::new(Arc::clone(&restored_database));
    let recovery_started = Instant::now();
    let diagnostics =
        replay_with_diagnostics(&path, |frame| restored_dispatcher.execute_sync(frame))
            .await
            .expect("replay sustained-write AOF");
    let wall_elapsed_ms = u64::try_from(recovery_started.elapsed().as_millis()).unwrap_or(u64::MAX);

    let mut checks = 0_usize;
    let mut mismatches = 0_usize;
    for (index, expected) in expected_strings.into_iter().enumerate() {
        let actual = restored_dispatcher.execute_sync(owned_command([
            Bytes::from_static(b"GET"),
            Bytes::from(format!("r4:recovery:string:{index:03}")),
        ]));
        checks += 1;
        mismatches += usize::from(actual != expected);
    }
    let actual_zset =
        restored_dispatcher.execute_sync(command(&[b"ZRANGE", b"r4:recovery:zset", b"0", b"-1"]));
    checks += 1;
    mismatches += usize::from(actual_zset != expected_zset);
    let actual_stream_length =
        restored_dispatcher.execute_sync(command(&[b"XLEN", b"r4:recovery:stream"]));
    checks += 1;
    mismatches += usize::from(actual_stream_length != expected_stream_length);
    let actual_large_value =
        restored_dispatcher.execute_sync(command(&[b"GET", b"r4:recovery:big"]));
    checks += 1;
    mismatches += usize::from(actual_large_value != Frame::BulkString(Some(large_value)));

    println!(
        "R4_RECOVERY_CONSISTENCY writes={} replay_frames={} checks={} mismatches={} file_size_bytes={} replay_elapsed_ms={} wall_elapsed_ms={}",
        RECOVERY_WRITE_COUNT,
        diagnostics.frame_count,
        checks,
        mismatches,
        diagnostics.file_size_bytes,
        diagnostics.elapsed_ms,
        wall_elapsed_ms,
    );
    assert_eq!(mismatches, 0, "recovered state must match the source state");
    assert_eq!(diagnostics.repaired_tail_bytes, 0);
    assert_eq!(diagnostics.file_size_bytes, diagnostics.valid_bytes);

    fs::remove_file(path).await.expect("remove recovery AOF");
}
