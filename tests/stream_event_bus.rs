use bytes::Bytes;
use rudis::{
    cmd::Dispatcher,
    metrics::MetricsRegistry,
    protocol::Frame,
    storage::{ShardedDb, StreamId},
    CommandExecutor,
};
use std::{
    collections::HashSet,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Barrier;

const CONCURRENT_WRITERS: usize = 128;

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_xadd_generates_unique_strictly_increasing_ids() {
    let dispatcher = Arc::new(dispatcher());
    let barrier = Arc::new(Barrier::new(CONCURRENT_WRITERS + 1));
    let mut writers = Vec::with_capacity(CONCURRENT_WRITERS);

    for _ in 0..CONCURRENT_WRITERS {
        let dispatcher = Arc::clone(&dispatcher);
        let barrier = Arc::clone(&barrier);
        writers.push(tokio::spawn(async move {
            barrier.wait().await;
            let response = dispatcher
                .execute(command(&[
                    b"XADD",
                    b"events:concurrent",
                    b"*",
                    b"writer",
                    b"value",
                ]))
                .await;
            let Frame::BulkString(Some(id)) = response else {
                panic!("XADD should return a generated ID, got {response:?}");
            };
            StreamId::parse(&id).expect("XADD should return a valid stream ID")
        }));
    }

    barrier.wait().await;
    let mut ids = Vec::with_capacity(CONCURRENT_WRITERS);
    for writer in writers {
        ids.push(writer.await.expect("XADD task should complete"));
    }

    let unique_ids = ids.iter().copied().collect::<HashSet<_>>();
    assert_eq!(unique_ids.len(), CONCURRENT_WRITERS);
    ids.sort_unstable();
    assert!(
        ids.windows(2).all(|pair| pair[0] < pair[1]),
        "auto-generated stream IDs must be strictly increasing and unique"
    );
    assert_eq!(
        dispatcher.execute_sync(command(&[b"XLEN", b"events:concurrent"])),
        Frame::Integer(CONCURRENT_WRITERS as i64),
    );
}

#[tokio::test]
async fn xread_block_wait_time_is_excluded_from_slowlog_duration() {
    let database = Arc::new(ShardedDb::new(64).expect("valid shard count"));
    let metrics = Arc::new(MetricsRegistry::new(database.shard_count()));
    metrics.set_slowlog_threshold(Duration::ZERO);
    let dispatcher = Dispatcher::with_metrics(database, Arc::clone(&metrics));

    let started = Instant::now();
    let response = dispatcher
        .execute(command(&[
            b"XREAD",
            b"BLOCK",
            b"400",
            b"STREAMS",
            b"events:slowlog",
            b"$",
        ]))
        .await;
    let elapsed = started.elapsed();

    assert_eq!(response, Frame::Array(None));
    assert!(
        elapsed >= Duration::from_millis(350),
        "XREAD should spend most of the time blocked, elapsed {elapsed:?}"
    );

    let xread = metrics
        .recent_slowlog(10)
        .into_iter()
        .find(|entry| entry.command == "XREAD")
        .expect("threshold zero should retain the XREAD slowlog entry");
    let recorded = Duration::from_micros(xread.duration_micros);
    assert!(
        recorded < Duration::from_millis(100) && recorded < elapsed / 2,
        "slowlog recorded {recorded:?} for a command that took {elapsed:?} including its block"
    );
}

fn dispatcher() -> Dispatcher {
    Dispatcher::new(Arc::new(ShardedDb::new(64).expect("valid shard count")))
}

fn command(arguments: &[&[u8]]) -> Frame {
    Frame::Array(Some(
        arguments
            .iter()
            .map(|argument| Frame::BulkString(Some(Bytes::copy_from_slice(argument))))
            .collect(),
    ))
}
