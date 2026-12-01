use bytes::Bytes;
use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion};
use rudis::{cmd::Dispatcher, protocol::Frame, storage::ShardedDb};
use std::sync::Arc;

fn request(args: &[&[u8]]) -> Frame {
    Frame::Array(Some(
        args.iter()
            .map(|arg| Frame::BulkString(Some(Bytes::copy_from_slice(arg))))
            .collect(),
    ))
}

fn command_dispatch(c: &mut Criterion) {
    let dispatcher = Dispatcher::new(Arc::new(ShardedDb::new(64).expect("valid shard count")));
    dispatcher.execute_sync(request(&[b"SET", b"bench-key", b"bench-value"]));
    dispatcher.execute_sync(request(&[b"HSET", b"bench-hash", b"field", b"value"]));
    dispatcher.execute_sync(request(&[
        b"RPUSH",
        b"bench-list",
        b"one",
        b"two",
        b"three",
    ]));
    dispatcher.execute_sync(request(&[b"SADD", b"bench-set", b"member"]));

    let mut group = c.benchmark_group("command_dispatch");
    for (name, frame) in [
        ("get", request(&[b"GET", b"bench-key"])),
        ("set", request(&[b"SET", b"bench-key", b"bench-value"])),
        ("incr", request(&[b"INCR", b"bench-counter"])),
        (
            "hset",
            request(&[b"HSET", b"bench-hash", b"field", b"value"]),
        ),
        ("lrange", request(&[b"LRANGE", b"bench-list", b"0", b"-1"])),
        (
            "sismember",
            request(&[b"SISMEMBER", b"bench-set", b"member"]),
        ),
    ] {
        group.bench_with_input(BenchmarkId::new(name, 64), &frame, |b, frame| {
            b.iter(|| black_box(dispatcher.execute_sync(black_box(frame.clone()))));
        });
    }
    group.finish();
}

criterion_group!(benches, command_dispatch);
criterion_main!(benches);
