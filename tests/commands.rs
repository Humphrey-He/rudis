use bytes::Bytes;
use rudis::{cmd::Dispatcher, protocol::Frame, storage::ShardedDb};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

fn dispatcher() -> Dispatcher {
    Dispatcher::new(Arc::new(ShardedDb::new(64).expect("valid shard count")))
}

fn request(args: &[&[u8]]) -> Frame {
    Frame::Array(Some(
        args.iter()
            .map(|arg| Frame::BulkString(Some(Bytes::copy_from_slice(arg))))
            .collect(),
    ))
}

fn run(dispatcher: &Dispatcher, args: &[&[u8]]) -> Frame {
    dispatcher.execute_sync(request(args))
}

#[test]
fn ping_echo_and_command_names_are_case_insensitive() {
    let dispatcher = dispatcher();
    assert_simple(run(&dispatcher, &[b"PING"]), b"PONG");
    assert_bulk(run(&dispatcher, &[b"eChO", b"hello"]), b"hello");
    assert_simple(run(&dispatcher, &[b"set", b"case", b"ok"]), b"OK");
    assert_bulk(run(&dispatcher, &[b"GET", b"case"]), b"ok");
}

#[test]
fn set_nx_xx_and_get_missing_follow_resp_semantics() {
    let dispatcher = dispatcher();
    assert_null_bulk(run(&dispatcher, &[b"GET", b"missing"]));

    assert_simple(run(&dispatcher, &[b"SET", b"key", b"first", b"NX"]), b"OK");
    assert_null_bulk(run(&dispatcher, &[b"SET", b"key", b"second", b"NX"]));
    assert_simple(run(&dispatcher, &[b"SET", b"key", b"third", b"XX"]), b"OK");
    assert_bulk(run(&dispatcher, &[b"GET", b"key"]), b"third");
    assert_null_bulk(run(&dispatcher, &[b"SET", b"absent", b"value", b"XX"]));
}

#[test]
fn set_expiration_options_and_ttl_codes_work() {
    let dispatcher = dispatcher();
    assert_integer(run(&dispatcher, &[b"TTL", b"missing"]), -2);
    assert_simple(run(&dispatcher, &[b"SET", b"persistent", b"value"]), b"OK");
    assert_integer(run(&dispatcher, &[b"TTL", b"persistent"]), -1);

    assert_simple(
        run(&dispatcher, &[b"SET", b"seconds", b"value", b"EX", b"2"]),
        b"OK",
    );
    let ttl = run(&dispatcher, &[b"TTL", b"seconds"]);
    assert!(
        matches!(ttl, Frame::Integer(1 | 2)),
        "unexpected TTL response: {ttl:?}"
    );

    assert_simple(
        run(
            &dispatcher,
            &[b"SET", b"milliseconds", b"value", b"PX", b"1"],
        ),
        b"OK",
    );
    thread::sleep(Duration::from_millis(10));
    assert_null_bulk(run(&dispatcher, &[b"GET", b"milliseconds"]));

    assert_integer(run(&dispatcher, &[b"EXPIRE", b"persistent", b"1"]), 1);
    thread::sleep(Duration::from_millis(1100));
    assert_null_bulk(run(&dispatcher, &[b"GET", b"persistent"]));
    assert_integer(run(&dispatcher, &[b"EXPIRE", b"missing", b"1"]), 0);
}

#[test]
fn multi_key_commands_and_integer_updates_work() {
    let dispatcher = dispatcher();
    assert_simple(run(&dispatcher, &[b"MSET", b"a", b"1", b"b", b"2"]), b"OK");
    let values = run(&dispatcher, &[b"MGET", b"a", b"absent", b"b"]);
    let Frame::Array(Some(values)) = values else {
        panic!("expected MGET array");
    };
    assert_eq!(values.len(), 3);
    assert_bulk(values[0].clone(), b"1");
    assert_null_bulk(values[1].clone());
    assert_bulk(values[2].clone(), b"2");
    assert_integer(run(&dispatcher, &[b"EXISTS", b"a", b"absent", b"b"]), 2);
    assert_integer(run(&dispatcher, &[b"DEL", b"a", b"b", b"absent"]), 2);

    assert_simple(run(&dispatcher, &[b"SET", b"counter", b"0"]), b"OK");
    assert_integer(run(&dispatcher, &[b"INCR", b"counter"]), 1);
    assert_integer(run(&dispatcher, &[b"DECR", b"counter"]), 0);
    assert_error(run(&dispatcher, &[b"INCR", b"counter", b"extra"]));
}

#[test]
fn concurrent_increments_are_atomic() {
    let dispatcher = Arc::new(dispatcher());
    run(&dispatcher, &[b"SET", b"counter", b"0"]);

    let workers: Vec<_> = (0..8)
        .map(|_| {
            let dispatcher = Arc::clone(&dispatcher);
            thread::spawn(move || {
                for _ in 0..100 {
                    dispatcher.execute_sync(request(&[b"INCR", b"counter"]));
                }
            })
        })
        .collect();
    for worker in workers {
        worker.join().expect("worker thread finished");
    }

    assert_bulk(run(&dispatcher, &[b"GET", b"counter"]), b"800");
}

#[test]
fn invalid_requests_return_resp_errors() {
    let dispatcher = dispatcher();
    assert_error(dispatcher.execute_sync(Frame::BulkString(Some(Bytes::from_static(b"PING")))));
    assert_error(run(&dispatcher, &[b"NO_SUCH_COMMAND"]));
    assert_error(run(&dispatcher, &[b"SET", b"only-key"]));
}

#[test]
fn hash_commands_support_updates_reads_deletes_and_unspecified_iteration_order() {
    let dispatcher = dispatcher();
    assert_integer(
        run(&dispatcher, &[b"HSET", b"hash", b"one", b"1", b"two", b"2"]),
        2,
    );
    assert_integer(run(&dispatcher, &[b"HSET", b"hash", b"one", b"updated"]), 0);
    assert_bulk(run(&dispatcher, &[b"HGET", b"hash", b"one"]), b"updated");

    let Frame::Array(Some(items)) = run(&dispatcher, &[b"HGETALL", b"hash"]) else {
        panic!("expected HGETALL array");
    };
    assert_eq!(
        items.len() % 2,
        0,
        "HGETALL should return field/value pairs"
    );
    let mut pairs = items
        .chunks_exact(2)
        .map(|pair| (bulk_bytes(&pair[0]), bulk_bytes(&pair[1])))
        .collect::<Vec<_>>();
    pairs.sort();
    assert_eq!(
        pairs,
        vec![
            (b"one".to_vec(), b"updated".to_vec()),
            (b"two".to_vec(), b"2".to_vec())
        ]
    );

    assert_integer(run(&dispatcher, &[b"HDEL", b"hash", b"one", b"missing"]), 1);
    assert_null_bulk(run(&dispatcher, &[b"HGET", b"hash", b"one"]));
}

#[test]
fn list_commands_preserve_lpush_order_and_normalize_negative_ranges() {
    let dispatcher = dispatcher();
    assert_integer(run(&dispatcher, &[b"LPUSH", b"list", b"a", b"b", b"c"]), 3);
    assert_integer(run(&dispatcher, &[b"RPUSH", b"list", b"d", b"e"]), 5);
    assert_array_bulk(
        run(&dispatcher, &[b"LRANGE", b"list", b"0", b"-1"]),
        &[b"c", b"b", b"a", b"d", b"e"],
    );
    assert_array_bulk(
        run(&dispatcher, &[b"LRANGE", b"list", b"-2", b"-1"]),
        &[b"d", b"e"],
    );
    assert_bulk(run(&dispatcher, &[b"LPOP", b"list"]), b"c");
    assert_bulk(run(&dispatcher, &[b"RPOP", b"list"]), b"e");
}

#[test]
fn set_commands_deduplicate_members_and_report_membership() {
    let dispatcher = dispatcher();
    assert_integer(run(&dispatcher, &[b"SADD", b"set", b"a", b"b", b"a"]), 2);
    assert_integer(run(&dispatcher, &[b"SISMEMBER", b"set", b"a"]), 1);
    assert_integer(run(&dispatcher, &[b"SISMEMBER", b"set", b"missing"]), 0);
    assert_array_bulk_sorted(run(&dispatcher, &[b"SMEMBERS", b"set"]), &[b"a", b"b"]);
    assert_integer(run(&dispatcher, &[b"SREM", b"set", b"a", b"missing"]), 1);
}

#[test]
fn commands_return_wrongtype_errors_for_incompatible_values() {
    let dispatcher = dispatcher();
    assert_simple(run(&dispatcher, &[b"SET", b"string", b"value"]), b"OK");
    assert_wrongtype(run(&dispatcher, &[b"HGET", b"string", b"field"]));
    assert_wrongtype(run(&dispatcher, &[b"LPUSH", b"string", b"value"]));
    assert_wrongtype(run(&dispatcher, &[b"SADD", b"string", b"member"]));
}

fn assert_simple(frame: Frame, expected: &[u8]) {
    match frame {
        Frame::SimpleString(value) => assert_eq!(value.as_ref(), expected),
        other => panic!("expected simple string, got {other:?}"),
    }
}

fn assert_bulk(frame: Frame, expected: &[u8]) {
    match frame {
        Frame::BulkString(Some(value)) => assert_eq!(value.as_ref(), expected),
        other => panic!("expected bulk string, got {other:?}"),
    }
}

fn assert_null_bulk(frame: Frame) {
    assert!(
        matches!(&frame, Frame::BulkString(None)),
        "expected null bulk string, got {frame:?}"
    );
}

fn assert_integer(frame: Frame, expected: i64) {
    assert!(
        matches!(&frame, Frame::Integer(value) if *value == expected),
        "expected integer {expected}, got {frame:?}"
    );
}

fn assert_error(frame: Frame) {
    assert!(
        matches!(&frame, Frame::Error(_)),
        "expected RESP error, got {frame:?}"
    );
}

fn assert_wrongtype(frame: Frame) {
    match frame {
        Frame::Error(message) => assert!(
            message
                .starts_with(b"WRONGTYPE Operation against a key holding the wrong kind of value"),
            "unexpected command error: {message:?}"
        ),
        other => panic!("expected WRONGTYPE error, got {other:?}"),
    }
}

fn bulk_bytes(frame: &Frame) -> Vec<u8> {
    match frame {
        Frame::BulkString(Some(value)) => value.to_vec(),
        other => panic!("expected bulk string, got {other:?}"),
    }
}

fn assert_array_bulk(frame: Frame, expected: &[&[u8]]) {
    let Frame::Array(Some(values)) = frame else {
        panic!("expected RESP array");
    };
    let values = values.iter().map(bulk_bytes).collect::<Vec<_>>();
    assert_eq!(
        values,
        expected
            .iter()
            .map(|value| value.to_vec())
            .collect::<Vec<_>>()
    );
}

fn assert_array_bulk_sorted(frame: Frame, expected: &[&[u8]]) {
    let Frame::Array(Some(values)) = frame else {
        panic!("expected RESP array");
    };
    let mut values = values.iter().map(bulk_bytes).collect::<Vec<_>>();
    values.sort();
    assert_eq!(
        values,
        expected
            .iter()
            .map(|value| value.to_vec())
            .collect::<Vec<_>>()
    );
}
