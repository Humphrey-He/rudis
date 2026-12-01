use bytes::{Bytes, BytesMut};
use rudis::protocol::{Frame, Parser};

fn bulk(value: &[u8]) -> Frame {
    Frame::BulkString(Some(Bytes::copy_from_slice(value)))
}

#[test]
fn incomplete_frame_does_not_consume_buffer() {
    let mut input = BytesMut::from(&b"$5\r\nhe"[..]);
    let original = input.clone();

    let parsed = Parser::parse(&mut input).expect("partial frame is valid so far");

    assert!(parsed.is_none());
    assert_eq!(input, original);
}

#[test]
fn parser_decodes_nested_arrays_and_null_bulk_strings() {
    let mut input = BytesMut::from(&b"*3\r\n$3\r\nGET\r\n*2\r\n:7\r\n$1\r\nx\r\n$-1\r\n"[..]);
    let frame = Parser::parse(&mut input)
        .expect("valid frame")
        .expect("complete frame");

    let Frame::Array(Some(items)) = frame else {
        panic!("expected top-level array");
    };
    assert_eq!(items.len(), 3);
    assert_bulk(&items[0], b"GET");
    assert!(matches!(&items[2], Frame::BulkString(None)));
    let Frame::Array(Some(nested)) = &items[1] else {
        panic!("expected nested array");
    };
    assert!(matches!(&nested[0], Frame::Integer(7)));
    assert_bulk(&nested[1], b"x");
    assert!(input.is_empty());
}

#[test]
fn parser_consumes_one_frame_and_preserves_pipeline_tail() {
    let mut input = BytesMut::new();
    bulk(b"one").encode(&mut input);
    Frame::Integer(2).encode(&mut input);

    let first = Parser::parse(&mut input)
        .expect("valid first frame")
        .expect("complete first frame");
    assert_bulk(&first, b"one");

    let second = Parser::parse(&mut input)
        .expect("valid second frame")
        .expect("complete second frame");
    assert!(matches!(second, Frame::Integer(2)));
    assert!(input.is_empty());
}

#[test]
fn parser_rejects_an_unknown_resp_prefix() {
    let mut input = BytesMut::from(&b"?invalid\r\n"[..]);
    assert!(Parser::parse(&mut input).is_err());
}

fn assert_bulk(frame: &Frame, expected: &[u8]) {
    match frame {
        Frame::BulkString(Some(value)) => assert_eq!(value.as_ref(), expected),
        other => panic!("expected bulk string, got {other:?}"),
    }
}
