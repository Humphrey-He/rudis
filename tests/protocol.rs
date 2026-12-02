use bytes::{Bytes, BytesMut};
use rudis::protocol::{Decoder, Frame, Parser, ProtocolError};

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

#[test]
fn decoder_handles_arbitrary_chunks_inside_nested_arrays_and_bulk_payloads() {
    let expected = vec![
        Frame::Array(Some(vec![
            bulk(b"SET"),
            Frame::Array(Some(vec![bulk(b"key"), bulk(b"value\r\nwith-crlf")])),
        ])),
        Frame::Array(Some(vec![bulk(b"GET"), bulk(b"key")])),
    ];
    let mut encoded = BytesMut::new();
    for frame in &expected {
        frame.encode(&mut encoded);
    }

    let mut decoder = Decoder::with_capacity(8);
    let mut decoded = Vec::new();
    let chunk_sizes = [1, 4, 2, 7, 3, 5];
    let mut offset = 0;
    let mut chunk_index = 0;
    while offset < encoded.len() {
        let end = (offset + chunk_sizes[chunk_index % chunk_sizes.len()]).min(encoded.len());
        decoder
            .buffer_mut()
            .extend_from_slice(&encoded[offset..end]);
        offset = end;
        chunk_index += 1;

        while let Some(frame) = decoder.decode().expect("fragmented RESP remains valid") {
            decoded.push(frame);
        }
    }

    assert_eq!(decoded, expected);
    assert!(decoder.buffer_mut().is_empty());
}

#[test]
fn decoder_drains_multiple_complete_pipeline_frames_from_one_buffer() {
    let expected = vec![bulk(b"first"), Frame::Integer(2), Frame::Array(None)];
    let mut input = BytesMut::new();
    for frame in &expected {
        frame.encode(&mut input);
    }

    let mut decoder = Decoder::with_capacity(input.len());
    decoder.buffer_mut().extend_from_slice(&input);
    let decoded = std::iter::from_fn(|| decoder.decode().expect("valid pipeline frame"))
        .collect::<Vec<_>>();

    assert_eq!(decoded, expected);
    assert!(decoder.buffer_mut().is_empty());
}

#[test]
fn decoder_reports_protocol_errors_without_consuming_the_invalid_input() {
    let malformed = b"*1\r\n?invalid\r\n";
    let mut decoder = Decoder::with_capacity(malformed.len());
    decoder.buffer_mut().extend_from_slice(malformed);

    assert_eq!(
        decoder.decode().expect_err("unknown nested RESP marker"),
        ProtocolError::UnknownType(b'?')
    );
    assert_eq!(&decoder.buffer_mut()[..], &malformed[..]);
}

fn assert_bulk(frame: &Frame, expected: &[u8]) {
    match frame {
        Frame::BulkString(Some(value)) => assert_eq!(value.as_ref(), expected),
        other => panic!("expected bulk string, got {other:?}"),
    }
}
