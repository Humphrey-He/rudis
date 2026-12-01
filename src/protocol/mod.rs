use bytes::{BufMut, Bytes, BytesMut};
use std::ops::Range;
use thiserror::Error;

const MAX_LINE_LEN: usize = 64 * 1024;
const MAX_BULK_LEN: usize = 512 * 1024 * 1024;
const MAX_ARRAY_LEN: usize = 1_000_000;
const MAX_NESTING_DEPTH: usize = 128;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    SimpleString(Bytes),
    Error(Bytes),
    Integer(i64),
    BulkString(Option<Bytes>),
    Array(Option<Vec<Frame>>),
}

impl Frame {
    pub fn encode(&self, dst: &mut BytesMut) {
        match self {
            Self::SimpleString(value) => {
                dst.put_u8(b'+');
                dst.extend_from_slice(value);
                dst.extend_from_slice(b"\r\n");
            }
            Self::Error(value) => {
                dst.put_u8(b'-');
                dst.extend_from_slice(value);
                dst.extend_from_slice(b"\r\n");
            }
            Self::Integer(value) => {
                dst.put_u8(b':');
                encode_decimal(*value, dst);
                dst.extend_from_slice(b"\r\n");
            }
            Self::BulkString(Some(value)) => {
                dst.put_u8(b'$');
                encode_unsigned(
                    u64::try_from(value.len()).expect("bulk string length must fit in u64"),
                    dst,
                );
                dst.extend_from_slice(b"\r\n");
                dst.extend_from_slice(value);
                dst.extend_from_slice(b"\r\n");
            }
            Self::BulkString(None) => dst.extend_from_slice(b"$-1\r\n"),
            Self::Array(Some(values)) => {
                dst.put_u8(b'*');
                encode_unsigned(
                    u64::try_from(values.len()).expect("array length must fit in u64"),
                    dst,
                );
                dst.extend_from_slice(b"\r\n");
                for value in values {
                    value.encode(dst);
                }
            }
            Self::Array(None) => dst.extend_from_slice(b"*-1\r\n"),
        }
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ProtocolError {
    #[error("unknown RESP type byte 0x{0:02x}")]
    UnknownType(u8),
    #[error("invalid RESP line ending")]
    InvalidLineEnding,
    #[error("RESP line exceeds the maximum length")]
    LineTooLong,
    #[error("invalid RESP integer")]
    InvalidInteger,
    #[error("RESP integer is out of range")]
    IntegerOutOfRange,
    #[error("RESP bulk string exceeds the maximum length")]
    BulkTooLarge,
    #[error("RESP array exceeds the maximum element count")]
    ArrayTooLarge,
    #[error("RESP nesting depth exceeds the maximum")]
    NestingTooDeep,
    #[error("RESP length arithmetic overflow")]
    LengthOverflow,
    #[error("bulk string is missing its trailing CRLF")]
    MissingBulkTerminator,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct Parser;

impl Parser {
    /// Parses one complete RESP2 frame without modifying the buffer on partial input.
    pub fn parse(buf: &mut BytesMut) -> Result<Option<Frame>, ProtocolError> {
        if buf.is_empty() {
            return Ok(None);
        }

        let mut cursor = 0;
        let Some(parsed) = parse_frame(buf.as_ref(), &mut cursor, 0)? else {
            return Ok(None);
        };

        let frame_bytes = buf.split_to(cursor).freeze();
        Ok(Some(parsed.materialize(&frame_bytes)))
    }
}

enum ParsedFrame {
    SimpleString(Range<usize>),
    Error(Range<usize>),
    Integer(i64),
    BulkString(Option<Range<usize>>),
    Array(Option<Vec<ParsedFrame>>),
}

impl ParsedFrame {
    fn materialize(self, frame_bytes: &Bytes) -> Frame {
        match self {
            Self::SimpleString(range) => Frame::SimpleString(frame_bytes.slice(range)),
            Self::Error(range) => Frame::Error(frame_bytes.slice(range)),
            Self::Integer(value) => Frame::Integer(value),
            Self::BulkString(Some(range)) => Frame::BulkString(Some(frame_bytes.slice(range))),
            Self::BulkString(None) => Frame::BulkString(None),
            Self::Array(Some(values)) => Frame::Array(Some(
                values
                    .into_iter()
                    .map(|value| value.materialize(frame_bytes))
                    .collect(),
            )),
            Self::Array(None) => Frame::Array(None),
        }
    }
}

fn parse_frame(
    input: &[u8],
    cursor: &mut usize,
    depth: usize,
) -> Result<Option<ParsedFrame>, ProtocolError> {
    if depth > MAX_NESTING_DEPTH {
        return Err(ProtocolError::NestingTooDeep);
    }

    let Some(&marker) = input.get(*cursor) else {
        return Ok(None);
    };
    *cursor += 1;

    match marker {
        b'+' | b'-' => {
            let Some(line) = read_line(input, cursor)? else {
                return Ok(None);
            };
            if marker == b'+' {
                Ok(Some(ParsedFrame::SimpleString(line)))
            } else {
                Ok(Some(ParsedFrame::Error(line)))
            }
        }
        b':' => {
            let Some(line) = read_line(input, cursor)? else {
                return Ok(None);
            };
            let value = parse_integer(&input[line])?;
            Ok(Some(ParsedFrame::Integer(value)))
        }
        b'$' => {
            let Some(line) = read_line(input, cursor)? else {
                return Ok(None);
            };
            let length = parse_integer(&input[line])?;
            if length == -1 {
                return Ok(Some(ParsedFrame::BulkString(None)));
            }
            if length < -1 {
                return Err(ProtocolError::InvalidInteger);
            }
            let length = usize::try_from(length).map_err(|_| ProtocolError::BulkTooLarge)?;
            if length > MAX_BULK_LEN {
                return Err(ProtocolError::BulkTooLarge);
            }

            let start = *cursor;
            let end = start
                .checked_add(length)
                .ok_or(ProtocolError::LengthOverflow)?;
            let frame_end = end.checked_add(2).ok_or(ProtocolError::LengthOverflow)?;
            if frame_end > input.len() {
                return Ok(None);
            }
            if input[end] != b'\r' || input[end + 1] != b'\n' {
                return Err(ProtocolError::MissingBulkTerminator);
            }
            *cursor = frame_end;
            Ok(Some(ParsedFrame::BulkString(Some(start..end))))
        }
        b'*' => {
            let Some(line) = read_line(input, cursor)? else {
                return Ok(None);
            };
            let length = parse_integer(&input[line])?;
            if length == -1 {
                return Ok(Some(ParsedFrame::Array(None)));
            }
            if length < -1 {
                return Err(ProtocolError::InvalidInteger);
            }
            let length = usize::try_from(length).map_err(|_| ProtocolError::ArrayTooLarge)?;
            if length > MAX_ARRAY_LEN {
                return Err(ProtocolError::ArrayTooLarge);
            }

            // Grow with parsed children instead of trusting a peer-controlled length.
            let mut values = Vec::new();
            for _ in 0..length {
                let Some(value) = parse_frame(input, cursor, depth + 1)? else {
                    return Ok(None);
                };
                values.push(value);
            }
            Ok(Some(ParsedFrame::Array(Some(values))))
        }
        other => Err(ProtocolError::UnknownType(other)),
    }
}

fn read_line(input: &[u8], cursor: &mut usize) -> Result<Option<Range<usize>>, ProtocolError> {
    let start = *cursor;
    for index in start..input.len() {
        match input[index] {
            b'\n' => return Err(ProtocolError::InvalidLineEnding),
            b'\r' => {
                if index - start > MAX_LINE_LEN {
                    return Err(ProtocolError::LineTooLong);
                }
                if index + 1 == input.len() {
                    return Ok(None);
                }
                if input[index + 1] != b'\n' {
                    return Err(ProtocolError::InvalidLineEnding);
                }
                *cursor = index + 2;
                return Ok(Some(start..index));
            }
            _ => {
                if index - start >= MAX_LINE_LEN {
                    return Err(ProtocolError::LineTooLong);
                }
            }
        }
    }
    Ok(None)
}

fn parse_integer(bytes: &[u8]) -> Result<i64, ProtocolError> {
    if bytes.is_empty() {
        return Err(ProtocolError::InvalidInteger);
    }

    let (negative, digits) = if bytes[0] == b'-' {
        (true, &bytes[1..])
    } else {
        (false, bytes)
    };
    if digits.is_empty() {
        return Err(ProtocolError::InvalidInteger);
    }

    let limit = if negative {
        (i64::MAX as u64) + 1
    } else {
        i64::MAX as u64
    };
    let mut value = 0_u64;
    for digit in digits {
        if !digit.is_ascii_digit() {
            return Err(ProtocolError::InvalidInteger);
        }
        value = value
            .checked_mul(10)
            .and_then(|value| value.checked_add(u64::from(digit - b'0')))
            .filter(|value| *value <= limit)
            .ok_or(ProtocolError::IntegerOutOfRange)?;
    }

    if negative {
        if value == (i64::MAX as u64) + 1 {
            Ok(i64::MIN)
        } else {
            Ok(-(value as i64))
        }
    } else {
        Ok(value as i64)
    }
}

fn encode_decimal(value: i64, dst: &mut BytesMut) {
    if value < 0 {
        dst.put_u8(b'-');
        encode_unsigned(value.unsigned_abs(), dst);
    } else {
        encode_unsigned(value as u64, dst);
    }
}

fn encode_unsigned(mut value: u64, dst: &mut BytesMut) {
    let mut digits = [0_u8; 20];
    let mut cursor = digits.len();
    loop {
        cursor -= 1;
        digits[cursor] = b'0' + (value % 10) as u8;
        value /= 10;
        if value == 0 {
            break;
        }
    }
    dst.extend_from_slice(&digits[cursor..]);
}

#[cfg(test)]
mod tests {
    use super::{Frame, Parser, ProtocolError};
    use bytes::{Bytes, BytesMut};

    fn parse_all(mut input: BytesMut) -> Vec<Frame> {
        let mut frames = Vec::new();
        while let Some(frame) = Parser::parse(&mut input).unwrap() {
            frames.push(frame);
        }
        frames
    }

    #[test]
    fn parses_resp2_frame_types_and_nested_arrays() {
        let input = BytesMut::from(
            &b"+OK\r\n-ERR nope\r\n:42\r\n$3\r\nhey\r\n$-1\r\n*-1\r\n*2\r\n+one\r\n:2\r\n"[..],
        );
        assert_eq!(
            parse_all(input),
            vec![
                Frame::SimpleString(Bytes::from_static(b"OK")),
                Frame::Error(Bytes::from_static(b"ERR nope")),
                Frame::Integer(42),
                Frame::BulkString(Some(Bytes::from_static(b"hey"))),
                Frame::BulkString(None),
                Frame::Array(None),
                Frame::Array(Some(vec![
                    Frame::SimpleString(Bytes::from_static(b"one")),
                    Frame::Integer(2),
                ])),
            ]
        );
    }

    #[test]
    fn incomplete_frames_leave_buffer_unchanged() {
        for bytes in [
            &b"+OK\r"[..],
            &b"$5\r\nhel"[..],
            &b"$5\r\nhello\r"[..],
            &b"*2\r\n$3\r\none\r\n$4\r\ntw"[..],
        ] {
            let mut input = BytesMut::from(bytes);
            let original = input.clone();
            assert_eq!(Parser::parse(&mut input).unwrap(), None);
            assert_eq!(input, original);
        }
    }

    #[test]
    fn consumes_only_one_frame_from_pipeline() {
        let mut input = BytesMut::from(&b"+one\r\n:2\r\n"[..]);
        assert_eq!(
            Parser::parse(&mut input).unwrap(),
            Some(Frame::SimpleString(Bytes::from_static(b"one")))
        );
        assert_eq!(input, &b":2\r\n"[..]);
        assert_eq!(Parser::parse(&mut input).unwrap(), Some(Frame::Integer(2)));
        assert!(input.is_empty());
    }

    #[test]
    fn large_incomplete_array_keeps_the_input_buffer_unchanged() {
        let mut input = BytesMut::from(&b"*1000000\r\n+item\r\n"[..]);
        let original = input.clone();

        assert_eq!(Parser::parse(&mut input).unwrap(), None);
        assert_eq!(input, original);
    }

    #[test]
    fn bulk_string_payload_is_zero_copy() {
        let mut input = BytesMut::from(&b"$5\r\nhello\r\n"[..]);
        let payload_ptr = input.as_ptr().wrapping_add(b"$5\r\n".len());
        let Some(Frame::BulkString(Some(payload))) = Parser::parse(&mut input).unwrap() else {
            panic!("expected bulk string");
        };
        assert_eq!(payload.as_ptr(), payload_ptr);
    }

    #[test]
    fn malformed_frames_return_typed_errors_without_consuming() {
        for (bytes, expected) in [
            (&b"?bad\r\n"[..], ProtocolError::UnknownType(b'?')),
            (&b":x\r\n"[..], ProtocolError::InvalidInteger),
            (&b"$2\r\nx!\r\n"[..], ProtocolError::MissingBulkTerminator),
            (&b"*-2\r\n"[..], ProtocolError::InvalidInteger),
            (&b"+bad\n"[..], ProtocolError::InvalidLineEnding),
        ] {
            let mut input = BytesMut::from(bytes);
            let original = input.clone();
            assert_eq!(Parser::parse(&mut input).unwrap_err(), expected);
            assert_eq!(input, original);
        }
    }

    #[test]
    fn frame_encoding_round_trips() {
        let frame = Frame::Array(Some(vec![
            Frame::SimpleString(Bytes::from_static(b"OK")),
            Frame::Integer(i64::MIN),
            Frame::BulkString(Some(Bytes::from_static(b"a\r\nb"))),
            Frame::BulkString(None),
        ]));
        let mut encoded = BytesMut::new();
        frame.encode(&mut encoded);
        assert_eq!(Parser::parse(&mut encoded).unwrap(), Some(frame));
        assert!(encoded.is_empty());
    }
}
