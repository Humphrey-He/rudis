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
                // Error text may include an invalid command or argument supplied by
                // the peer. Keep it on one RESP line so it cannot inject replies.
                let mut remaining = value.as_ref();
                while let Some(index) = remaining
                    .iter()
                    .position(|byte| *byte == b'\r' || *byte == b'\n')
                {
                    dst.extend_from_slice(&remaining[..index]);
                    dst.put_u8(b' ');
                    remaining = &remaining[index + 1..];
                }
                dst.extend_from_slice(remaining);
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

/// Incrementally decodes RESP2 frames from a connection-owned input buffer.
///
/// Append incoming bytes through [`Decoder::buffer_mut`], then call [`Decoder::decode`]
/// until it returns `None`. Bytes already appended must remain in the buffer until
/// consumed by `decode`.
#[derive(Debug)]
pub struct Decoder {
    input: BytesMut,
    initial_capacity: usize,
    cursor: usize,
    phase: DecodePhase,
    arrays: Vec<ArrayState>,
}

impl Decoder {
    /// Creates a decoder with the requested initial input-buffer capacity.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            input: BytesMut::with_capacity(capacity),
            initial_capacity: capacity,
            cursor: 0,
            phase: DecodePhase::Type,
            arrays: Vec::new(),
        }
    }

    /// Returns the input buffer to which the caller appends newly read bytes.
    pub fn buffer_mut(&mut self) -> &mut BytesMut {
        &mut self.input
    }

    /// Decodes one complete frame, retaining parsing progress when input is partial.
    pub fn decode(&mut self) -> Result<Option<Frame>, ProtocolError> {
        match self.decode_parsed() {
            Ok(Some(parsed)) => {
                let frame_bytes = self.input.split_to(self.cursor).freeze();
                self.reset_parse_state();
                Ok(Some(parsed.materialize(&frame_bytes)))
            }
            Ok(None) => Ok(None),
            Err(error) => {
                // Keep the input intact, matching Parser::parse's error behavior.
                self.reset_parse_state();
                Err(error)
            }
        }
    }

    /// Releases an oversized empty input allocation and restores the initial capacity.
    /// Returns `true` when the buffer allocation was replaced.
    pub fn reset_if_empty(&mut self, max_retained_capacity: usize) -> bool {
        if !self.input.is_empty() {
            return false;
        }

        self.reset_parse_state();
        if self.input.capacity() <= max_retained_capacity {
            return false;
        }

        self.input = BytesMut::with_capacity(self.initial_capacity);
        true
    }

    fn decode_parsed(&mut self) -> Result<Option<ParsedFrame>, ProtocolError> {
        loop {
            match self.phase {
                DecodePhase::Type => {
                    if self.arrays.len() > MAX_NESTING_DEPTH {
                        return Err(ProtocolError::NestingTooDeep);
                    }
                    if self.cursor == self.input.len() {
                        return Ok(None);
                    }

                    let marker = self.input[self.cursor];
                    self.cursor += 1;
                    match marker {
                        b'+' | b'-' | b':' | b'$' | b'*' => {
                            self.phase = DecodePhase::Line {
                                marker,
                                start: self.cursor,
                            };
                        }
                        other => return Err(ProtocolError::UnknownType(other)),
                    }
                }
                DecodePhase::Line { marker, start } => {
                    let mut line_end = self.cursor;
                    let mut found_line_end = false;
                    while line_end < self.input.len() {
                        match self.input[line_end] {
                            b'\n' => return Err(ProtocolError::InvalidLineEnding),
                            b'\r' => {
                                if line_end - start > MAX_LINE_LEN {
                                    return Err(ProtocolError::LineTooLong);
                                }
                                if line_end + 1 == self.input.len() {
                                    self.cursor = line_end;
                                    return Ok(None);
                                }
                                if self.input[line_end + 1] != b'\n' {
                                    return Err(ProtocolError::InvalidLineEnding);
                                }
                                self.cursor = line_end + 2;
                                found_line_end = true;
                                break;
                            }
                            _ => {
                                if line_end - start >= MAX_LINE_LEN {
                                    return Err(ProtocolError::LineTooLong);
                                }
                                line_end += 1;
                                self.cursor = line_end;
                            }
                        }
                    }

                    if !found_line_end {
                        return Ok(None);
                    }

                    self.phase = DecodePhase::Type;
                    if let Some(parsed) = self.complete_line(marker, start..line_end)? {
                        return Ok(Some(parsed));
                    }
                }
                DecodePhase::Bulk {
                    start,
                    end,
                    frame_end,
                } => {
                    if frame_end > self.input.len() {
                        return Ok(None);
                    }
                    if self.input[end] != b'\r' || self.input[end + 1] != b'\n' {
                        return Err(ProtocolError::MissingBulkTerminator);
                    }

                    self.cursor = frame_end;
                    self.phase = DecodePhase::Type;
                    if let Some(parsed) =
                        self.complete_frame(ParsedFrame::BulkString(Some(start..end)))
                    {
                        return Ok(Some(parsed));
                    }
                }
            }
        }
    }

    fn complete_line(
        &mut self,
        marker: u8,
        line: Range<usize>,
    ) -> Result<Option<ParsedFrame>, ProtocolError> {
        match marker {
            b'+' => Ok(self.complete_frame(ParsedFrame::SimpleString(line))),
            b'-' => Ok(self.complete_frame(ParsedFrame::Error(line))),
            b':' => {
                let value = parse_integer(&self.input[line])?;
                Ok(self.complete_frame(ParsedFrame::Integer(value)))
            }
            b'$' => {
                let length = parse_integer(&self.input[line])?;
                if length == -1 {
                    return Ok(self.complete_frame(ParsedFrame::BulkString(None)));
                }
                if length < -1 {
                    return Err(ProtocolError::InvalidInteger);
                }

                let length = usize::try_from(length).map_err(|_| ProtocolError::BulkTooLarge)?;
                if length > MAX_BULK_LEN {
                    return Err(ProtocolError::BulkTooLarge);
                }

                let start = self.cursor;
                let end = start
                    .checked_add(length)
                    .ok_or(ProtocolError::LengthOverflow)?;
                let frame_end = end.checked_add(2).ok_or(ProtocolError::LengthOverflow)?;
                self.phase = DecodePhase::Bulk {
                    start,
                    end,
                    frame_end,
                };
                Ok(None)
            }
            b'*' => {
                let length = parse_integer(&self.input[line])?;
                if length == -1 {
                    return Ok(self.complete_frame(ParsedFrame::Array(None)));
                }
                if length < -1 {
                    return Err(ProtocolError::InvalidInteger);
                }

                let length = usize::try_from(length).map_err(|_| ProtocolError::ArrayTooLarge)?;
                if length > MAX_ARRAY_LEN {
                    return Err(ProtocolError::ArrayTooLarge);
                }
                if length == 0 {
                    return Ok(self.complete_frame(ParsedFrame::Array(Some(Vec::new()))));
                }
                if self.arrays.len() >= MAX_NESTING_DEPTH {
                    return Err(ProtocolError::NestingTooDeep);
                }

                // Do not allocate based on the peer-declared element count.
                self.arrays.push(ArrayState {
                    remaining: length,
                    values: Vec::new(),
                });
                Ok(None)
            }
            _ => unreachable!("only RESP line markers enter the line parser"),
        }
    }

    fn complete_frame(&mut self, mut frame: ParsedFrame) -> Option<ParsedFrame> {
        loop {
            let Some(parent) = self.arrays.last_mut() else {
                return Some(frame);
            };

            parent.values.push(frame);
            parent.remaining -= 1;
            if parent.remaining != 0 {
                return None;
            }

            let completed = self.arrays.pop().expect("the parent array exists");
            frame = ParsedFrame::Array(Some(completed.values));
        }
    }

    fn reset_parse_state(&mut self) {
        self.cursor = 0;
        self.phase = DecodePhase::Type;
        self.arrays.clear();
    }
}

#[derive(Debug, Clone, Copy)]
enum DecodePhase {
    Type,
    Line {
        marker: u8,
        start: usize,
    },
    Bulk {
        start: usize,
        end: usize,
        frame_end: usize,
    },
}

#[derive(Debug)]
struct ArrayState {
    remaining: usize,
    values: Vec<ParsedFrame>,
}

#[derive(Debug)]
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
    use super::{Decoder, Frame, Parser, ProtocolError, MAX_NESTING_DEPTH};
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
    fn decoder_handles_fragmented_nested_arrays_bulk_strings_and_pipeline() {
        let encoded = &b"*2\r\n+one\r\n*2\r\n$5\r\nhello\r\n:7\r\n$3\r\nhey\r\n"[..];
        let mut decoder = Decoder::with_capacity(8);
        let mut frames = Vec::new();

        for chunk in encoded.chunks(1) {
            decoder.buffer_mut().extend_from_slice(chunk);
            while let Some(frame) = decoder.decode().unwrap() {
                frames.push(frame);
            }
        }

        assert_eq!(
            frames,
            vec![
                Frame::Array(Some(vec![
                    Frame::SimpleString(Bytes::from_static(b"one")),
                    Frame::Array(Some(vec![
                        Frame::BulkString(Some(Bytes::from_static(b"hello"))),
                        Frame::Integer(7),
                    ])),
                ])),
                Frame::BulkString(Some(Bytes::from_static(b"hey"))),
            ]
        );
    }

    #[test]
    fn decoder_retains_partial_bulk_state_until_the_payload_arrives() {
        let mut decoder = Decoder::with_capacity(16);
        decoder.buffer_mut().extend_from_slice(b"$5\r\nhel");
        assert_eq!(decoder.decode().unwrap(), None);

        decoder.buffer_mut().extend_from_slice(b"lo\r");
        assert_eq!(decoder.decode().unwrap(), None);

        decoder.buffer_mut().extend_from_slice(b"\n");
        assert_eq!(
            decoder.decode().unwrap(),
            Some(Frame::BulkString(Some(Bytes::from_static(b"hello"))))
        );
    }

    #[test]
    fn decoder_resets_an_oversized_empty_input_buffer_after_consumption() {
        let mut decoder = Decoder::with_capacity(16);
        decoder.buffer_mut().reserve(128 * 1024);
        decoder.buffer_mut().extend_from_slice(b"+ok\r\n");

        assert_eq!(
            decoder.decode().unwrap(),
            Some(Frame::SimpleString(Bytes::from_static(b"ok")))
        );
        assert!(decoder.buffer_mut().is_empty());
        assert!(decoder.reset_if_empty(64 * 1024));
        assert!(decoder.buffer_mut().capacity() <= 64 * 1024);
    }

    #[test]
    fn decoder_matches_parser_at_the_nesting_depth_boundary() {
        let mut valid = BytesMut::new();
        for _ in 0..MAX_NESTING_DEPTH {
            valid.extend_from_slice(b"*1\r\n");
        }
        valid.extend_from_slice(b"*0\r\n");

        let mut parser_input = valid.clone();
        assert!(Parser::parse(&mut parser_input).unwrap().is_some());

        let mut decoder = Decoder::with_capacity(valid.len());
        decoder.buffer_mut().extend_from_slice(&valid);
        assert!(decoder.decode().unwrap().is_some());

        let mut too_deep = BytesMut::new();
        for _ in 0..=MAX_NESTING_DEPTH {
            too_deep.extend_from_slice(b"*1\r\n");
        }

        let mut parser_input = too_deep.clone();
        assert_eq!(
            Parser::parse(&mut parser_input).unwrap_err(),
            ProtocolError::NestingTooDeep
        );

        let mut decoder = Decoder::with_capacity(too_deep.len());
        decoder.buffer_mut().extend_from_slice(&too_deep);
        assert_eq!(decoder.decode().unwrap_err(), ProtocolError::NestingTooDeep);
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
            (&b"$2\r\nx!xx"[..], ProtocolError::MissingBulkTerminator),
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

    #[test]
    fn fragmented_empty_and_binary_bulk_commands_preserve_pipeline_boundaries() {
        let commands = vec![
            Frame::Array(Some(vec![
                Frame::BulkString(Some(Bytes::from_static(b"SET"))),
                Frame::BulkString(Some(Bytes::new())),
                Frame::BulkString(Some(Bytes::new())),
            ])),
            Frame::Array(Some(vec![
                Frame::BulkString(Some(Bytes::from_static(b"SET"))),
                Frame::BulkString(Some(Bytes::from_static(b"key\r\n\0tail"))),
                Frame::BulkString(Some(Bytes::from_static(b"\0\r\n$4\r\nPING\r\n"))),
            ])),
        ];
        let mut encoded = BytesMut::new();
        for command in &commands {
            command.encode(&mut encoded);
        }
        assert_eq!(parse_all(encoded.clone()), commands);

        let mut decoder = Decoder::with_capacity(4);
        let mut decoded = Vec::new();
        for chunk in encoded.chunks(1) {
            decoder.buffer_mut().extend_from_slice(chunk);
            while let Some(frame) = decoder.decode().unwrap() {
                decoded.push(frame);
            }
        }
        assert_eq!(decoded, commands);
        assert!(decoder.buffer_mut().is_empty());
    }

    #[test]
    fn oversized_headers_are_rejected_before_a_payload_is_received() {
        for (encoded, expected) in [
            (
                format!("${}\r\n", super::MAX_BULK_LEN + 1),
                ProtocolError::BulkTooLarge,
            ),
            (
                format!("*{}\r\n", super::MAX_ARRAY_LEN + 1),
                ProtocolError::ArrayTooLarge,
            ),
            (
                format!("+{}\r\n", "x".repeat(super::MAX_LINE_LEN + 1)),
                ProtocolError::LineTooLong,
            ),
        ] {
            let mut input = BytesMut::from(encoded.as_bytes());
            assert_eq!(Parser::parse(&mut input).unwrap_err(), expected);
            assert_eq!(input.as_ref(), encoded.as_bytes());

            let mut decoder = Decoder::with_capacity(encoded.len());
            decoder.buffer_mut().extend_from_slice(encoded.as_bytes());
            assert_eq!(decoder.decode().unwrap_err(), expected);
            assert_eq!(decoder.buffer_mut().as_ref(), encoded.as_bytes());
        }
    }

    #[test]
    fn error_text_cannot_inject_additional_resp_reply_lines() {
        let mut encoded = BytesMut::new();
        let error = Frame::Error(Bytes::from_static(b"ERR bad\r\n+INJECTED\r\n\0tail"));
        error.encode(&mut encoded);
        Frame::SimpleString(Bytes::from_static(b"PONG")).encode(&mut encoded);
        let expected = vec![
            Frame::Error(Bytes::from_static(b"ERR bad  +INJECTED  \0tail")),
            Frame::SimpleString(Bytes::from_static(b"PONG")),
        ];
        assert_eq!(parse_all(encoded.clone()), expected);

        let mut decoder = Decoder::with_capacity(encoded.len());
        decoder.buffer_mut().extend_from_slice(&encoded);
        let mut decoded = Vec::new();
        while let Some(frame) = decoder.decode().unwrap() {
            decoded.push(frame);
        }
        assert_eq!(decoded, expected);
    }
}
