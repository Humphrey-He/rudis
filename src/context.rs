use crate::namespace::ResourceLimits;
use bytes::Bytes;
use thiserror::Error;

const MAGIC: &[u8; 5] = b"RCTX2";
const LEASE_MAGIC: &[u8; 4] = b"RLS1";
const IDEMPOTENCY_MAGIC: &[u8; 4] = b"RID1";
const RUN_MAGIC: &[u8; 4] = b"RRN1";
const IMPORTANCE_SCALE: u32 = 1_000_000;
const MAX_ENCODED_COUNT: usize = 65_536;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaseValue {
    pub owner: Bytes,
    pub fence_token: u64,
    pub acquired_at_unix_ms: u64,
    pub expires_at_unix_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IdempotencyValue {
    pub request_id: Bytes,
    pub fingerprint: Bytes,
    pub result_hash: Option<Bytes>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunStateValue {
    pub run_id: Bytes,
    pub agent_type: Bytes,
    pub state: Bytes,
    pub metadata: Bytes,
}

impl IdempotencyValue {
    pub fn is_completed(&self) -> bool {
        self.result_hash.is_some()
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum LeaseError {
    #[error("lease encoding is malformed")]
    Malformed,
    #[error("lease value exceeds the configured resource limit")]
    TooLarge,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum IdempotencyError {
    #[error("idempotency encoding is malformed")]
    Malformed,
    #[error("idempotency value exceeds the configured resource limit")]
    TooLarge,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum RunStateError {
    #[error("run state encoding is malformed")]
    Malformed,
    #[error("run state value exceeds the configured resource limit")]
    TooLarge,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContextMessage {
    pub message_id: Bytes,
    pub sequence: u64,
    pub role: Bytes,
    pub content: Bytes,
    pub token_count: u64,
    pub importance_micros: u32,
    pub evidence_ids: Vec<Bytes>,
    pub metadata: Bytes,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContextSummary {
    pub summary_id: Bytes,
    pub content: Bytes,
    pub token_count: u64,
    pub covered_ids: Vec<Bytes>,
    pub version: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SessionContext {
    pub messages: Vec<ContextMessage>,
    pub total_tokens: u64,
    pub next_sequence: u64,
    pub summary: Option<ContextSummary>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AppendOutcome {
    pub sequence: u64,
    pub total_tokens: u64,
    pub duplicate: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SummaryOutcome {
    Applied,
    Stale,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ContextError {
    #[error("context encoding is malformed")]
    Malformed,
    #[error("context value exceeds the configured resource limit")]
    TooLarge,
    #[error("message_id is already present with different content")]
    DuplicateConflict,
    #[error("context token count would overflow")]
    TokenOverflow,
}

pub fn context_internal_key(session_key: &[u8]) -> Bytes {
    internal_key(b"__ai__:context:", session_key)
}

pub fn lease_internal_key(resource: &[u8]) -> Bytes {
    internal_key(b"__ai__:lease:", resource)
}

pub fn lease_sequence_internal_key(resource: &[u8]) -> Bytes {
    internal_key(b"__ai__:lease-seq:", resource)
}

pub fn idempotency_internal_key(request_id: &[u8]) -> Bytes {
    internal_key(b"__ai__:idempotency:", request_id)
}

pub fn run_internal_key(run_id: &[u8]) -> Bytes {
    internal_key(b"__ai__:run:", run_id)
}

fn internal_key(prefix: &[u8], value: &[u8]) -> Bytes {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in value {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    let prefix = std::str::from_utf8(prefix).unwrap_or("__ai__:internal:");
    Bytes::from(format!("{prefix}{hash:016x}"))
}

pub fn encode_lease(value: &LeaseValue, limits: ResourceLimits) -> Result<Bytes, LeaseError> {
    if value.owner.is_empty() || value.owner.len() > limits.max_context_identifier_bytes {
        return Err(LeaseError::TooLarge);
    }
    let mut output = Vec::new();
    output.extend_from_slice(LEASE_MAGIC);
    push_bytes(
        &mut output,
        &value.owner,
        limits.max_context_identifier_bytes,
    )
    .map_err(|_| LeaseError::TooLarge)?;
    push_u64(&mut output, value.fence_token);
    push_u64(&mut output, value.acquired_at_unix_ms);
    push_u64(&mut output, value.expires_at_unix_ms);
    if output.len() > limits.max_session_context_bytes {
        return Err(LeaseError::TooLarge);
    }
    Ok(Bytes::from(output))
}

pub fn decode_lease(value: &[u8], limits: ResourceLimits) -> Result<LeaseValue, LeaseError> {
    if value.len() > limits.max_session_context_bytes || value.len() < LEASE_MAGIC.len() {
        return Err(LeaseError::TooLarge);
    }
    let mut cursor = Cursor::new(value);
    if cursor
        .take(LEASE_MAGIC.len())
        .map_err(|_| LeaseError::Malformed)?
        != LEASE_MAGIC
    {
        return Err(LeaseError::Malformed);
    }
    let owner = cursor
        .bytes(limits.max_context_identifier_bytes)
        .map_err(|error| {
            if error == ContextError::TooLarge {
                LeaseError::TooLarge
            } else {
                LeaseError::Malformed
            }
        })?;
    let lease = LeaseValue {
        owner,
        fence_token: cursor.u64().map_err(|_| LeaseError::Malformed)?,
        acquired_at_unix_ms: cursor.u64().map_err(|_| LeaseError::Malformed)?,
        expires_at_unix_ms: cursor.u64().map_err(|_| LeaseError::Malformed)?,
    };
    if !cursor.is_empty() || lease.owner.is_empty() {
        return Err(LeaseError::Malformed);
    }
    Ok(lease)
}

pub fn encode_lease_sequence(sequence: u64) -> Bytes {
    Bytes::from(sequence.to_string())
}

pub fn decode_lease_sequence(value: &[u8]) -> Result<u64, LeaseError> {
    if value.is_empty() {
        return Err(LeaseError::Malformed);
    }
    std::str::from_utf8(value)
        .map_err(|_| LeaseError::Malformed)?
        .parse::<u64>()
        .map_err(|_| LeaseError::Malformed)
}

pub fn encode_idempotency(
    value: &IdempotencyValue,
    limits: ResourceLimits,
) -> Result<Bytes, IdempotencyError> {
    if value.request_id.is_empty()
        || value.request_id.len() > limits.max_context_identifier_bytes
        || value.fingerprint.is_empty()
        || value.fingerprint.len() > limits.max_context_identifier_bytes
        || value
            .result_hash
            .as_ref()
            .is_some_and(|hash| hash.is_empty() || hash.len() > limits.max_context_identifier_bytes)
    {
        return Err(IdempotencyError::TooLarge);
    }
    let mut output = Vec::new();
    output.extend_from_slice(IDEMPOTENCY_MAGIC);
    push_bytes(
        &mut output,
        &value.request_id,
        limits.max_context_identifier_bytes,
    )
    .map_err(|_| IdempotencyError::TooLarge)?;
    push_bytes(
        &mut output,
        &value.fingerprint,
        limits.max_context_identifier_bytes,
    )
    .map_err(|_| IdempotencyError::TooLarge)?;
    match &value.result_hash {
        None => output.push(0),
        Some(hash) => {
            output.push(1);
            push_bytes(&mut output, hash, limits.max_context_identifier_bytes)
                .map_err(|_| IdempotencyError::TooLarge)?;
        }
    }
    if output.len() > limits.max_session_context_bytes {
        return Err(IdempotencyError::TooLarge);
    }
    Ok(Bytes::from(output))
}

pub fn decode_idempotency(
    value: &[u8],
    limits: ResourceLimits,
) -> Result<IdempotencyValue, IdempotencyError> {
    if value.len() > limits.max_session_context_bytes || value.len() < IDEMPOTENCY_MAGIC.len() {
        return Err(IdempotencyError::TooLarge);
    }
    let mut cursor = Cursor::new(value);
    if cursor
        .take(IDEMPOTENCY_MAGIC.len())
        .map_err(|_| IdempotencyError::Malformed)?
        != IDEMPOTENCY_MAGIC
    {
        return Err(IdempotencyError::Malformed);
    }
    let request_id = cursor
        .bytes(limits.max_context_identifier_bytes)
        .map_err(|error| {
            if error == ContextError::TooLarge {
                IdempotencyError::TooLarge
            } else {
                IdempotencyError::Malformed
            }
        })?;
    let fingerprint = cursor
        .bytes(limits.max_context_identifier_bytes)
        .map_err(|error| {
            if error == ContextError::TooLarge {
                IdempotencyError::TooLarge
            } else {
                IdempotencyError::Malformed
            }
        })?;
    let result_hash = match cursor.byte().map_err(|_| IdempotencyError::Malformed)? {
        0 => None,
        1 => Some(
            cursor
                .bytes(limits.max_context_identifier_bytes)
                .map_err(|error| {
                    if error == ContextError::TooLarge {
                        IdempotencyError::TooLarge
                    } else {
                        IdempotencyError::Malformed
                    }
                })?,
        ),
        _ => return Err(IdempotencyError::Malformed),
    };
    if !cursor.is_empty() || request_id.is_empty() || fingerprint.is_empty() {
        return Err(IdempotencyError::Malformed);
    }
    Ok(IdempotencyValue {
        request_id,
        fingerprint,
        result_hash,
    })
}

pub fn encode_run_state(
    value: &RunStateValue,
    limits: ResourceLimits,
) -> Result<Bytes, RunStateError> {
    if value.run_id.is_empty()
        || value.run_id.len() > limits.max_context_identifier_bytes
        || value.agent_type.is_empty()
        || value.agent_type.len() > limits.max_context_identifier_bytes
        || value.state.is_empty()
        || value.state.len() > limits.max_context_identifier_bytes
        || value.metadata.len() > limits.max_context_metadata_bytes
    {
        return Err(RunStateError::TooLarge);
    }
    let mut output = Vec::new();
    output.extend_from_slice(RUN_MAGIC);
    push_bytes(
        &mut output,
        &value.run_id,
        limits.max_context_identifier_bytes,
    )
    .map_err(|_| RunStateError::TooLarge)?;
    push_bytes(
        &mut output,
        &value.agent_type,
        limits.max_context_identifier_bytes,
    )
    .map_err(|_| RunStateError::TooLarge)?;
    push_bytes(
        &mut output,
        &value.state,
        limits.max_context_identifier_bytes,
    )
    .map_err(|_| RunStateError::TooLarge)?;
    push_bytes(
        &mut output,
        &value.metadata,
        limits.max_context_metadata_bytes,
    )
    .map_err(|_| RunStateError::TooLarge)?;
    if output.len() > limits.max_session_context_bytes {
        return Err(RunStateError::TooLarge);
    }
    Ok(Bytes::from(output))
}

pub fn decode_run_state(
    value: &[u8],
    limits: ResourceLimits,
) -> Result<RunStateValue, RunStateError> {
    if value.len() > limits.max_session_context_bytes || value.len() < RUN_MAGIC.len() {
        return Err(RunStateError::TooLarge);
    }
    let mut cursor = Cursor::new(value);
    if cursor
        .take(RUN_MAGIC.len())
        .map_err(|_| RunStateError::Malformed)?
        != RUN_MAGIC
    {
        return Err(RunStateError::Malformed);
    }
    let map_context_error = |error: ContextError| {
        if error == ContextError::TooLarge {
            RunStateError::TooLarge
        } else {
            RunStateError::Malformed
        }
    };
    let run_id = cursor
        .bytes(limits.max_context_identifier_bytes)
        .map_err(map_context_error)?;
    let agent_type = cursor
        .bytes(limits.max_context_identifier_bytes)
        .map_err(map_context_error)?;
    let state = cursor
        .bytes(limits.max_context_identifier_bytes)
        .map_err(map_context_error)?;
    let metadata = cursor
        .bytes(limits.max_context_metadata_bytes)
        .map_err(map_context_error)?;
    if !cursor.is_empty() || run_id.is_empty() || agent_type.is_empty() || state.is_empty() {
        return Err(RunStateError::Malformed);
    }
    Ok(RunStateValue {
        run_id,
        agent_type,
        state,
        metadata,
    })
}

#[allow(clippy::too_many_arguments)]
pub fn append_message(
    context: &mut SessionContext,
    message_id: Bytes,
    role: Bytes,
    content: Bytes,
    token_count: u64,
    importance_micros: u32,
    evidence_ids: Vec<Bytes>,
    metadata: Bytes,
    limits: ResourceLimits,
) -> Result<AppendOutcome, ContextError> {
    if let Some(existing) = context
        .messages
        .iter()
        .find(|message| message.message_id == message_id)
    {
        if existing.role == role
            && existing.content == content
            && existing.token_count == token_count
            && existing.importance_micros == importance_micros
            && existing.evidence_ids == evidence_ids
            && existing.metadata == metadata
        {
            return Ok(AppendOutcome {
                sequence: existing.sequence,
                total_tokens: context.total_tokens,
                duplicate: true,
            });
        }
        return Err(ContextError::DuplicateConflict);
    }

    if message_id.is_empty()
        || message_id.len() > limits.max_context_identifier_bytes
        || role.is_empty()
        || role.len() > limits.max_context_identifier_bytes
        || content.len() > limits.max_message_content_bytes
        || evidence_ids.len() > limits.max_evidence_ids
        || metadata.len() > limits.max_context_metadata_bytes
    {
        return Err(ContextError::TooLarge);
    }
    if evidence_ids
        .iter()
        .any(|evidence| evidence.is_empty() || evidence.len() > limits.max_context_identifier_bytes)
    {
        return Err(ContextError::TooLarge);
    }

    let total_tokens = context
        .total_tokens
        .checked_add(token_count)
        .ok_or(ContextError::TokenOverflow)?;
    let sequence = context.next_sequence.max(1);
    context.messages.push(ContextMessage {
        message_id,
        sequence,
        role,
        content,
        token_count,
        importance_micros,
        evidence_ids,
        metadata,
    });
    context.total_tokens = total_tokens;
    context.next_sequence = sequence.saturating_add(1);
    if context.messages.len() > limits.max_context_messages {
        return Err(ContextError::TooLarge);
    }
    Ok(AppendOutcome {
        sequence,
        total_tokens,
        duplicate: false,
    })
}

pub fn set_summary(
    context: &mut SessionContext,
    summary: ContextSummary,
    limits: ResourceLimits,
) -> Result<SummaryOutcome, ContextError> {
    if summary.summary_id.is_empty()
        || summary.summary_id.len() > limits.max_context_identifier_bytes
        || summary.content.len() > limits.max_message_content_bytes
        || summary.covered_ids.len() > limits.max_evidence_ids
        || summary
            .covered_ids
            .iter()
            .any(|id| id.is_empty() || id.len() > limits.max_context_identifier_bytes)
    {
        return Err(ContextError::TooLarge);
    }
    if context
        .summary
        .as_ref()
        .is_some_and(|current| summary.version <= current.version)
    {
        return Ok(SummaryOutcome::Stale);
    }
    context.summary = Some(summary);
    Ok(SummaryOutcome::Applied)
}

pub fn encode(context: &SessionContext, limits: ResourceLimits) -> Result<Bytes, ContextError> {
    if context.messages.len() > limits.max_context_messages {
        return Err(ContextError::TooLarge);
    }
    let mut output = Vec::new();
    output.extend_from_slice(MAGIC);
    push_u32(&mut output, context.messages.len())?;
    push_u64(&mut output, context.total_tokens);
    push_u64(&mut output, context.next_sequence);
    for message in &context.messages {
        push_bytes(
            &mut output,
            &message.message_id,
            limits.max_context_identifier_bytes,
        )?;
        push_u64(&mut output, message.sequence);
        push_bytes(
            &mut output,
            &message.role,
            limits.max_context_identifier_bytes,
        )?;
        push_bytes(
            &mut output,
            &message.content,
            limits.max_message_content_bytes,
        )?;
        push_u64(&mut output, message.token_count);
        push_u32(&mut output, message.importance_micros as usize)?;
        push_bytes_list(
            &mut output,
            &message.evidence_ids,
            limits.max_evidence_ids,
            limits.max_context_identifier_bytes,
        )?;
        push_bytes(
            &mut output,
            &message.metadata,
            limits.max_context_metadata_bytes,
        )?;
    }
    match &context.summary {
        None => output.push(0),
        Some(summary) => {
            output.push(1);
            push_bytes(
                &mut output,
                &summary.summary_id,
                limits.max_context_identifier_bytes,
            )?;
            push_bytes(
                &mut output,
                &summary.content,
                limits.max_message_content_bytes,
            )?;
            push_u64(&mut output, summary.token_count);
            push_u64(&mut output, summary.version);
            push_bytes_list(
                &mut output,
                &summary.covered_ids,
                limits.max_evidence_ids,
                limits.max_context_identifier_bytes,
            )?;
        }
    }
    if output.len() > limits.max_session_context_bytes {
        return Err(ContextError::TooLarge);
    }
    Ok(Bytes::from(output))
}

pub fn decode(value: &[u8], limits: ResourceLimits) -> Result<SessionContext, ContextError> {
    if value.len() > limits.max_session_context_bytes || value.len() < MAGIC.len() {
        return Err(ContextError::TooLarge);
    }
    let mut cursor = Cursor::new(value);
    if cursor.take(MAGIC.len())? != MAGIC {
        return Err(ContextError::Malformed);
    }
    let message_count = cursor.u32()? as usize;
    if message_count > limits.max_context_messages || message_count > MAX_ENCODED_COUNT {
        return Err(ContextError::TooLarge);
    }
    let total_tokens = cursor.u64()?;
    let next_sequence = cursor.u64()?;
    let mut messages = Vec::with_capacity(message_count);
    for _ in 0..message_count {
        messages.push(ContextMessage {
            message_id: cursor.bytes(limits.max_context_identifier_bytes)?,
            sequence: cursor.u64()?,
            role: cursor.bytes(limits.max_context_identifier_bytes)?,
            content: cursor.bytes(limits.max_message_content_bytes)?,
            token_count: cursor.u64()?,
            importance_micros: cursor.u32()?,
            evidence_ids: cursor
                .bytes_list(limits.max_evidence_ids, limits.max_context_identifier_bytes)?,
            metadata: cursor.bytes(limits.max_context_metadata_bytes)?,
        });
    }
    let summary = match cursor.byte()? {
        0 => None,
        1 => Some(ContextSummary {
            summary_id: cursor.bytes(limits.max_context_identifier_bytes)?,
            content: cursor.bytes(limits.max_message_content_bytes)?,
            token_count: cursor.u64()?,
            version: cursor.u64()?,
            covered_ids: cursor
                .bytes_list(limits.max_evidence_ids, limits.max_context_identifier_bytes)?,
        }),
        _ => return Err(ContextError::Malformed),
    };
    if !cursor.is_empty() {
        return Err(ContextError::Malformed);
    }
    Ok(SessionContext {
        messages,
        total_tokens,
        next_sequence,
        summary,
    })
}

pub fn parse_importance(value: &[u8]) -> Result<u32, ContextError> {
    let value = std::str::from_utf8(value)
        .ok()
        .and_then(|value| value.parse::<f64>().ok())
        .ok_or(ContextError::Malformed)?;
    if !value.is_finite() || !(0.0..=1.0).contains(&value) {
        return Err(ContextError::Malformed);
    }
    Ok((value * f64::from(IMPORTANCE_SCALE)).round() as u32)
}

pub fn parse_id_list(value: &[u8], limits: ResourceLimits) -> Result<Vec<Bytes>, ContextError> {
    if value.is_empty() {
        return Ok(Vec::new());
    }
    let ids = value
        .split(|byte| *byte == b',')
        .map(Bytes::copy_from_slice)
        .collect::<Vec<_>>();
    if ids.len() > limits.max_evidence_ids
        || ids
            .iter()
            .any(|id| id.is_empty() || id.len() > limits.max_context_identifier_bytes)
    {
        return Err(ContextError::TooLarge);
    }
    Ok(ids)
}

pub fn importance_micros(message: &ContextMessage) -> u32 {
    message.importance_micros
}

fn push_u32(output: &mut Vec<u8>, value: usize) -> Result<(), ContextError> {
    let value = u32::try_from(value).map_err(|_| ContextError::TooLarge)?;
    output.extend_from_slice(&value.to_be_bytes());
    Ok(())
}

fn push_u64(output: &mut Vec<u8>, value: u64) {
    output.extend_from_slice(&value.to_be_bytes());
}

fn push_bytes(output: &mut Vec<u8>, value: &[u8], max: usize) -> Result<(), ContextError> {
    if value.len() > max {
        return Err(ContextError::TooLarge);
    }
    push_u32(output, value.len())?;
    output.extend_from_slice(value);
    Ok(())
}

fn push_bytes_list(
    output: &mut Vec<u8>,
    values: &[Bytes],
    max_count: usize,
    max_bytes: usize,
) -> Result<(), ContextError> {
    if values.len() > max_count {
        return Err(ContextError::TooLarge);
    }
    push_u32(output, values.len())?;
    for value in values {
        push_bytes(output, value, max_bytes)?;
    }
    Ok(())
}

struct Cursor<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Cursor<'a> {
    const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn take(&mut self, count: usize) -> Result<&'a [u8], ContextError> {
        let end = self
            .offset
            .checked_add(count)
            .ok_or(ContextError::Malformed)?;
        let value = self
            .bytes
            .get(self.offset..end)
            .ok_or(ContextError::Malformed)?;
        self.offset = end;
        Ok(value)
    }

    fn byte(&mut self) -> Result<u8, ContextError> {
        Ok(*self.take(1)?.first().ok_or(ContextError::Malformed)?)
    }

    fn u32(&mut self) -> Result<u32, ContextError> {
        Ok(u32::from_be_bytes(
            self.take(4)?
                .try_into()
                .map_err(|_| ContextError::Malformed)?,
        ))
    }

    fn u64(&mut self) -> Result<u64, ContextError> {
        Ok(u64::from_be_bytes(
            self.take(8)?
                .try_into()
                .map_err(|_| ContextError::Malformed)?,
        ))
    }

    fn bytes(&mut self, max: usize) -> Result<Bytes, ContextError> {
        let length = self.u32()? as usize;
        if length > max {
            return Err(ContextError::TooLarge);
        }
        Ok(Bytes::copy_from_slice(self.take(length)?))
    }

    fn bytes_list(
        &mut self,
        max_count: usize,
        max_bytes: usize,
    ) -> Result<Vec<Bytes>, ContextError> {
        let count = self.u32()? as usize;
        if count > max_count || count > MAX_ENCODED_COUNT {
            return Err(ContextError::TooLarge);
        }
        (0..count).map(|_| self.bytes(max_bytes)).collect()
    }

    const fn is_empty(&self) -> bool {
        self.offset == self.bytes.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits() -> ResourceLimits {
        ResourceLimits::default()
    }

    #[test]
    fn stable_encoding_round_trips_messages_and_summary() {
        let mut context = SessionContext::default();
        let outcome = append_message(
            &mut context,
            Bytes::from_static(b"m1"),
            Bytes::from_static(b"user"),
            Bytes::from_static(b"hello"),
            3,
            900_000,
            vec![Bytes::from_static(b"e1")],
            Bytes::from_static(b"{}"),
            limits(),
        )
        .unwrap();
        assert_eq!(outcome.sequence, 1);
        set_summary(
            &mut context,
            ContextSummary {
                summary_id: Bytes::from_static(b"s1"),
                content: Bytes::from_static(b"summary"),
                token_count: 2,
                covered_ids: vec![Bytes::from_static(b"m1")],
                version: 1,
            },
            limits(),
        )
        .unwrap();
        let encoded = encode(&context, limits()).unwrap();
        assert_eq!(decode(&encoded, limits()).unwrap(), context);
    }

    #[test]
    fn duplicate_message_is_idempotent_and_conflicts_are_rejected() {
        let mut context = SessionContext::default();
        let args = (
            Bytes::from_static(b"m1"),
            Bytes::from_static(b"user"),
            Bytes::from_static(b"hello"),
        );
        append_message(
            &mut context,
            args.0.clone(),
            args.1.clone(),
            args.2.clone(),
            1,
            0,
            Vec::new(),
            Bytes::new(),
            limits(),
        )
        .unwrap();
        assert!(
            append_message(
                &mut context,
                args.0.clone(),
                args.1.clone(),
                args.2.clone(),
                1,
                0,
                Vec::new(),
                Bytes::new(),
                limits(),
            )
            .unwrap()
            .duplicate
        );
        assert_eq!(
            append_message(
                &mut context,
                args.0,
                args.1,
                Bytes::from_static(b"different"),
                1,
                0,
                Vec::new(),
                Bytes::new(),
                limits(),
            ),
            Err(ContextError::DuplicateConflict)
        );
    }

    #[test]
    fn summary_versions_are_monotonic() {
        let mut context = SessionContext::default();
        let summary = |version| ContextSummary {
            summary_id: Bytes::from_static(b"s"),
            content: Bytes::from_static(b"summary"),
            token_count: 1,
            covered_ids: Vec::new(),
            version,
        };
        assert_eq!(
            set_summary(&mut context, summary(2), limits()).unwrap(),
            SummaryOutcome::Applied
        );
        assert_eq!(
            set_summary(&mut context, summary(1), limits()).unwrap(),
            SummaryOutcome::Stale
        );
        assert_eq!(context.summary.as_ref().unwrap().version, 2);
    }
}
