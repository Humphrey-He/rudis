use thiserror::Error;

/// The prefix used by structured Rudis AI namespace keys.
pub const NAMESPACE_PREFIX: &[u8] = b"ai";
/// The reserved prefix used by Rudis-owned system keys.
pub const SYSTEM_PREFIX: &[u8] = b"__ai__";
/// Number of fields after the `ai` prefix in a standard namespace key.
pub const NAMESPACE_FIELD_COUNT: usize = 7;
/// Maximum length of one namespace field in bytes.
pub const MAX_FIELD_LENGTH: usize = 64;
/// Maximum length of a structured or system key in bytes.
pub const MAX_KEY_LENGTH: usize = 512;
/// Maximum number of arguments accepted by one extension command request.
pub const DEFAULT_MAX_EXTENSION_ARGUMENTS: usize = 128;
/// Maximum size of one extension command argument in bytes.
pub const DEFAULT_MAX_EXTENSION_ARGUMENT_BYTES: usize = 512 * 1024;
/// Maximum aggregate byte size of one extension command request.
pub const DEFAULT_MAX_EXTENSION_REQUEST_BYTES: usize = 1024 * 1024;
/// Maximum payload size reserved for a future write extension.
pub const DEFAULT_MAX_EXTENSION_WRITE_BYTES: usize = 1024 * 1024;
/// Maximum message content size for the R2 Context primitives.
pub const DEFAULT_MAX_MESSAGE_CONTENT_BYTES: usize = 64 * 1024;
/// Maximum encoded context size for one session.
pub const DEFAULT_MAX_SESSION_CONTEXT_BYTES: usize = 2 * 1024 * 1024;
/// Maximum number of messages retained in one session context.
pub const DEFAULT_MAX_CONTEXT_MESSAGES: usize = 4_096;
/// Maximum number of evidence identifiers on one message or summary.
pub const DEFAULT_MAX_EVIDENCE_IDS: usize = 64;
/// Maximum size of one Context identifier.
pub const DEFAULT_MAX_CONTEXT_IDENTIFIER_BYTES: usize = 256;
/// Maximum opaque metadata size on one Context message.
pub const DEFAULT_MAX_CONTEXT_METADATA_BYTES: usize = 64 * 1024;
/// Maximum token budget accepted by one Session Window read.
pub const DEFAULT_MAX_CONTEXT_WINDOW_TOKENS: u64 = 1_000_000;

/// Resource limits shared by Namespace validation and extension commands.
///
/// Ordinary Redis-compatible commands continue to use their existing argument
/// semantics. These limits are applied to Rudis extension commands only.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ResourceLimits {
    pub max_namespace_key_bytes: usize,
    pub max_namespace_field_bytes: usize,
    pub max_extension_arguments: usize,
    pub max_extension_argument_bytes: usize,
    pub max_extension_request_bytes: usize,
    pub max_extension_write_bytes: usize,
    pub max_message_content_bytes: usize,
    pub max_session_context_bytes: usize,
    pub max_context_messages: usize,
    pub max_evidence_ids: usize,
    pub max_context_identifier_bytes: usize,
    pub max_context_metadata_bytes: usize,
    pub max_context_window_tokens: u64,
}

impl Default for ResourceLimits {
    fn default() -> Self {
        Self {
            max_namespace_key_bytes: MAX_KEY_LENGTH,
            max_namespace_field_bytes: MAX_FIELD_LENGTH,
            max_extension_arguments: DEFAULT_MAX_EXTENSION_ARGUMENTS,
            max_extension_argument_bytes: DEFAULT_MAX_EXTENSION_ARGUMENT_BYTES,
            max_extension_request_bytes: DEFAULT_MAX_EXTENSION_REQUEST_BYTES,
            max_extension_write_bytes: DEFAULT_MAX_EXTENSION_WRITE_BYTES,
            max_message_content_bytes: DEFAULT_MAX_MESSAGE_CONTENT_BYTES,
            max_session_context_bytes: DEFAULT_MAX_SESSION_CONTEXT_BYTES,
            max_context_messages: DEFAULT_MAX_CONTEXT_MESSAGES,
            max_evidence_ids: DEFAULT_MAX_EVIDENCE_IDS,
            max_context_identifier_bytes: DEFAULT_MAX_CONTEXT_IDENTIFIER_BYTES,
            max_context_metadata_bytes: DEFAULT_MAX_CONTEXT_METADATA_BYTES,
            max_context_window_tokens: DEFAULT_MAX_CONTEXT_WINDOW_TOKENS,
        }
    }
}

/// Errors returned while validating a structured or reserved key.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Error)]
pub enum NamespaceError {
    #[error("namespace key is empty")]
    EmptyKey,
    #[error("namespace key exceeds the maximum length of {limit} bytes")]
    KeyTooLong { limit: usize },
    #[error("namespace key must contain exactly {expected} fields after the prefix, got {actual}")]
    InvalidFieldCount { expected: usize, actual: usize },
    #[error("namespace field {field} is empty")]
    EmptyField { field: usize },
    #[error("namespace field {field} exceeds the maximum length of {limit} bytes")]
    FieldTooLong { field: usize, limit: usize },
    #[error("namespace field {field} contains invalid byte 0x{byte:02x}")]
    InvalidFieldByte { field: usize, byte: u8 },
    #[error("namespace key must start with the `ai:` prefix")]
    InvalidNamespacePrefix,
    #[error("reserved system key is malformed")]
    MalformedSystemKey,
}

/// A validated `ai:tenant:application:agent:actor:session:resource:version` key.
///
/// Every field borrows from the original key. Parsing never allocates or copies
/// key bytes, so the value can be passed through the command hot path safely.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ValidatedKey<'a> {
    key: &'a [u8],
    tenant: &'a [u8],
    application: &'a [u8],
    agent: &'a [u8],
    actor: &'a [u8],
    session: &'a [u8],
    resource: &'a [u8],
    version: &'a [u8],
}

impl<'a> ValidatedKey<'a> {
    /// Returns the complete validated key.
    pub const fn as_bytes(self) -> &'a [u8] {
        self.key
    }

    /// Returns the tenant field.
    pub const fn tenant(self) -> &'a [u8] {
        self.tenant
    }

    /// Returns the application field.
    pub const fn application(self) -> &'a [u8] {
        self.application
    }

    /// Returns the agent field.
    pub const fn agent(self) -> &'a [u8] {
        self.agent
    }

    /// Returns the actor field.
    pub const fn actor(self) -> &'a [u8] {
        self.actor
    }

    /// Returns the session field.
    pub const fn session(self) -> &'a [u8] {
        self.session
    }

    /// Returns the resource field.
    pub const fn resource(self) -> &'a [u8] {
        self.resource
    }

    /// Returns the version field.
    pub const fn version(self) -> &'a [u8] {
        self.version
    }

    /// Returns all namespace fields in their canonical order.
    pub const fn fields(self) -> [&'a [u8]; NAMESPACE_FIELD_COUNT] {
        [
            self.tenant,
            self.application,
            self.agent,
            self.actor,
            self.session,
            self.resource,
            self.version,
        ]
    }
}

/// The ownership class of a key presented to a command.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyScope<'a> {
    /// A validated standard `ai:` namespace key.
    Namespace(ValidatedKey<'a>),
    /// A Rudis-owned `__ai__` system key.
    System(&'a [u8]),
    /// An ordinary key handled by the existing Redis-compatible keyspace.
    Plain(&'a [u8]),
}

impl<'a> KeyScope<'a> {
    /// Returns the complete key represented by this scope.
    pub const fn as_bytes(self) -> &'a [u8] {
        match self {
            Self::Namespace(key) => key.as_bytes(),
            Self::System(key) | Self::Plain(key) => key,
        }
    }

    /// Returns true when the key belongs to the reserved Rudis system space.
    pub const fn is_system(self) -> bool {
        matches!(self, Self::System(_))
    }

    /// Returns true when the key uses the structured `ai:` namespace format.
    pub const fn is_namespace(self) -> bool {
        matches!(self, Self::Namespace(_))
    }
}

/// Parses and validates a standard `ai:` namespace key.
pub fn parse_namespace(key: &[u8]) -> Result<ValidatedKey<'_>, NamespaceError> {
    parse_namespace_with_limits(key, ResourceLimits::default())
}

/// Parses a namespace key using explicit resource limits.
pub fn parse_namespace_with_limits(
    key: &[u8],
    limits: ResourceLimits,
) -> Result<ValidatedKey<'_>, NamespaceError> {
    validate_key_length(key, limits.max_namespace_key_bytes)?;

    let mut parts = key.split(|byte| *byte == b':');
    let prefix = parts.next().unwrap_or_default();
    if prefix != NAMESPACE_PREFIX {
        return Err(NamespaceError::InvalidNamespacePrefix);
    }

    let actual = key
        .iter()
        .filter(|byte| **byte == b':')
        .count()
        .saturating_add(1);
    let expected = NAMESPACE_FIELD_COUNT.saturating_add(1);
    if actual != expected {
        return Err(NamespaceError::InvalidFieldCount {
            expected: NAMESPACE_FIELD_COUNT,
            actual: actual.saturating_sub(1),
        });
    }

    let mut fields = [&[][..]; NAMESPACE_FIELD_COUNT];
    for (index, field) in fields.iter_mut().enumerate() {
        let value = parts.next().unwrap_or_default();
        validate_field(index, value, limits.max_namespace_field_bytes)?;
        *field = value;
    }

    Ok(ValidatedKey {
        key,
        tenant: fields[0],
        application: fields[1],
        agent: fields[2],
        actor: fields[3],
        session: fields[4],
        resource: fields[5],
        version: fields[6],
    })
}

/// Classifies a key without changing the behavior of ordinary Redis keys.
///
/// Keys beginning with `ai:` are required to pass the standard namespace
/// format. Keys beginning with `__ai__` are reserved for Rudis system use.
/// Other keys remain plain keys and are returned without field validation.
pub fn classify_key(key: &[u8]) -> Result<KeyScope<'_>, NamespaceError> {
    classify_key_with_limits(key, ResourceLimits::default())
}

/// Classifies a key using explicit Namespace resource limits.
pub fn classify_key_with_limits(
    key: &[u8],
    limits: ResourceLimits,
) -> Result<KeyScope<'_>, NamespaceError> {
    if key.is_empty() {
        return Err(NamespaceError::EmptyKey);
    }

    if key == SYSTEM_PREFIX {
        return Ok(KeyScope::System(key));
    }

    if key.starts_with(b"__ai__") {
        validate_system_key(key, limits)?;
        return Ok(KeyScope::System(key));
    }

    if key.starts_with(b"ai:") {
        return parse_namespace_with_limits(key, limits).map(KeyScope::Namespace);
    }

    Ok(KeyScope::Plain(key))
}

/// Returns whether a key is in the reserved Rudis system namespace.
pub fn is_system_key(key: &[u8]) -> bool {
    key.starts_with(SYSTEM_PREFIX)
}

fn validate_key_length(key: &[u8], max_key_bytes: usize) -> Result<(), NamespaceError> {
    if key.is_empty() {
        return Err(NamespaceError::EmptyKey);
    }
    if key.len() > max_key_bytes {
        return Err(NamespaceError::KeyTooLong {
            limit: max_key_bytes,
        });
    }
    Ok(())
}

fn validate_system_key(key: &[u8], limits: ResourceLimits) -> Result<(), NamespaceError> {
    validate_key_length(key, limits.max_namespace_key_bytes).map_err(|error| match error {
        NamespaceError::EmptyKey | NamespaceError::KeyTooLong { .. } => error,
        _ => NamespaceError::MalformedSystemKey,
    })?;

    let Some(suffix) = key.strip_prefix(b"__ai__:") else {
        return Err(NamespaceError::MalformedSystemKey);
    };
    if suffix.is_empty() {
        return Err(NamespaceError::MalformedSystemKey);
    }

    for (index, field) in suffix.split(|byte| *byte == b':').enumerate() {
        validate_field(index, field, limits.max_namespace_field_bytes)
            .map_err(|_| NamespaceError::MalformedSystemKey)?;
    }
    Ok(())
}

fn validate_field(
    index: usize,
    field: &[u8],
    max_field_bytes: usize,
) -> Result<(), NamespaceError> {
    if field.is_empty() {
        return Err(NamespaceError::EmptyField { field: index });
    }
    if field.len() > max_field_bytes {
        return Err(NamespaceError::FieldTooLong {
            field: index,
            limit: max_field_bytes,
        });
    }
    for byte in field {
        if !is_valid_field_byte(*byte) {
            return Err(NamespaceError::InvalidFieldByte {
                field: index,
                byte: *byte,
            });
        }
    }
    Ok(())
}

fn is_valid_field_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_standard_namespace_without_copying_fields() {
        let key = b"ai:tenant:application:agent:actor:session:resource:v1";
        let parsed = parse_namespace(key).unwrap();

        assert_eq!(parsed.as_bytes(), key);
        assert_eq!(parsed.tenant(), b"tenant");
        assert_eq!(parsed.application(), b"application");
        assert_eq!(parsed.agent(), b"agent");
        assert_eq!(parsed.actor(), b"actor");
        assert_eq!(parsed.session(), b"session");
        assert_eq!(parsed.resource(), b"resource");
        assert_eq!(parsed.version(), b"v1");
        assert!(std::ptr::eq(parsed.tenant().as_ptr(), key[3..].as_ptr()));
    }

    #[test]
    fn rejects_wrong_prefix_and_field_count() {
        assert_eq!(
            parse_namespace(b"ctx:tenant:application:agent:actor:session:resource:v1"),
            Err(NamespaceError::InvalidNamespacePrefix)
        );
        assert_eq!(
            parse_namespace(b"ai:tenant:application"),
            Err(NamespaceError::InvalidFieldCount {
                expected: NAMESPACE_FIELD_COUNT,
                actual: 2,
            })
        );
    }

    #[test]
    fn rejects_empty_long_and_invalid_fields() {
        assert_eq!(
            parse_namespace(b"ai:tenant::agent:actor:session:resource:v1"),
            Err(NamespaceError::EmptyField { field: 1 })
        );
        assert_eq!(
            parse_namespace(b"ai:tenant:application:agent:actor:session:resource:v 1"),
            Err(NamespaceError::InvalidFieldByte {
                field: 6,
                byte: b' ',
            })
        );

        let long_field = "a".repeat(MAX_FIELD_LENGTH + 1);
        let key = format!("ai:{long_field}:application:agent:actor:session:resource:v1");
        assert_eq!(
            parse_namespace(key.as_bytes()),
            Err(NamespaceError::FieldTooLong {
                field: 0,
                limit: MAX_FIELD_LENGTH,
            })
        );
    }

    #[test]
    fn classifies_namespace_system_and_plain_keys() {
        let namespace = classify_key(b"ai:t:a:g:r:s:x:v1").unwrap();
        assert!(namespace.is_namespace());
        assert!(!namespace.is_system());

        let system = classify_key(b"__ai__:run:run-1").unwrap();
        assert!(system.is_system());
        assert_eq!(system.as_bytes(), b"__ai__:run:run-1");
        assert!(is_system_key(b"__ai__"));
        assert!(is_system_key(b"__ai__:lease:resource"));

        let plain = classify_key(b"user:free-form key").unwrap();
        assert_eq!(plain, KeyScope::Plain(b"user:free-form key"));
        assert!(!plain.is_namespace());
        assert!(!plain.is_system());
    }

    #[test]
    fn rejects_malformed_system_keys_and_long_keys() {
        assert_eq!(
            classify_key(b"__ai__:"),
            Err(NamespaceError::MalformedSystemKey)
        );
        assert_eq!(
            classify_key(b"__ai__:run:run 1"),
            Err(NamespaceError::MalformedSystemKey)
        );

        let long_key = vec![b'a'; MAX_KEY_LENGTH + 1];
        assert_eq!(
            parse_namespace(&long_key),
            Err(NamespaceError::KeyTooLong {
                limit: MAX_KEY_LENGTH
            })
        );
        assert!(is_system_key(b"__ai__malformed"));
    }

    #[test]
    fn applies_explicit_namespace_resource_limits() {
        let limits = ResourceLimits {
            max_namespace_key_bytes: 24,
            max_namespace_field_bytes: 3,
            ..ResourceLimits::default()
        };
        assert_eq!(
            parse_namespace_with_limits(b"ai:ten:app:agt:act:sess:res:v1", limits),
            Err(NamespaceError::KeyTooLong { limit: 24 })
        );
        let field_limits = ResourceLimits {
            max_namespace_field_bytes: 3,
            ..ResourceLimits::default()
        };
        assert_eq!(
            classify_key_with_limits(b"ai:tenant:app:agt:act:sess:res:v1", field_limits),
            Err(NamespaceError::FieldTooLong { field: 0, limit: 3 })
        );
    }
}
