use crate::context::{
    append_message, context_internal_key, decode as decode_context, decode_idempotency,
    decode_lease, decode_lease_sequence, decode_run_state, encode as encode_context,
    encode_idempotency, encode_lease, encode_lease_sequence, encode_run_state,
    idempotency_internal_key, lease_internal_key, lease_sequence_internal_key, parse_id_list,
    parse_importance, run_internal_key, set_summary, ContextError, ContextMessage, ContextSummary,
    IdempotencyError, IdempotencyValue, LeaseError, LeaseValue, RunStateError, RunStateValue,
    SessionContext, SummaryOutcome,
};
use crate::metrics::MetricsRegistry;
use crate::namespace::{classify_key_with_limits, is_system_key, ResourceLimits};
use crate::persistence::{AofRecoveryStatus, AofRewriteStatus, AofWriterHandle};
use crate::protocol::Frame;
use crate::replication::{LogPosition, ReplicationLog, ReplicationLogEntry};
use crate::storage::{
    ExpirationError, IncrementError, SetCondition, SetIfEqualError, ShardedDb, StorageError,
    StreamAddId, StreamBound, StreamEntry, StreamId, StreamSubscription, StreamTrim, ZAddOptions,
};
use crate::{CommandExecution, CommandExecutor};
use bytes::{Bytes, BytesMut};
use parking_lot::{Mutex, RwLock};
use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, OwnedMutexGuard};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CostClass {
    Low,
    Medium,
    High,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommandKeyScope {
    None,
    /// The command argument at this index must be a valid `ai:` key.
    NamespaceKey(usize),
    /// The command argument at this index must be a reserved `__ai__` key.
    SystemKey(usize),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommandMeta {
    pub name: &'static str,
    pub read_only: bool,
    pub atomic: bool,
    pub min_args: usize,
    pub max_args: usize,
    pub timeout_ms: u64,
    pub cost_class: CostClass,
    pub key_scope: CommandKeyScope,
}

const BUILTIN_COMMAND_METADATA: &[CommandMeta] = &[
    CommandMeta {
        name: "PING",
        read_only: true,
        atomic: false,
        min_args: 0,
        max_args: 1,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "QUIT",
        read_only: true,
        atomic: false,
        min_args: 0,
        max_args: 0,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "SELECT",
        read_only: true,
        atomic: false,
        min_args: 1,
        max_args: 1,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "CLIENT",
        read_only: true,
        atomic: false,
        min_args: 1,
        max_args: 3,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "ECHO",
        read_only: true,
        atomic: false,
        min_args: 1,
        max_args: 1,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "GET",
        read_only: true,
        atomic: false,
        min_args: 1,
        max_args: 1,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "SET",
        read_only: false,
        atomic: true,
        min_args: 2,
        max_args: 6,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "DELIFEQ",
        read_only: false,
        atomic: true,
        min_args: 2,
        max_args: 2,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "SETIFEQ",
        read_only: false,
        atomic: true,
        min_args: 3,
        max_args: 5,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "HSET",
        read_only: false,
        atomic: true,
        min_args: 3,
        max_args: usize::MAX,
        timeout_ms: 0,
        cost_class: CostClass::Medium,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "HGET",
        read_only: true,
        atomic: false,
        min_args: 2,
        max_args: 2,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "HDEL",
        read_only: false,
        atomic: true,
        min_args: 2,
        max_args: usize::MAX,
        timeout_ms: 0,
        cost_class: CostClass::Medium,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "HGETALL",
        read_only: true,
        atomic: false,
        min_args: 1,
        max_args: 1,
        timeout_ms: 0,
        cost_class: CostClass::Medium,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "LPUSH",
        read_only: false,
        atomic: true,
        min_args: 2,
        max_args: usize::MAX,
        timeout_ms: 0,
        cost_class: CostClass::Medium,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "RPUSH",
        read_only: false,
        atomic: true,
        min_args: 2,
        max_args: usize::MAX,
        timeout_ms: 0,
        cost_class: CostClass::Medium,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "LPOP",
        read_only: false,
        atomic: true,
        min_args: 1,
        max_args: 1,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "RPOP",
        read_only: false,
        atomic: true,
        min_args: 1,
        max_args: 1,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "LRANGE",
        read_only: true,
        atomic: false,
        min_args: 3,
        max_args: 3,
        timeout_ms: 0,
        cost_class: CostClass::Medium,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "SADD",
        read_only: false,
        atomic: true,
        min_args: 2,
        max_args: usize::MAX,
        timeout_ms: 0,
        cost_class: CostClass::Medium,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "SREM",
        read_only: false,
        atomic: true,
        min_args: 2,
        max_args: usize::MAX,
        timeout_ms: 0,
        cost_class: CostClass::Medium,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "SMEMBERS",
        read_only: true,
        atomic: false,
        min_args: 1,
        max_args: 1,
        timeout_ms: 0,
        cost_class: CostClass::Medium,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "SISMEMBER",
        read_only: true,
        atomic: false,
        min_args: 2,
        max_args: 2,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "ZADD",
        read_only: false,
        atomic: true,
        min_args: 3,
        max_args: usize::MAX,
        timeout_ms: 0,
        cost_class: CostClass::Medium,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "ZREM",
        read_only: false,
        atomic: true,
        min_args: 2,
        max_args: usize::MAX,
        timeout_ms: 0,
        cost_class: CostClass::Medium,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "ZSCORE",
        read_only: true,
        atomic: false,
        min_args: 2,
        max_args: 2,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "ZRANK",
        read_only: true,
        atomic: false,
        min_args: 2,
        max_args: 2,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "ZRANGE",
        read_only: true,
        atomic: false,
        min_args: 3,
        max_args: 4,
        timeout_ms: 0,
        cost_class: CostClass::Medium,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "ZRANGEBYSCORE",
        read_only: true,
        atomic: false,
        min_args: 3,
        max_args: usize::MAX,
        timeout_ms: 0,
        cost_class: CostClass::Medium,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "ZREMRANGEBYSCORE",
        read_only: false,
        atomic: true,
        min_args: 3,
        max_args: 3,
        timeout_ms: 0,
        cost_class: CostClass::Medium,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "ZCARD",
        read_only: true,
        atomic: false,
        min_args: 1,
        max_args: 1,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "XADD",
        read_only: false,
        atomic: true,
        min_args: 4,
        max_args: usize::MAX,
        timeout_ms: 0,
        cost_class: CostClass::Medium,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "XLEN",
        read_only: true,
        atomic: false,
        min_args: 1,
        max_args: 1,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "XRANGE",
        read_only: true,
        atomic: false,
        min_args: 3,
        max_args: 5,
        timeout_ms: 0,
        cost_class: CostClass::Medium,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "XREAD",
        read_only: true,
        atomic: false,
        min_args: 3,
        max_args: usize::MAX,
        timeout_ms: 0,
        cost_class: CostClass::High,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "DEL",
        read_only: false,
        atomic: true,
        min_args: 1,
        max_args: usize::MAX,
        timeout_ms: 0,
        cost_class: CostClass::Medium,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "EXISTS",
        read_only: true,
        atomic: false,
        min_args: 1,
        max_args: usize::MAX,
        timeout_ms: 0,
        cost_class: CostClass::Medium,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "EXPIRE",
        read_only: false,
        atomic: true,
        min_args: 2,
        max_args: 2,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "PEXPIREAT",
        read_only: false,
        atomic: true,
        min_args: 2,
        max_args: 2,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "TTL",
        read_only: true,
        atomic: false,
        min_args: 1,
        max_args: 1,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "PTTL",
        read_only: true,
        atomic: false,
        min_args: 1,
        max_args: 1,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "INCR",
        read_only: false,
        atomic: true,
        min_args: 1,
        max_args: 1,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "DECR",
        read_only: false,
        atomic: true,
        min_args: 1,
        max_args: 1,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "INCRBY",
        read_only: false,
        atomic: true,
        min_args: 2,
        max_args: 2,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "TYPE",
        read_only: true,
        atomic: false,
        min_args: 1,
        max_args: 1,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "MGET",
        read_only: true,
        atomic: false,
        min_args: 1,
        max_args: usize::MAX,
        timeout_ms: 0,
        cost_class: CostClass::Medium,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "MSET",
        read_only: false,
        atomic: true,
        min_args: 2,
        max_args: usize::MAX,
        timeout_ms: 0,
        cost_class: CostClass::Medium,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "INFO",
        read_only: true,
        atomic: false,
        min_args: 0,
        max_args: 1,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "BGREWRITEAOF",
        read_only: false,
        atomic: false,
        min_args: 0,
        max_args: 0,
        timeout_ms: 0,
        cost_class: CostClass::High,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "PEXPIRE",
        read_only: false,
        atomic: true,
        min_args: 2,
        max_args: 2,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "PERSIST",
        read_only: false,
        atomic: true,
        min_args: 1,
        max_args: 1,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "KEYS",
        read_only: true,
        atomic: false,
        min_args: 1,
        max_args: 1,
        timeout_ms: 0,
        cost_class: CostClass::High,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "SCAN",
        read_only: true,
        atomic: false,
        min_args: 1,
        max_args: 7,
        timeout_ms: 0,
        cost_class: CostClass::High,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "AI.MSG.ADD",
        read_only: false,
        atomic: true,
        min_args: 7,
        max_args: 10,
        timeout_ms: 0,
        cost_class: CostClass::Medium,
        key_scope: CommandKeyScope::NamespaceKey(1),
    },
    CommandMeta {
        name: "AI.MSG.WINDOW",
        read_only: true,
        atomic: false,
        min_args: 3,
        max_args: 3,
        timeout_ms: 0,
        cost_class: CostClass::High,
        key_scope: CommandKeyScope::NamespaceKey(1),
    },
    CommandMeta {
        name: "AI.SUMMARY.SET",
        read_only: false,
        atomic: true,
        min_args: 7,
        max_args: 8,
        timeout_ms: 0,
        cost_class: CostClass::Medium,
        key_scope: CommandKeyScope::NamespaceKey(1),
    },
    CommandMeta {
        name: "AI.CONTEXT.RESTORE",
        read_only: false,
        atomic: true,
        min_args: 2,
        max_args: 4,
        timeout_ms: 0,
        cost_class: CostClass::High,
        key_scope: CommandKeyScope::SystemKey(1),
    },
    CommandMeta {
        name: "AI.LEASE.ACQUIRE",
        read_only: false,
        atomic: true,
        min_args: 3,
        max_args: 4,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::NamespaceKey(1),
    },
    CommandMeta {
        name: "AI.LEASE.RENEW",
        read_only: false,
        atomic: true,
        min_args: 4,
        max_args: 5,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::NamespaceKey(1),
    },
    CommandMeta {
        name: "AI.LEASE.RELEASE",
        read_only: false,
        atomic: true,
        min_args: 3,
        max_args: 3,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::NamespaceKey(1),
    },
    CommandMeta {
        name: "AI.LEASE.RESTORE",
        read_only: false,
        atomic: true,
        min_args: 2,
        max_args: 4,
        timeout_ms: 0,
        cost_class: CostClass::High,
        key_scope: CommandKeyScope::SystemKey(1),
    },
    CommandMeta {
        name: "AI.IDEMPOTENCY.START",
        read_only: false,
        atomic: true,
        min_args: 3,
        max_args: 4,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "AI.IDEMPOTENCY.COMPLETE",
        read_only: false,
        atomic: true,
        min_args: 2,
        max_args: 4,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "AI.IDEMPOTENCY.GET",
        read_only: true,
        atomic: false,
        min_args: 1,
        max_args: 1,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "AI.IDEMPOTENCY.RESTORE",
        read_only: false,
        atomic: true,
        min_args: 2,
        max_args: 4,
        timeout_ms: 0,
        cost_class: CostClass::High,
        key_scope: CommandKeyScope::SystemKey(1),
    },
    CommandMeta {
        name: "AI.RUN.START",
        read_only: false,
        atomic: true,
        min_args: 3,
        max_args: 4,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "AI.RUN.STATE",
        read_only: false,
        atomic: true,
        min_args: 3,
        max_args: 3,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "AI.RUN.CANCEL",
        read_only: false,
        atomic: true,
        min_args: 2,
        max_args: 2,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "AI.RUN.GET",
        read_only: true,
        atomic: false,
        min_args: 1,
        max_args: 1,
        timeout_ms: 0,
        cost_class: CostClass::Low,
        key_scope: CommandKeyScope::None,
    },
    CommandMeta {
        name: "AI.RUN.RESTORE",
        read_only: false,
        atomic: true,
        min_args: 2,
        max_args: 4,
        timeout_ms: 0,
        cost_class: CostClass::High,
        key_scope: CommandKeyScope::SystemKey(1),
    },
];

pub fn built_in_command_metadata() -> &'static [CommandMeta] {
    BUILTIN_COMMAND_METADATA
}

pub trait ExtensionCommand: Send + Sync {
    fn metadata(&self) -> &CommandMeta;
    fn execute(&self, arguments: &[Frame]) -> Frame;
}

#[derive(Debug, PartialEq, Eq)]
pub enum CommandRegistryError {
    InvalidName,
    BuiltinName,
    DuplicateName,
    InvalidArity,
    WriteCommandRequiresPersistenceContract,
}

impl fmt::Display for CommandRegistryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::InvalidName => "invalid command name",
            Self::BuiltinName => "command name is reserved by a built-in command",
            Self::DuplicateName => "command name is already registered",
            Self::InvalidArity => "invalid command arity",
            Self::WriteCommandRequiresPersistenceContract => {
                "write extension requires an AOF persistence contract"
            }
        };
        formatter.write_str(message)
    }
}

impl std::error::Error for CommandRegistryError {}

pub struct CommandRegistry {
    extensions: RwLock<HashMap<Vec<u8>, Arc<dyn ExtensionCommand>>>,
    limits: ResourceLimits,
}

impl Default for CommandRegistry {
    fn default() -> Self {
        Self::with_limits(ResourceLimits::default())
    }
}

impl CommandRegistry {
    pub fn with_limits(limits: ResourceLimits) -> Self {
        Self {
            extensions: RwLock::new(HashMap::new()),
            limits,
        }
    }

    pub const fn resource_limits(&self) -> ResourceLimits {
        self.limits
    }

    pub fn register(&self, command: Arc<dyn ExtensionCommand>) -> Result<(), CommandRegistryError> {
        let metadata = command.metadata();
        let name =
            normalize_extension_name(metadata.name).ok_or(CommandRegistryError::InvalidName)?;
        if metadata.min_args > metadata.max_args {
            return Err(CommandRegistryError::InvalidArity);
        }
        if !metadata.read_only {
            return Err(CommandRegistryError::WriteCommandRequiresPersistenceContract);
        }
        if is_builtin_name(&name) {
            return Err(CommandRegistryError::BuiltinName);
        }
        let mut extensions = self.extensions.write();
        if extensions.contains_key(&name) {
            return Err(CommandRegistryError::DuplicateName);
        }
        extensions.insert(name, command);
        Ok(())
    }

    pub fn metadata(&self, command: &[u8]) -> Option<CommandMeta> {
        let name = normalize_command_bytes(command)?;
        built_in_command_metadata()
            .iter()
            .find(|metadata| metadata.name.as_bytes() == name.as_slice())
            .copied()
            .or_else(|| {
                self.extensions
                    .read()
                    .get(&name)
                    .map(|command| *command.metadata())
            })
    }

    fn execute(&self, command: &[u8], arguments: &[Frame]) -> Option<Frame> {
        let name = normalize_command_bytes(command)?;
        let extension = self.extensions.read().get(&name).cloned()?;
        let metadata = extension.metadata();
        let argument_count = arguments.len().saturating_sub(1);
        if argument_count < metadata.min_args || argument_count > metadata.max_args {
            return Some(error(&format!(
                "ERR wrong number of arguments for '{}' command",
                metadata.name.to_ascii_lowercase()
            )));
        }
        if let Err(response) = validate_extension_request(metadata, arguments, self.limits) {
            return Some(response);
        }
        Some(extension.execute(arguments))
    }
}

fn normalize_extension_name(name: &str) -> Option<Vec<u8>> {
    if name.is_empty() || !name.is_ascii() {
        return None;
    }
    let bytes = name.as_bytes();
    if bytes.iter().any(|byte| {
        !byte.is_ascii_uppercase()
            && !byte.is_ascii_lowercase()
            && !byte.is_ascii_digit()
            && *byte != b'.'
            && *byte != b'-'
            && *byte != b'_'
    }) {
        return None;
    }
    Some(bytes.iter().map(|byte| byte.to_ascii_uppercase()).collect())
}

fn normalize_command_bytes(command: &[u8]) -> Option<Vec<u8>> {
    command.iter().all(|byte| byte.is_ascii()).then(|| {
        command
            .iter()
            .map(|byte| byte.to_ascii_uppercase())
            .collect()
    })
}

fn validate_builtin_reserved_keys(command: &[u8], arguments: &[Frame]) -> Result<(), Frame> {
    let check = |index: usize| -> Result<(), Frame> {
        let Some(key) = arguments.get(index).and_then(frame_bytes) else {
            return Ok(());
        };
        if is_system_key(key) {
            return Err(error("ERR reserved Rudis system key"));
        }
        Ok(())
    };

    if matches_ignore_ascii_case(
        command,
        &[
            b"GET",
            b"SET",
            b"DELIFEQ",
            b"SETIFEQ",
            b"HSET",
            b"HGET",
            b"HDEL",
            b"HGETALL",
            b"LPUSH",
            b"RPUSH",
            b"LPOP",
            b"RPOP",
            b"LRANGE",
            b"SADD",
            b"SREM",
            b"SMEMBERS",
            b"SISMEMBER",
            b"ZADD",
            b"ZREM",
            b"ZSCORE",
            b"ZRANK",
            b"ZRANGE",
            b"ZRANGEBYSCORE",
            b"ZREMRANGEBYSCORE",
            b"ZCARD",
            b"XADD",
            b"XLEN",
            b"XRANGE",
            b"EXPIRE",
            b"PEXPIREAT",
            b"TTL",
            b"PTTL",
            b"INCR",
            b"DECR",
            b"INCRBY",
            b"TYPE",
            b"PEXPIRE",
            b"PERSIST",
        ],
    ) {
        check(1)?;
    } else if command.eq_ignore_ascii_case(b"MGET")
        || command.eq_ignore_ascii_case(b"DEL")
        || command.eq_ignore_ascii_case(b"EXISTS")
    {
        for index in 1..arguments.len() {
            check(index)?;
        }
    } else if command.eq_ignore_ascii_case(b"MSET") {
        for index in (1..arguments.len()).step_by(2) {
            check(index)?;
        }
    } else if command.eq_ignore_ascii_case(b"XREAD") {
        let Some(streams_index) = arguments.iter().position(|argument| {
            frame_bytes(argument).is_some_and(|value| value.eq_ignore_ascii_case(b"STREAMS"))
        }) else {
            return Ok(());
        };
        let remaining = arguments.len().saturating_sub(streams_index + 1);
        let key_count = remaining / 2;
        for index in (streams_index + 1)..=(streams_index + key_count) {
            check(index)?;
        }
    }
    Ok(())
}

fn matches_ignore_ascii_case(value: &[u8], choices: &[&[u8]]) -> bool {
    choices
        .iter()
        .any(|choice| value.eq_ignore_ascii_case(choice))
}

fn is_builtin_name(command: &[u8]) -> bool {
    built_in_command_metadata()
        .iter()
        .any(|metadata| metadata.name.as_bytes() == command)
}

fn validate_extension_request(
    metadata: &CommandMeta,
    arguments: &[Frame],
    limits: ResourceLimits,
) -> Result<(), Frame> {
    let argument_count = arguments.len().saturating_sub(1);
    if argument_count > limits.max_extension_arguments {
        return Err(error(
            "ERR extension request exceeds maximum argument count",
        ));
    }

    let mut request_bytes = 0usize;
    let mut write_bytes = 0usize;
    for argument in arguments.iter().skip(1) {
        let Some(bytes) = frame_bytes(argument) else {
            continue;
        };
        if bytes.len() > limits.max_extension_argument_bytes {
            return Err(error("ERR extension argument exceeds maximum size"));
        }
        request_bytes = request_bytes.saturating_add(bytes.len());
        if !metadata.read_only {
            write_bytes = write_bytes.saturating_add(bytes.len());
        }
        if request_bytes > limits.max_extension_request_bytes {
            return Err(error("ERR extension request exceeds maximum size"));
        }
        if !metadata.read_only && write_bytes > limits.max_extension_write_bytes {
            return Err(error("ERR extension write exceeds maximum size"));
        }
    }

    validate_key_scope(metadata.key_scope, arguments, limits)
}

fn validate_key_scope(
    scope: CommandKeyScope,
    arguments: &[Frame],
    limits: ResourceLimits,
) -> Result<(), Frame> {
    let (index, require_system) = match scope {
        CommandKeyScope::None => return Ok(()),
        CommandKeyScope::NamespaceKey(index) => (index, false),
        CommandKeyScope::SystemKey(index) => (index, true),
    };
    let Some(key) = arguments.get(index).and_then(frame_bytes) else {
        return Err(error("ERR invalid namespace key argument"));
    };
    let classified = classify_key_with_limits(key, limits)
        .map_err(|reason| error(&format!("ERR invalid namespace key: {reason}")))?;
    if require_system && !classified.is_system() {
        return Err(error("ERR key is not in the Rudis system namespace"));
    }
    if !require_system && !classified.is_namespace() {
        return Err(error("ERR key is not in the AI namespace"));
    }
    Ok(())
}

pub struct Dispatcher {
    database: Arc<ShardedDb>,
    metrics: Arc<MetricsRegistry>,
    aof: Option<AofWriterHandle>,
    replication_log: Option<ReplicationLogHandle>,
    write_order: Arc<Mutex<()>>,
    registry: CommandRegistry,
}

/// Optional replication log sink used by the R5 control plane.
///
/// The handle is only consulted when explicitly configured. Existing
/// dispatchers therefore keep their RESP2 hot path unchanged.
pub type ReplicationLogHandle = Arc<Mutex<ReplicationLog>>;

#[derive(Clone, Copy)]
enum XReadCursor {
    Latest,
    After(StreamId),
}

struct ParsedXRead {
    keys: Vec<Bytes>,
    cursors: Vec<XReadCursor>,
    count: Option<usize>,
    block: Option<Duration>,
}

impl Dispatcher {
    pub fn new(database: Arc<ShardedDb>) -> Self {
        let metrics = Arc::new(MetricsRegistry::new(database.shard_count()));
        Self::with_metrics(database, metrics)
    }

    pub fn with_metrics(database: Arc<ShardedDb>, metrics: Arc<MetricsRegistry>) -> Self {
        Self::with_metrics_and_resource_limits(database, metrics, ResourceLimits::default())
    }

    pub fn with_resource_limits(database: Arc<ShardedDb>, limits: ResourceLimits) -> Self {
        let metrics = Arc::new(MetricsRegistry::new(database.shard_count()));
        Self::with_metrics_and_resource_limits(database, metrics, limits)
    }

    pub fn with_replication_log(
        database: Arc<ShardedDb>,
        replication_log: ReplicationLogHandle,
    ) -> Self {
        let metrics = Arc::new(MetricsRegistry::new(database.shard_count()));
        Self::with_replication_log_and_metrics(database, metrics, replication_log)
    }

    pub fn with_replication_log_and_metrics(
        database: Arc<ShardedDb>,
        metrics: Arc<MetricsRegistry>,
        replication_log: ReplicationLogHandle,
    ) -> Self {
        Self::with_replication_log_and_metrics_and_resource_limits(
            database,
            metrics,
            replication_log,
            ResourceLimits::default(),
        )
    }

    pub fn with_replication_log_and_metrics_and_resource_limits(
        database: Arc<ShardedDb>,
        metrics: Arc<MetricsRegistry>,
        replication_log: ReplicationLogHandle,
        limits: ResourceLimits,
    ) -> Self {
        let mut dispatcher = Self::with_metrics_and_resource_limits(database, metrics, limits);
        dispatcher.replication_log = Some(replication_log);
        dispatcher
    }

    pub fn with_metrics_and_resource_limits(
        database: Arc<ShardedDb>,
        metrics: Arc<MetricsRegistry>,
        limits: ResourceLimits,
    ) -> Self {
        Self {
            database,
            metrics,
            aof: None,
            replication_log: None,
            write_order: Arc::new(Mutex::new(())),
            registry: CommandRegistry::with_limits(limits),
        }
    }

    pub fn with_aof(database: Arc<ShardedDb>, aof: AofWriterHandle) -> Self {
        let metrics = Arc::new(MetricsRegistry::new(database.shard_count()));
        Self::with_aof_and_metrics(database, aof, metrics)
    }

    pub fn with_aof_and_metrics(
        database: Arc<ShardedDb>,
        aof: AofWriterHandle,
        metrics: Arc<MetricsRegistry>,
    ) -> Self {
        Self::with_aof_and_metrics_and_resource_limits(
            database,
            aof,
            metrics,
            ResourceLimits::default(),
        )
    }

    pub fn with_aof_and_metrics_and_replication_log(
        database: Arc<ShardedDb>,
        aof: AofWriterHandle,
        metrics: Arc<MetricsRegistry>,
        replication_log: ReplicationLogHandle,
    ) -> Self {
        Self::with_aof_and_metrics_and_resource_limits_and_replication_log(
            database,
            aof,
            metrics,
            ResourceLimits::default(),
            replication_log,
        )
    }

    pub fn with_aof_and_metrics_and_resource_limits(
        database: Arc<ShardedDb>,
        aof: AofWriterHandle,
        metrics: Arc<MetricsRegistry>,
        limits: ResourceLimits,
    ) -> Self {
        database.enable_aof_eviction_tracking();
        Self {
            database,
            metrics,
            aof: Some(aof),
            replication_log: None,
            write_order: Arc::new(Mutex::new(())),
            registry: CommandRegistry::with_limits(limits),
        }
    }

    pub fn with_aof_and_metrics_and_resource_limits_and_replication_log(
        database: Arc<ShardedDb>,
        aof: AofWriterHandle,
        metrics: Arc<MetricsRegistry>,
        limits: ResourceLimits,
        replication_log: ReplicationLogHandle,
    ) -> Self {
        let mut dispatcher = Self::with_aof_and_metrics_and_resource_limits(
            database,
            aof,
            metrics,
            limits,
        );
        dispatcher.replication_log = Some(replication_log);
        dispatcher
    }

    pub fn register_extension(
        &self,
        command: Arc<dyn ExtensionCommand>,
    ) -> Result<(), CommandRegistryError> {
        self.registry.register(command)
    }

    pub fn command_metadata(&self, command: &[u8]) -> Option<CommandMeta> {
        self.registry.metadata(command)
    }

    pub const fn resource_limits(&self) -> ResourceLimits {
        self.registry.resource_limits()
    }

    pub fn aof_rewrite_status(&self) -> AofRewriteStatus {
        self.aof
            .as_ref()
            .map(AofWriterHandle::rewrite_status)
            .unwrap_or_default()
    }

    pub fn aof_recovery_status(&self) -> AofRecoveryStatus {
        self.aof
            .as_ref()
            .map(AofWriterHandle::recovery_status)
            .unwrap_or_default()
    }

    pub fn execute_sync(&self, request: Frame) -> Frame {
        self.execute_recorded(request)
    }

    fn execute_recorded(&self, request: Frame) -> Frame {
        self.execute_recorded_with_client_addr(request, None)
    }

    fn execute_recorded_with_client_addr(
        &self,
        request: Frame,
        client_addr: Option<SocketAddr>,
    ) -> Frame {
        let started = Instant::now();
        let command = request_command(&request).cloned();
        let replication_request = self
            .replication_log
            .as_ref()
            .filter(|_| is_write_command(&request))
            .map(|_| request.clone());
        let response = self.dispatch(request);
        if let Some(request) = replication_request.as_ref() {
            self.record_replication(request, &response);
        }
        self.record_execution(
            command.as_deref(),
            &response,
            started.elapsed(),
            client_addr,
        );
        response
    }

    fn record_execution(
        &self,
        command: Option<&[u8]>,
        response: &Frame,
        elapsed: Duration,
        client_addr: Option<SocketAddr>,
    ) {
        self.metrics
            .record_command(command.unwrap_or_default(), elapsed, None, client_addr);
        let Some(command) = command else {
            return;
        };

        let access =
            if command.eq_ignore_ascii_case(b"GET") || command.eq_ignore_ascii_case(b"HGET") {
                match response {
                    Frame::BulkString(Some(_)) => Some((1, 0)),
                    Frame::BulkString(None) => Some((0, 1)),
                    _ => None,
                }
            } else if command.eq_ignore_ascii_case(b"MGET") {
                match response {
                    Frame::Array(Some(values)) => Some(values.iter().fold(
                        (0, 0),
                        |(hits, misses), value| match value {
                            Frame::BulkString(Some(_)) => (hits + 1, misses),
                            Frame::BulkString(None) => (hits, misses + 1),
                            _ => (hits, misses),
                        },
                    )),
                    _ => None,
                }
            } else {
                None
            };
        if let Some((hits, misses)) = access.filter(|(hits, misses)| hits + misses > 0) {
            self.metrics.record_keyspace_access(hits, misses);
        }
    }

    fn record_replication(&self, request: &Frame, response: &Frame) {
        if !is_successful_mutation(request, response) {
            return;
        }
        self.append_replication_record(request);
    }

    fn append_replication_record(&self, request: &Frame) {
        let Some(replication_log) = self.replication_log.as_ref() else {
            return;
        };
        let mut payload = BytesMut::new();
        request.encode(&mut payload);
        let mut log = replication_log.lock();
        let Some(leader_id) = log.leader_id() else {
            tracing::warn!("replication log recorder has no leader identity");
            return;
        };
        let last = log.last_position();
        let index = last
            .map(|position| position.index.saturating_add(1))
            .unwrap_or(1);
        let term = last.map_or(1, |position| position.term);
        let entry = ReplicationLogEntry::new(
            LogPosition::new(term, index),
            leader_id,
            crate::replication::LogEntryKind::Command,
            payload.freeze(),
        );
        if let Err(error) = log.append(entry) {
            tracing::warn!(error = %error, "replication log recorder rejected command");
        }
    }

    fn dispatch(&self, request: Frame) -> Frame {
        let Frame::Array(Some(arguments)) = request else {
            return error("ERR expected RESP array command");
        };
        let Some(command_bytes) = arguments.first().and_then(frame_bytes) else {
            return error("ERR empty command");
        };

        if let Err(response) = validate_builtin_reserved_keys(command_bytes, &arguments) {
            return response;
        }

        if command_bytes.eq_ignore_ascii_case(b"PING") {
            return self.ping(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"QUIT") {
            return match arguments.as_slice() {
                [_] => simple_string(b"OK"),
                _ => wrong_arity("quit"),
            };
        }
        if command_bytes.eq_ignore_ascii_case(b"SELECT") {
            return self.select(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"CLIENT") {
            return self.client(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"ECHO") {
            return self.echo(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"GET") {
            return self.get(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"SET") {
            return self.set(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"DELIFEQ") {
            return self.delete_if_equal(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"SETIFEQ") {
            return self.set_if_equal_with_record(&arguments).0;
        }
        if command_bytes.eq_ignore_ascii_case(b"HSET") {
            return self.hset(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"HGET") {
            return self.hget(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"HDEL") {
            return self.hdel(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"HGETALL") {
            return self.hgetall(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"LPUSH") {
            return self.lpush(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"RPUSH") {
            return self.rpush(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"LPOP") {
            return self.lpop(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"RPOP") {
            return self.rpop(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"LRANGE") {
            return self.lrange(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"SADD") {
            return self.sadd(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"SREM") {
            return self.srem(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"SMEMBERS") {
            return self.smembers(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"SISMEMBER") {
            return self.sismember(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"ZADD") {
            return self.zadd(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"ZREM") {
            return self.zrem(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"ZSCORE") {
            return self.zscore(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"ZRANK") {
            return self.zrank(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"ZRANGE") {
            return self.zrange(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"ZRANGEBYSCORE") {
            return self.zrange_by_score(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"ZREMRANGEBYSCORE") {
            return self.zrem_range_by_score(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"ZCARD") {
            return self.zcard(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"XADD") {
            return self.xadd(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"XLEN") {
            return self.xlen(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"XRANGE") {
            return self.xrange(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"XREAD") {
            return self.xread(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"DEL") {
            return self.delete(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"EXISTS") {
            return self.exists(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"EXPIRE") {
            return self.expire(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"PEXPIREAT") {
            return self.pexpireat(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"TTL") {
            return self.ttl(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"PTTL") {
            return self.pttl(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"INCR") {
            return self.increment(&arguments, 1, "incr");
        }
        if command_bytes.eq_ignore_ascii_case(b"DECR") {
            return self.increment(&arguments, -1, "decr");
        }
        if command_bytes.eq_ignore_ascii_case(b"INCRBY") {
            return self.increment_by(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"TYPE") {
            return self.key_type(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"MGET") {
            return self.mget(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"MSET") {
            return self.mset(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"INFO") {
            return self.info(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"BGREWRITEAOF") {
            return if self.aof.is_some() {
                error("ERR BGREWRITEAOF requires asynchronous execution")
            } else {
                error("ERR AOF is disabled")
            };
        }
        if command_bytes.eq_ignore_ascii_case(b"PEXPIRE") {
            return self.relative_expire(&arguments, false);
        }
        if command_bytes.eq_ignore_ascii_case(b"PERSIST") {
            return self.persist(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"KEYS") {
            return self.keys(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"SCAN") {
            return self.scan(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"AI.MSG.ADD") {
            if let Err(response) = validate_key_scope(
                CommandKeyScope::NamespaceKey(1),
                &arguments,
                self.resource_limits(),
            ) {
                return response;
            }
            return self.ai_msg_add(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"AI.MSG.WINDOW") {
            if let Err(response) = validate_key_scope(
                CommandKeyScope::NamespaceKey(1),
                &arguments,
                self.resource_limits(),
            ) {
                return response;
            }
            return self.ai_msg_window(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"AI.SUMMARY.SET") {
            if let Err(response) = validate_key_scope(
                CommandKeyScope::NamespaceKey(1),
                &arguments,
                self.resource_limits(),
            ) {
                return response;
            }
            return self.ai_summary_set(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"AI.CONTEXT.RESTORE") {
            if let Err(response) = validate_key_scope(
                CommandKeyScope::SystemKey(1),
                &arguments,
                self.resource_limits(),
            ) {
                return response;
            }
            return self.ai_context_restore(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"AI.LEASE.ACQUIRE") {
            if let Err(response) = validate_key_scope(
                CommandKeyScope::NamespaceKey(1),
                &arguments,
                self.resource_limits(),
            ) {
                return response;
            }
            return self.ai_lease_acquire(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"AI.LEASE.RENEW") {
            if let Err(response) = validate_key_scope(
                CommandKeyScope::NamespaceKey(1),
                &arguments,
                self.resource_limits(),
            ) {
                return response;
            }
            return self.ai_lease_renew(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"AI.LEASE.RELEASE") {
            if let Err(response) = validate_key_scope(
                CommandKeyScope::NamespaceKey(1),
                &arguments,
                self.resource_limits(),
            ) {
                return response;
            }
            return self.ai_lease_release(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"AI.LEASE.RESTORE") {
            if let Err(response) = validate_key_scope(
                CommandKeyScope::SystemKey(1),
                &arguments,
                self.resource_limits(),
            ) {
                return response;
            }
            return self.ai_lease_restore(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"AI.IDEMPOTENCY.START") {
            return self.ai_idempotency_start(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"AI.IDEMPOTENCY.COMPLETE") {
            return self.ai_idempotency_complete(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"AI.IDEMPOTENCY.GET") {
            return self.ai_idempotency_get(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"AI.IDEMPOTENCY.RESTORE") {
            if let Err(response) = validate_key_scope(
                CommandKeyScope::SystemKey(1),
                &arguments,
                self.resource_limits(),
            ) {
                return response;
            }
            return self.ai_idempotency_restore(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"AI.RUN.START") {
            return self.ai_run_start(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"AI.RUN.STATE") {
            return self.ai_run_state(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"AI.RUN.CANCEL") {
            return self.ai_run_cancel(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"AI.RUN.GET") {
            return self.ai_run_get(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"AI.RUN.RESTORE") {
            if let Err(response) = validate_key_scope(
                CommandKeyScope::SystemKey(1),
                &arguments,
                self.resource_limits(),
            ) {
                return response;
            }
            return self.ai_run_restore(&arguments);
        }

        if let Some(response) = self.registry.execute(command_bytes, &arguments) {
            return response;
        }

        let command = String::from_utf8_lossy(command_bytes);
        error(&format!("ERR unknown command '{command}'"))
    }

    fn info(&self, arguments: &[Frame]) -> Frame {
        let payload = match arguments {
            [_] => crate::INFO_SERVER.as_bytes(),
            [_, section] => match frame_bytes(section) {
                Some(section) if section.eq_ignore_ascii_case(b"server") => {
                    crate::INFO_SERVER.as_bytes()
                }
                Some(_) => b"".as_slice(),
                None => return error("ERR invalid argument type"),
            },
            _ => return wrong_arity("info"),
        };
        bulk_string(Some(Bytes::from_static(payload)))
    }

    fn ai_msg_add(&self, arguments: &[Frame]) -> Frame {
        if arguments.len() < 8 || arguments.len() > 11 {
            return wrong_arity("ai.msg.add");
        }
        let Some(session_key) = arguments.get(1).and_then(frame_bytes) else {
            return error("ERR invalid namespace key argument");
        };
        let Some(message_id) = arguments.get(2).and_then(frame_bytes).cloned() else {
            return error("ERR invalid message_id");
        };
        let Some(role) = arguments.get(3).and_then(frame_bytes).cloned() else {
            return error("ERR invalid role");
        };
        let Some(content) = arguments.get(4).and_then(frame_bytes).cloned() else {
            return error("ERR invalid content");
        };
        let Some(token_bytes) = arguments.get(5).and_then(frame_bytes) else {
            return error("ERR value is not an unsigned integer");
        };
        let token_count = match parse_nonnegative_integer(token_bytes) {
            Ok(value) => value,
            Err(()) => return error("ERR value is not an unsigned integer"),
        };
        let Some(importance_bytes) = arguments.get(6).and_then(frame_bytes) else {
            return error("ERR invalid importance");
        };
        let importance_micros = match parse_importance(importance_bytes) {
            Ok(value) => value,
            Err(error_value) => return context_error_frame(error_value),
        };
        let (expiration, next_index) = match parse_context_expiration(arguments, 7) {
            Ok(value) => value,
            Err(response) => return response,
        };
        let evidence_ids = match arguments.get(next_index).and_then(frame_bytes) {
            None => Vec::new(),
            Some(value) => match parse_id_list(value, self.resource_limits()) {
                Ok(value) => value,
                Err(error_value) => return context_error_frame(error_value),
            },
        };
        let metadata = match arguments.get(next_index + 1).and_then(frame_bytes) {
            None => Bytes::new(),
            Some(value) => Bytes::copy_from_slice(value),
        };
        if arguments.len() > next_index + 2 {
            return error("ERR syntax error");
        }
        let limits = self.resource_limits();
        let key = context_internal_key(session_key);
        let response_message_id = message_id.clone();
        let result = self.database.update_string(key, expiration, |current| {
            let mut context = match current {
                Some(value) => decode_context(&value, limits).map_err(context_storage_error)?,
                None => SessionContext::default(),
            };
            let outcome = append_message(
                &mut context,
                message_id,
                role,
                content,
                token_count,
                importance_micros,
                evidence_ids,
                metadata,
                limits,
            )
            .map_err(context_storage_error)?;
            let replacement = if outcome.duplicate {
                None
            } else {
                Some(encode_context(&context, limits).map_err(context_storage_error)?)
            };
            Ok((replacement, outcome))
        });
        match result {
            Ok(outcome) => Frame::Array(Some(vec![
                bulk(response_message_id),
                Frame::Integer(i64::try_from(outcome.sequence).unwrap_or(i64::MAX)),
                Frame::Integer(i64::try_from(outcome.total_tokens).unwrap_or(i64::MAX)),
            ])),
            Err(error_value) => context_storage_frame(error_value),
        }
    }

    fn ai_msg_window(&self, arguments: &[Frame]) -> Frame {
        let [_, session_key, max_tokens, strategy] = arguments else {
            return wrong_arity("ai.msg.window");
        };
        let Some(session_key) = frame_bytes(session_key) else {
            return error("ERR invalid namespace key argument");
        };
        let Some(max_tokens) = frame_bytes(max_tokens) else {
            return error("ERR value is not an unsigned integer");
        };
        let max_tokens = match parse_nonnegative_integer(max_tokens) {
            Ok(value) if value > 0 && value <= self.resource_limits().max_context_window_tokens => {
                value
            }
            _ => return error("ERR max_tokens is outside the supported range"),
        };
        let Some(strategy) = frame_bytes(strategy) else {
            return error("ERR unsupported context window strategy");
        };
        if !strategy.eq_ignore_ascii_case(b"recent")
            && !strategy.eq_ignore_ascii_case(b"summary_recent")
        {
            return error("ERR unsupported context window strategy");
        }
        let key = context_internal_key(session_key);
        let context = match self.database.get(&key) {
            Ok(Some(value)) => match decode_context(&value, self.resource_limits()) {
                Ok(value) => value,
                Err(error_value) => return context_error_frame(error_value),
            },
            Ok(None) => SessionContext::default(),
            Err(error_value) => return storage_error(error_value),
        };
        render_context_window(&context, max_tokens, strategy, self.resource_limits())
    }

    fn ai_summary_set(&self, arguments: &[Frame]) -> Frame {
        if arguments.len() < 8 || arguments.len() > 9 {
            return wrong_arity("ai.summary.set");
        }
        let Some(session_key) = arguments.get(1).and_then(frame_bytes) else {
            return error("ERR invalid namespace key argument");
        };
        let Some(summary_id) = arguments.get(2).and_then(frame_bytes).cloned() else {
            return error("ERR invalid summary_id");
        };
        let Some(content) = arguments.get(3).and_then(frame_bytes).cloned() else {
            return error("ERR invalid summary content");
        };
        let Some(token_bytes) = arguments.get(4).and_then(frame_bytes) else {
            return error("ERR value is not an unsigned integer");
        };
        let token_count = match parse_nonnegative_integer(token_bytes) {
            Ok(value) => value,
            Err(()) => return error("ERR value is not an unsigned integer"),
        };
        let Some(covered_bytes) = arguments.get(5).and_then(frame_bytes) else {
            return error("ERR invalid covered_ids");
        };
        let covered_ids = match parse_id_list(covered_bytes, self.resource_limits()) {
            Ok(value) => value,
            Err(error_value) => return context_error_frame(error_value),
        };
        let Some(version_bytes) = arguments.get(6).and_then(frame_bytes) else {
            return error("ERR value is not an unsigned integer");
        };
        let version = match parse_nonnegative_integer(version_bytes) {
            Ok(value) => value,
            Err(()) => return error("ERR value is not an unsigned integer"),
        };
        let (expiration, next_index) = match parse_context_expiration(arguments, 7) {
            Ok(value) => value,
            Err(response) => return response,
        };
        if arguments.len() != next_index {
            return error("ERR syntax error");
        }
        let limits = self.resource_limits();
        let key = context_internal_key(session_key);
        let result = self.database.update_string(key, expiration, |current| {
            let mut context = match current {
                Some(value) => decode_context(&value, limits).map_err(context_storage_error)?,
                None => SessionContext::default(),
            };
            let outcome = set_summary(
                &mut context,
                ContextSummary {
                    summary_id,
                    content,
                    token_count,
                    covered_ids,
                    version,
                },
                limits,
            )
            .map_err(context_storage_error)?;
            if outcome == SummaryOutcome::Stale {
                return Ok((None, outcome));
            }
            Ok((
                Some(encode_context(&context, limits).map_err(context_storage_error)?),
                outcome,
            ))
        });
        match result {
            Ok(SummaryOutcome::Applied) => Frame::Integer(1),
            Ok(SummaryOutcome::Stale) => Frame::Integer(0),
            Err(error_value) => context_storage_frame(error_value),
        }
    }

    fn ai_context_restore(&self, arguments: &[Frame]) -> Frame {
        if arguments.len() != 3 && arguments.len() != 5 {
            return wrong_arity("ai.context.restore");
        }
        let Some(key) = arguments.get(1).and_then(frame_bytes).cloned() else {
            return error("ERR invalid system key argument");
        };
        let Some(value) = arguments.get(2).and_then(frame_bytes).cloned() else {
            return error("ERR invalid context value");
        };
        if decode_context(&value, self.resource_limits()).is_err() {
            return error("ERR malformed Rudis context value");
        }
        let (expiration, expired) = if arguments.len() == 5 {
            match parse_restore_expiration(arguments, 3) {
                Ok((expiration, 5, expired)) => (expiration, expired),
                Ok(_) => return error("ERR syntax error"),
                Err(response) => return response,
            }
        } else {
            (None, false)
        };
        if expired {
            self.database.delete_key(&key);
            return simple_string(b"OK");
        }
        match self.database.set_value_with_ttl(
            key,
            crate::storage::DataValue::String(value),
            expiration,
        ) {
            Ok(()) => simple_string(b"OK"),
            Err(_) => error("ERR context TTL is out of range"),
        }
    }

    fn ai_lease_acquire(&self, arguments: &[Frame]) -> Frame {
        if arguments.len() != 4 && arguments.len() != 5 {
            return wrong_arity("ai.lease.acquire");
        }
        let Some(resource) = arguments.get(1).and_then(frame_bytes) else {
            return error("ERR invalid namespace key argument");
        };
        let Some(owner) = arguments.get(2).and_then(frame_bytes).cloned() else {
            return error("ERR invalid lease owner");
        };
        if owner.is_empty() || owner.len() > self.resource_limits().max_context_identifier_bytes {
            return error("ERR lease owner exceeds the configured resource limit");
        }
        let (expiration, next_index) = match parse_lease_expiration(arguments, 3) {
            Ok(value) => value,
            Err(response) => return response,
        };
        if next_index != arguments.len() {
            return error("ERR syntax error");
        }
        let Some(expiration) = expiration else {
            return error("ERR lease ttl must be greater than zero");
        };
        let key = lease_internal_key(resource);
        let current = match self.database.get(&key) {
            Ok(Some(value)) => match decode_lease(&value, self.resource_limits()) {
                Ok(value) => Some(value),
                Err(error_value) => return lease_error_frame(error_value),
            },
            Ok(None) => None,
            Err(error_value) => return storage_error(error_value),
        };
        if let Some(current) = current {
            return lease_status_frame(false, current.fence_token, self.database.pttl(&key));
        }

        let sequence_key = lease_sequence_internal_key(resource);
        let fence_token = match self.database.update_string(sequence_key, None, |current| {
            let previous = current
                .as_deref()
                .map(|value| decode_lease_sequence(value).map_err(|_| StorageError::InvalidContext))
                .transpose()?
                .unwrap_or(0);
            let next = previous
                .checked_add(1)
                .ok_or(StorageError::ContextTokenOverflow)?;
            Ok((Some(encode_lease_sequence(next)), next))
        }) {
            Ok(value) => value,
            Err(error_value) => return lease_storage_frame(error_value),
        };
        let now = current_unix_time_ms();
        let Some(ttl_ms) = u64::try_from(expiration.as_millis()).ok() else {
            return error("ERR lease ttl is out of range");
        };
        let Some(expires_at) = now.checked_add(ttl_ms) else {
            return error("ERR lease ttl is out of range");
        };
        let value = match encode_lease(
            &LeaseValue {
                owner,
                fence_token,
                acquired_at_unix_ms: now,
                expires_at_unix_ms: expires_at,
            },
            self.resource_limits(),
        ) {
            Ok(value) => value,
            Err(error_value) => return lease_error_frame(error_value),
        };
        if self
            .database
            .set_value_with_ttl(
                key.clone(),
                crate::storage::DataValue::String(value),
                Some(expiration),
            )
            .is_err()
        {
            return error("ERR lease ttl is out of range");
        }
        lease_status_frame(true, fence_token, self.database.pttl(&key))
    }

    fn ai_lease_renew(&self, arguments: &[Frame]) -> Frame {
        if arguments.len() != 5 && arguments.len() != 6 {
            return wrong_arity("ai.lease.renew");
        }
        let Some(resource) = arguments.get(1).and_then(frame_bytes) else {
            return error("ERR invalid namespace key argument");
        };
        let Some(owner) = arguments.get(2).and_then(frame_bytes) else {
            return error("ERR invalid lease owner");
        };
        let Some(token) = arguments.get(3).and_then(frame_bytes) else {
            return error("ERR invalid lease fencing token");
        };
        let Ok(token) = parse_nonnegative_integer(token) else {
            return error("ERR invalid lease fencing token");
        };
        let (expiration, next_index) = match parse_lease_expiration(arguments, 4) {
            Ok(value) => value,
            Err(response) => return response,
        };
        if next_index != arguments.len() {
            return error("ERR syntax error");
        }
        let Some(expiration) = expiration else {
            return error("ERR lease ttl must be greater than zero");
        };
        let key = lease_internal_key(resource);
        let current = match self.database.get(&key) {
            Ok(Some(value)) => match decode_lease(&value, self.resource_limits()) {
                Ok(value) => value,
                Err(error_value) => return lease_error_frame(error_value),
            },
            Ok(None) => return Frame::Integer(0),
            Err(error_value) => return storage_error(error_value),
        };
        if current.owner.as_ref() != owner || current.fence_token != token {
            return Frame::Integer(0);
        }
        let now = current_unix_time_ms();
        let Some(ttl_ms) = u64::try_from(expiration.as_millis()).ok() else {
            return error("ERR lease ttl is out of range");
        };
        let Some(expires_at) = now.checked_add(ttl_ms) else {
            return error("ERR lease ttl is out of range");
        };
        let value = match encode_lease(
            &LeaseValue {
                owner: current.owner,
                fence_token: current.fence_token,
                acquired_at_unix_ms: current.acquired_at_unix_ms,
                expires_at_unix_ms: expires_at,
            },
            self.resource_limits(),
        ) {
            Ok(value) => value,
            Err(error_value) => return lease_error_frame(error_value),
        };
        if self
            .database
            .set_value_with_ttl(
                key.clone(),
                crate::storage::DataValue::String(value),
                Some(expiration),
            )
            .is_err()
        {
            return error("ERR lease ttl is out of range");
        }
        lease_status_frame(true, token, self.database.pttl(&key))
    }

    fn ai_lease_release(&self, arguments: &[Frame]) -> Frame {
        if arguments.len() != 4 {
            return wrong_arity("ai.lease.release");
        }
        let Some(resource) = arguments.get(1).and_then(frame_bytes) else {
            return error("ERR invalid namespace key argument");
        };
        let Some(owner) = arguments.get(2).and_then(frame_bytes) else {
            return error("ERR invalid lease owner");
        };
        let Some(token) = arguments.get(3).and_then(frame_bytes) else {
            return error("ERR invalid lease fencing token");
        };
        let Ok(token) = parse_nonnegative_integer(token) else {
            return error("ERR invalid lease fencing token");
        };
        let key = lease_internal_key(resource);
        let current = match self.database.get(&key) {
            Ok(Some(value)) => match decode_lease(&value, self.resource_limits()) {
                Ok(value) => value,
                Err(error_value) => return lease_error_frame(error_value),
            },
            Ok(None) => return Frame::Integer(0),
            Err(error_value) => return storage_error(error_value),
        };
        if current.owner.as_ref() != owner || current.fence_token != token {
            return Frame::Integer(0);
        }
        Frame::Integer(if self.database.delete_key(&key) { 1 } else { 0 })
    }

    fn ai_lease_restore(&self, arguments: &[Frame]) -> Frame {
        if arguments.len() != 3 && arguments.len() != 5 {
            return wrong_arity("ai.lease.restore");
        }
        let Some(key) = arguments.get(1).and_then(frame_bytes).cloned() else {
            return error("ERR invalid system key argument");
        };
        let Some(value) = arguments.get(2).and_then(frame_bytes).cloned() else {
            return error("ERR invalid lease value");
        };
        if key.starts_with(b"__ai__:lease-seq:") {
            if decode_lease_sequence(&value).is_err() {
                return error("ERR malformed Rudis lease sequence");
            }
        } else if key.starts_with(b"__ai__:lease:") {
            if decode_lease(&value, self.resource_limits()).is_err() {
                return error("ERR malformed Rudis lease value");
            }
        } else {
            return error("ERR invalid Rudis lease system key");
        }
        let (expiration, expired) = if arguments.len() == 5 {
            match parse_restore_expiration(arguments, 3) {
                Ok((expiration, 5, expired)) => (expiration, expired),
                Ok(_) => return error("ERR syntax error"),
                Err(response) => return response,
            }
        } else {
            (None, false)
        };
        if expired {
            self.database.delete_key(&key);
            return simple_string(b"OK");
        }
        match self.database.set_value_with_ttl(
            key,
            crate::storage::DataValue::String(value),
            expiration,
        ) {
            Ok(()) => simple_string(b"OK"),
            Err(_) => error("ERR lease TTL is out of range"),
        }
    }

    fn ai_idempotency_start(&self, arguments: &[Frame]) -> Frame {
        if arguments.len() != 4 && arguments.len() != 5 {
            return wrong_arity("ai.idempotency.start");
        }
        let Some(request_id) = arguments.get(1).and_then(frame_bytes).cloned() else {
            return error("ERR invalid idempotency request_id");
        };
        let Some(fingerprint) = arguments.get(2).and_then(frame_bytes).cloned() else {
            return error("ERR invalid idempotency fingerprint");
        };
        if let Err(response) = validate_idempotency_field(
            &request_id,
            self.resource_limits().max_context_identifier_bytes,
            "request_id",
        ) {
            return response;
        }
        if let Err(response) = validate_idempotency_field(
            &fingerprint,
            self.resource_limits().max_context_identifier_bytes,
            "fingerprint",
        ) {
            return response;
        }
        let (expiration, next_index) = match parse_idempotency_expiration(arguments, 3) {
            Ok(value) => value,
            Err(response) => return response,
        };
        if next_index != arguments.len() {
            return error("ERR syntax error");
        }
        let Some(expiration) = expiration else {
            return error("ERR idempotency TTL must be greater than zero");
        };
        let key = idempotency_internal_key(&request_id);
        let limits = self.resource_limits();
        let result = self
            .database
            .update_string(key, Some(expiration), |current| {
                let existing = match current {
                    Some(value) => {
                        Some(decode_idempotency(&value, limits).map_err(|error_value| {
                            match error_value {
                                IdempotencyError::Malformed => StorageError::InvalidContext,
                                IdempotencyError::TooLarge => StorageError::ContextTooLarge,
                            }
                        })?)
                    }
                    None => None,
                };
                if let Some(existing) = existing {
                    if existing.request_id != request_id || existing.fingerprint != fingerprint {
                        return Err(StorageError::ContextDuplicateConflict);
                    }
                    return Ok((None, (false, existing)));
                }
                let value = IdempotencyValue {
                    request_id,
                    fingerprint,
                    result_hash: None,
                };
                let encoded =
                    encode_idempotency(&value, limits).map_err(
                        |error_value| match error_value {
                            IdempotencyError::Malformed => StorageError::InvalidContext,
                            IdempotencyError::TooLarge => StorageError::ContextTooLarge,
                        },
                    )?;
                Ok((Some(encoded), (true, value)))
            });
        match result {
            Ok((created, value)) => idempotency_status_frame(created, &value),
            Err(error_value) => idempotency_storage_frame(error_value),
        }
    }

    fn ai_idempotency_complete(&self, arguments: &[Frame]) -> Frame {
        if arguments.len() != 4 && arguments.len() != 5 {
            return wrong_arity("ai.idempotency.complete");
        }
        let Some(request_id) = arguments.get(1).and_then(frame_bytes).cloned() else {
            return error("ERR invalid idempotency request_id");
        };
        let Some(result_hash) = arguments.get(2).and_then(frame_bytes).cloned() else {
            return error("ERR invalid idempotency result_hash");
        };
        if let Err(response) = validate_idempotency_field(
            &request_id,
            self.resource_limits().max_context_identifier_bytes,
            "request_id",
        ) {
            return response;
        }
        if let Err(response) = validate_idempotency_field(
            &result_hash,
            self.resource_limits().max_context_identifier_bytes,
            "result_hash",
        ) {
            return response;
        }
        let (expiration, next_index) = match parse_idempotency_expiration(arguments, 3) {
            Ok(value) => value,
            Err(response) => return response,
        };
        if next_index != arguments.len() {
            return error("ERR syntax error");
        }
        let Some(expiration) = expiration else {
            return error("ERR idempotency TTL must be greater than zero");
        };
        let key = idempotency_internal_key(&request_id);
        let limits = self.resource_limits();
        let result =
            self.database
                .update_string(key, Some(expiration), |current| {
                    let Some(current) = current else {
                        return Err(StorageError::InvalidContext);
                    };
                    let existing = decode_idempotency(&current, limits).map_err(|error_value| {
                        match error_value {
                            IdempotencyError::Malformed => StorageError::InvalidContext,
                            IdempotencyError::TooLarge => StorageError::ContextTooLarge,
                        }
                    })?;
                    if existing.request_id != request_id {
                        return Err(StorageError::ContextDuplicateConflict);
                    }
                    if let Some(existing_hash) = &existing.result_hash {
                        if existing_hash != &result_hash {
                            return Err(StorageError::ContextDuplicateConflict);
                        }
                        return Ok((None, (false, existing)));
                    }
                    let value = IdempotencyValue {
                        request_id,
                        fingerprint: existing.fingerprint,
                        result_hash: Some(result_hash),
                    };
                    let encoded =
                        encode_idempotency(&value, limits).map_err(
                            |error_value| match error_value {
                                IdempotencyError::Malformed => StorageError::InvalidContext,
                                IdempotencyError::TooLarge => StorageError::ContextTooLarge,
                            },
                        )?;
                    Ok((Some(encoded), (true, value)))
                });
        match result {
            Ok((updated, value)) => idempotency_status_frame(updated, &value),
            Err(SetIfEqualError::Storage(StorageError::InvalidContext)) => {
                error("ERR idempotency request was not started")
            }
            Err(error_value) => idempotency_storage_frame(error_value),
        }
    }

    fn ai_idempotency_get(&self, arguments: &[Frame]) -> Frame {
        let [_, request_id] = arguments else {
            return wrong_arity("ai.idempotency.get");
        };
        let Some(request_id) = frame_bytes(request_id) else {
            return error("ERR invalid idempotency request_id");
        };
        if let Err(response) = validate_idempotency_field(
            request_id,
            self.resource_limits().max_context_identifier_bytes,
            "request_id",
        ) {
            return response;
        }
        let key = idempotency_internal_key(request_id);
        match self.database.get(&key) {
            Ok(None) => Frame::Array(None),
            Ok(Some(value)) => match decode_idempotency(&value, self.resource_limits()) {
                Ok(value) if value.request_id.as_ref() == request_id => {
                    idempotency_get_frame(&value)
                }
                Ok(_) => error("ERR idempotency request_id hash collision"),
                Err(error_value) => idempotency_error_frame(error_value),
            },
            Err(error_value) => storage_error(error_value),
        }
    }

    fn ai_idempotency_restore(&self, arguments: &[Frame]) -> Frame {
        if arguments.len() != 3 && arguments.len() != 5 {
            return wrong_arity("ai.idempotency.restore");
        }
        let Some(key) = arguments.get(1).and_then(frame_bytes).cloned() else {
            return error("ERR invalid system key argument");
        };
        let Some(value) = arguments.get(2).and_then(frame_bytes).cloned() else {
            return error("ERR invalid idempotency value");
        };
        if !key.starts_with(b"__ai__:idempotency:") {
            return error("ERR invalid Rudis idempotency system key");
        }
        if decode_idempotency(&value, self.resource_limits()).is_err() {
            return error("ERR malformed Rudis idempotency value");
        }
        let (expiration, expired) = if arguments.len() == 5 {
            match parse_restore_expiration(arguments, 3) {
                Ok((expiration, 5, expired)) => (expiration, expired),
                Ok(_) => return error("ERR syntax error"),
                Err(response) => return response,
            }
        } else {
            (None, false)
        };
        if expired {
            self.database.delete_key(&key);
            return simple_string(b"OK");
        }
        match self.database.set_value_with_ttl(
            key,
            crate::storage::DataValue::String(value),
            expiration,
        ) {
            Ok(()) => simple_string(b"OK"),
            Err(_) => error("ERR idempotency TTL is out of range"),
        }
    }

    fn ai_run_start(&self, arguments: &[Frame]) -> Frame {
        if arguments.len() != 4 && arguments.len() != 5 {
            return wrong_arity("ai.run.start");
        }
        let Some(run_id) = arguments.get(1).and_then(frame_bytes).cloned() else {
            return error("ERR invalid run_id");
        };
        let Some(agent_type) = arguments.get(2).and_then(frame_bytes).cloned() else {
            return error("ERR invalid agent_type");
        };
        if let Err(response) = validate_run_identifier(
            &run_id,
            self.resource_limits().max_context_identifier_bytes,
            "run_id",
        ) {
            return response;
        }
        if let Err(response) = validate_run_identifier(
            &agent_type,
            self.resource_limits().max_context_identifier_bytes,
            "agent_type",
        ) {
            return response;
        }
        let (expiration, next_index) = match parse_context_expiration(arguments, 3) {
            Ok(value) => value,
            Err(response) => return response,
        };
        if next_index != arguments.len() {
            return error("ERR syntax error");
        }
        let Some(expiration) = expiration else {
            return error("ERR run TTL must be greater than zero");
        };
        let key = run_internal_key(&run_id);
        let limits = self.resource_limits();
        let result = self
            .database
            .update_string(key, Some(expiration), |current| {
                if let Some(current) = current {
                    let existing = decode_run_state(&current, limits).map_err(run_storage_error)?;
                    if existing.run_id != run_id || existing.agent_type != agent_type {
                        return Err(StorageError::ContextDuplicateConflict);
                    }
                    return Ok((None, (false, existing)));
                }
                let value = RunStateValue {
                    run_id,
                    agent_type,
                    state: Bytes::from_static(b"created"),
                    metadata: Bytes::new(),
                };
                let encoded = encode_run_state(&value, limits).map_err(run_storage_error)?;
                Ok((Some(encoded), (true, value)))
            });
        match result {
            Ok((created, value)) => run_start_frame(created, &value),
            Err(error_value) => run_storage_frame(error_value),
        }
    }

    fn ai_run_state(&self, arguments: &[Frame]) -> Frame {
        let [_, run_id, state, metadata] = arguments else {
            return wrong_arity("ai.run.state");
        };
        let Some(run_id) = frame_bytes(run_id).cloned() else {
            return error("ERR invalid run_id");
        };
        let Some(state) = frame_bytes(state).cloned() else {
            return error("ERR invalid run state");
        };
        let Some(metadata) = frame_bytes(metadata).cloned() else {
            return error("ERR invalid run metadata");
        };
        if let Err(response) = validate_run_identifier(
            &run_id,
            self.resource_limits().max_context_identifier_bytes,
            "run_id",
        ) {
            return response;
        }
        if !is_run_state(&state) {
            return error("ERR invalid run state");
        }
        if metadata.len() > self.resource_limits().max_context_metadata_bytes {
            return error("ERR run metadata exceeds the configured resource limit");
        }
        let key = run_internal_key(&run_id);
        let limits = self.resource_limits();
        let result = self.database.update_string(key, None, |current| {
            let Some(current) = current else {
                return Err(StorageError::InvalidContext);
            };
            let existing = decode_run_state(&current, limits).map_err(run_storage_error)?;
            if !run_state_transition_allowed(&existing.state, &state) {
                return Err(StorageError::ContextDuplicateConflict);
            }
            let updated = existing.state != state || existing.metadata != metadata;
            if !updated {
                return Ok((None, (false, existing)));
            }
            let value = RunStateValue {
                run_id,
                agent_type: existing.agent_type,
                state,
                metadata,
            };
            let encoded = encode_run_state(&value, limits).map_err(run_storage_error)?;
            Ok((Some(encoded), (true, value)))
        });
        match result {
            Ok((updated, value)) => run_state_frame(updated, &value),
            Err(SetIfEqualError::Storage(StorageError::InvalidContext)) => {
                error("ERR run_id was not started")
            }
            Err(error_value) => run_storage_frame(error_value),
        }
    }

    fn ai_run_cancel(&self, arguments: &[Frame]) -> Frame {
        let [_, run_id, reason] = arguments else {
            return wrong_arity("ai.run.cancel");
        };
        let Some(run_id) = frame_bytes(run_id).cloned() else {
            return error("ERR invalid run_id");
        };
        let Some(reason) = frame_bytes(reason).cloned() else {
            return error("ERR invalid run cancellation reason");
        };
        if let Err(response) = validate_run_identifier(
            &run_id,
            self.resource_limits().max_context_identifier_bytes,
            "run_id",
        ) {
            return response;
        }
        if reason.len() > self.resource_limits().max_context_metadata_bytes {
            return error("ERR run cancellation reason exceeds the configured resource limit");
        }
        let key = run_internal_key(&run_id);
        let limits = self.resource_limits();
        let result = self.database.update_string(key, None, |current| {
            let Some(current) = current else {
                return Err(StorageError::InvalidContext);
            };
            let existing = decode_run_state(&current, limits).map_err(run_storage_error)?;
            if existing.state.as_ref() == b"cancelled" {
                return Ok((None, (false, existing)));
            }
            if !run_state_transition_allowed(&existing.state, b"cancelled") {
                return Ok((None, (false, existing)));
            }
            let value = RunStateValue {
                run_id,
                agent_type: existing.agent_type,
                state: Bytes::from_static(b"cancelled"),
                metadata: reason,
            };
            let encoded = encode_run_state(&value, limits).map_err(run_storage_error)?;
            Ok((Some(encoded), (true, value)))
        });
        match result {
            Ok((updated, _value)) => {
                if updated {
                    Frame::Integer(1)
                } else {
                    Frame::Integer(0)
                }
            }
            Err(SetIfEqualError::Storage(StorageError::InvalidContext)) => {
                error("ERR run_id was not started")
            }
            Err(error_value) => run_storage_frame(error_value),
        }
    }

    fn ai_run_get(&self, arguments: &[Frame]) -> Frame {
        let [_, run_id] = arguments else {
            return wrong_arity("ai.run.get");
        };
        let Some(run_id) = frame_bytes(run_id) else {
            return error("ERR invalid run_id");
        };
        if let Err(response) = validate_run_identifier(
            run_id,
            self.resource_limits().max_context_identifier_bytes,
            "run_id",
        ) {
            return response;
        }
        let key = run_internal_key(run_id);
        match self.database.get(&key) {
            Ok(None) => Frame::Array(None),
            Ok(Some(value)) => match decode_run_state(&value, self.resource_limits()) {
                Ok(value) if value.run_id.as_ref() == run_id => run_get_frame(&value),
                Ok(_) => error("ERR run_id hash collision"),
                Err(error_value) => run_error_frame(error_value),
            },
            Err(error_value) => storage_error(error_value),
        }
    }

    fn ai_run_restore(&self, arguments: &[Frame]) -> Frame {
        if arguments.len() != 3 && arguments.len() != 5 {
            return wrong_arity("ai.run.restore");
        }
        let Some(key) = arguments.get(1).and_then(frame_bytes).cloned() else {
            return error("ERR invalid system key argument");
        };
        let Some(value) = arguments.get(2).and_then(frame_bytes).cloned() else {
            return error("ERR invalid run value");
        };
        if !key.starts_with(b"__ai__:run:") {
            return error("ERR invalid Rudis run system key");
        }
        if decode_run_state(&value, self.resource_limits()).is_err() {
            return error("ERR malformed Rudis run value");
        }
        let (expiration, expired) = if arguments.len() == 5 {
            match parse_restore_expiration(arguments, 3) {
                Ok((expiration, 5, expired)) => (expiration, expired),
                Ok(_) => return error("ERR syntax error"),
                Err(response) => return response,
            }
        } else {
            (None, false)
        };
        if expired {
            self.database.delete_key(&key);
            return simple_string(b"OK");
        }
        match self.database.set_value_with_ttl(
            key,
            crate::storage::DataValue::String(value),
            expiration,
        ) {
            Ok(()) => simple_string(b"OK"),
            Err(_) => error("ERR run TTL is out of range"),
        }
    }

    fn select(&self, arguments: &[Frame]) -> Frame {
        let [_, database] = arguments else {
            return wrong_arity("select");
        };
        let Some(database) = frame_bytes(database) else {
            return error("ERR value is not an integer or out of range");
        };
        match parse_integer(database) {
            Ok(0) => simple_string(b"OK"),
            Ok(_) => error("ERR DB index is out of range"),
            Err(()) => error("ERR value is not an integer or out of range"),
        }
    }

    fn client(&self, arguments: &[Frame]) -> Frame {
        let Some(operation) = arguments.get(1).and_then(frame_bytes) else {
            return wrong_arity("client");
        };
        if operation.eq_ignore_ascii_case(b"SETNAME") {
            return match arguments {
                [_, _, name] if frame_bytes(name).is_some() => simple_string(b"OK"),
                _ => wrong_arity("client|setname"),
            };
        }
        if operation.eq_ignore_ascii_case(b"SETINFO") {
            return match arguments {
                [_, _, kind, value]
                    if frame_bytes(kind).is_some_and(|kind| {
                        kind.eq_ignore_ascii_case(b"LIB-NAME")
                            || kind.eq_ignore_ascii_case(b"LIB-VER")
                    }) && frame_bytes(value).is_some() =>
                {
                    simple_string(b"OK")
                }
                [_, _, kind, _] if frame_bytes(kind).is_some() => {
                    error("ERR unknown subcommand 'client|setinfo'")
                }
                _ => wrong_arity("client|setinfo"),
            };
        }
        let operation = String::from_utf8_lossy(operation);
        error(&format!("ERR unknown subcommand '{operation}'"))
    }

    fn ping(&self, arguments: &[Frame]) -> Frame {
        match arguments {
            [_] => simple_string(b"PONG"),
            [_, message] => bulk_string(frame_bytes(message).cloned()),
            _ => wrong_arity("ping"),
        }
    }

    fn echo(&self, arguments: &[Frame]) -> Frame {
        match arguments {
            [_, message] => bulk_string(frame_bytes(message).cloned()),
            _ => wrong_arity("echo"),
        }
    }

    fn get(&self, arguments: &[Frame]) -> Frame {
        let [_, key] = arguments else {
            return wrong_arity("get");
        };
        let Some(key) = frame_bytes(key) else {
            return error("ERR invalid argument type");
        };
        match self.database.get(key) {
            Ok(value) => bulk_string(value),
            Err(error) => storage_error(error),
        }
    }

    fn set(&self, arguments: &[Frame]) -> Frame {
        if arguments.len() < 3 {
            return wrong_arity("set");
        }
        let Some(key) = frame_bytes(&arguments[1]).cloned() else {
            return error("ERR invalid argument type");
        };
        let Some(value) = frame_bytes(&arguments[2]).cloned() else {
            return error("ERR invalid argument type");
        };

        let mut expiration = None;
        let mut absolute_expiration = None;
        let mut expiration_seen = false;
        let mut condition = SetCondition::Always;
        let mut saw_condition = false;
        let mut index = 3;
        while index < arguments.len() {
            let Some(option) = frame_bytes(&arguments[index]) else {
                return error("ERR syntax error");
            };
            if option.eq_ignore_ascii_case(b"EX")
                || option.eq_ignore_ascii_case(b"PX")
                || option.eq_ignore_ascii_case(b"PXAT")
            {
                if expiration_seen || index + 1 >= arguments.len() {
                    return error("ERR syntax error");
                }
                let Some(amount) = frame_bytes(&arguments[index + 1]) else {
                    return error("ERR value is not an integer or out of range");
                };
                let Ok(amount) = parse_integer(amount) else {
                    return error("ERR value is not an integer or out of range");
                };
                if amount <= 0 {
                    return error("ERR invalid expire time in 'set' command");
                }
                let amount = amount as u64;
                if option.eq_ignore_ascii_case(b"PXAT") {
                    absolute_expiration = Some(amount);
                } else if option.eq_ignore_ascii_case(b"EX") {
                    expiration = Some(Duration::from_secs(amount));
                } else {
                    expiration = Some(Duration::from_millis(amount));
                }
                expiration_seen = true;
                index += 2;
                continue;
            }
            if option.eq_ignore_ascii_case(b"NX") || option.eq_ignore_ascii_case(b"XX") {
                if saw_condition {
                    return error("ERR syntax error");
                }
                condition = if option.eq_ignore_ascii_case(b"NX") {
                    SetCondition::IfAbsent
                } else {
                    SetCondition::IfPresent
                };
                saw_condition = true;
                index += 1;
                continue;
            }
            return error("ERR syntax error");
        }

        let result = match absolute_expiration {
            Some(timestamp) => self
                .database
                .set_with_condition_at_unix_ms(key, value, timestamp, condition),
            None => self
                .database
                .set_with_condition(key, value, expiration, condition),
        };
        match result {
            Ok(true) => simple_string(b"OK"),
            Ok(false) => bulk_string(None),
            Err(ExpirationError::OutOfRange) => error("ERR invalid expire time in 'set' command"),
        }
    }

    fn delete_if_equal(&self, arguments: &[Frame]) -> Frame {
        let [_, key, expected_value] = arguments else {
            return wrong_arity("delifeq");
        };
        let (Some(key), Some(expected_value)) = (frame_bytes(key), frame_bytes(expected_value))
        else {
            return error("ERR invalid argument type");
        };
        match self.database.delete_if_equal(key, expected_value) {
            Ok(deleted) => Frame::Integer(i64::from(deleted)),
            Err(error_value) => storage_error(error_value),
        }
    }

    fn set_if_equal_with_record(&self, arguments: &[Frame]) -> (Frame, Option<Frame>) {
        if arguments.len() < 4 {
            return (wrong_arity("setifeq"), None);
        }
        let (Some(key), Some(value), Some(expected_value)) = (
            arguments.get(1).and_then(frame_bytes).cloned(),
            arguments.get(2).and_then(frame_bytes).cloned(),
            arguments.get(3).and_then(frame_bytes),
        ) else {
            return (error("ERR invalid argument type"), None);
        };

        let mut expiration = None;
        let mut expiration_seen = false;
        let mut index = 4;
        while index < arguments.len() {
            let Some(option) = frame_bytes(&arguments[index]) else {
                return (error("ERR syntax error"), None);
            };
            if !option.eq_ignore_ascii_case(b"EX") && !option.eq_ignore_ascii_case(b"PX") {
                return (error("ERR syntax error"), None);
            }
            if expiration_seen || index + 1 >= arguments.len() {
                return (error("ERR syntax error"), None);
            }
            let Some(amount) = frame_bytes(&arguments[index + 1]) else {
                return (error("ERR value is not an integer or out of range"), None);
            };
            let Ok(amount) = parse_integer(amount) else {
                return (error("ERR value is not an integer or out of range"), None);
            };
            if amount <= 0 {
                return (error("ERR invalid expire time in 'setifeq' command"), None);
            }
            let amount = amount as u64;
            expiration = Some(if option.eq_ignore_ascii_case(b"EX") {
                Duration::from_secs(amount)
            } else {
                Duration::from_millis(amount)
            });
            expiration_seen = true;
            index += 2;
        }

        match self
            .database
            .set_if_equal(key.clone(), value.clone(), expected_value, expiration)
        {
            Ok(outcome) if outcome.updated => {
                let record = match outcome.expires_at_unix_ms {
                    Some(deadline) => array_of_bulk(vec![
                        Bytes::from_static(b"SET"),
                        key,
                        value,
                        Bytes::from_static(b"PXAT"),
                        Bytes::from(deadline.to_string()),
                    ]),
                    None => array_of_bulk(vec![Bytes::from_static(b"SET"), key, value]),
                };
                (Frame::Integer(1), Some(record))
            }
            Ok(_) => (Frame::Integer(0), None),
            Err(SetIfEqualError::Storage(error_value)) => (storage_error(error_value), None),
            Err(SetIfEqualError::Expiration(ExpirationError::OutOfRange)) => {
                (error("ERR invalid expire time in 'setifeq' command"), None)
            }
        }
    }

    fn delete(&self, arguments: &[Frame]) -> Frame {
        if arguments.len() < 2 {
            return wrong_arity("del");
        }
        let Some(keys) = collect_keys(&arguments[1..]) else {
            return error("ERR invalid argument type");
        };
        integer(self.database.delete_many(&keys))
    }

    fn exists(&self, arguments: &[Frame]) -> Frame {
        if arguments.len() < 2 {
            return wrong_arity("exists");
        }
        let Some(keys) = collect_keys(&arguments[1..]) else {
            return error("ERR invalid argument type");
        };
        integer(self.database.exists_many(&keys))
    }

    fn expire(&self, arguments: &[Frame]) -> Frame {
        self.relative_expire(arguments, true)
    }

    fn relative_expire(&self, arguments: &[Frame], seconds: bool) -> Frame {
        let command = if seconds { "expire" } else { "pexpire" };
        let [_, key, amount] = arguments else {
            return wrong_arity(command);
        };
        let Some(key) = frame_bytes(key) else {
            return error("ERR invalid argument type");
        };
        let Some(amount) = frame_bytes(amount) else {
            return error("ERR value is not an integer or out of range");
        };
        let Ok(amount) = parse_integer(amount) else {
            return error("ERR value is not an integer or out of range");
        };

        if amount <= 0 {
            return integer(usize::from(
                self.database.delete_many(std::slice::from_ref(key)) > 0,
            ));
        }
        let duration = if seconds {
            Duration::from_secs(amount as u64)
        } else {
            Duration::from_millis(amount as u64)
        };
        match self.database.expire_after(key, duration) {
            Ok(expired) => integer(usize::from(expired)),
            Err(ExpirationError::OutOfRange) => {
                error(&format!("ERR invalid expire time in '{command}' command"))
            }
        }
    }

    fn pexpireat(&self, arguments: &[Frame]) -> Frame {
        let [_, key, timestamp] = arguments else {
            return wrong_arity("pexpireat");
        };
        let Some(key) = frame_bytes(key) else {
            return error("ERR invalid argument type");
        };
        let Some(timestamp) = frame_bytes(timestamp) else {
            return error("ERR value is not an integer or out of range");
        };
        let Ok(timestamp) = parse_integer(timestamp) else {
            return error("ERR value is not an integer or out of range");
        };

        if timestamp <= 0 {
            return integer(usize::from(
                self.database.delete_many(std::slice::from_ref(key)) > 0,
            ));
        }

        match self.database.set_expire_at_unix_ms(key, timestamp as u64) {
            Ok(expired) => integer(usize::from(expired)),
            Err(ExpirationError::OutOfRange) => {
                error("ERR invalid expire time in 'pexpireat' command")
            }
        }
    }

    fn ttl(&self, arguments: &[Frame]) -> Frame {
        let [_, key] = arguments else {
            return wrong_arity("ttl");
        };
        let Some(key) = frame_bytes(key) else {
            return error("ERR invalid argument type");
        };
        Frame::Integer(self.database.ttl(key))
    }

    fn pttl(&self, arguments: &[Frame]) -> Frame {
        let [_, key] = arguments else {
            return wrong_arity("pttl");
        };
        let Some(key) = frame_bytes(key) else {
            return error("ERR invalid argument type");
        };
        Frame::Integer(self.database.pttl(key))
    }

    fn persist(&self, arguments: &[Frame]) -> Frame {
        let [_, key] = arguments else {
            return wrong_arity("persist");
        };
        let Some(key) = frame_bytes(key) else {
            return error("ERR invalid argument type");
        };
        integer(usize::from(self.database.persist(key)))
    }

    fn keys(&self, arguments: &[Frame]) -> Frame {
        let [_, pattern] = arguments else {
            return wrong_arity("keys");
        };
        let Some(pattern) = frame_bytes(pattern) else {
            return error("ERR invalid argument type");
        };
        Frame::Array(Some(
            self.database.keys(pattern).into_iter().map(bulk).collect(),
        ))
    }

    fn scan(&self, arguments: &[Frame]) -> Frame {
        let Some(cursor) = arguments.get(1).and_then(frame_bytes) else {
            return wrong_arity("scan");
        };
        let Ok(cursor) = parse_nonnegative_integer(cursor) else {
            return error("ERR invalid cursor");
        };
        let mut pattern = None;
        let mut type_filter = None;
        let mut count = 10;
        let mut index = 2;
        while index < arguments.len() {
            let (Some(option), Some(value)) = (
                arguments.get(index).and_then(frame_bytes),
                arguments.get(index + 1).and_then(frame_bytes),
            ) else {
                return error("ERR syntax error");
            };
            if option.eq_ignore_ascii_case(b"MATCH") {
                pattern = Some(value.as_ref());
            } else if option.eq_ignore_ascii_case(b"TYPE") {
                type_filter = Some(std::str::from_utf8(value).unwrap_or(""));
            } else if option.eq_ignore_ascii_case(b"COUNT") {
                let Ok(amount) = parse_integer(value) else {
                    return error("ERR value is not an integer or out of range");
                };
                if amount <= 0 {
                    return error("ERR syntax error");
                }
                let Ok(amount) = usize::try_from(amount) else {
                    return error("ERR value is not an integer or out of range");
                };
                count = amount;
            } else {
                return error("ERR syntax error");
            }
            index += 2;
        }
        let page = self.database.scan_keys(cursor, pattern, type_filter, count);
        Frame::Array(Some(vec![
            bulk(Bytes::from(page.next_cursor.to_string())),
            Frame::Array(Some(
                page.keys.into_iter().map(|key| bulk(key.key)).collect(),
            )),
        ]))
    }

    fn increment(&self, arguments: &[Frame], delta: i64, command: &'static str) -> Frame {
        let [_, key] = arguments else {
            return wrong_arity(command);
        };
        let Some(key) = frame_bytes(key) else {
            return error("ERR invalid argument type");
        };
        match self.database.increment(key, delta) {
            Ok(value) => Frame::Integer(value),
            Err(IncrementError::WrongType) => wrong_type_error(),
            Err(IncrementError::NotInteger) => error("ERR value is not an integer or out of range"),
            Err(IncrementError::Overflow) => error("ERR increment or decrement would overflow"),
            Err(IncrementError::InvalidFloat) => error("ERR value is not a valid float"),
            Err(IncrementError::InvalidStreamId | IncrementError::NonIncreasingStreamId) => {
                error("ERR value is not an integer or out of range")
            }
            Err(
                error_value @ (IncrementError::InvalidContext
                | IncrementError::ContextTooLarge
                | IncrementError::ContextDuplicateConflict
                | IncrementError::ContextTokenOverflow),
            ) => storage_error(error_value),
        }
    }

    fn increment_by(&self, arguments: &[Frame]) -> Frame {
        let [_, key, amount] = arguments else {
            return wrong_arity("incrby");
        };
        let (Some(key), Some(amount)) = (frame_bytes(key), frame_bytes(amount)) else {
            return error("ERR value is not an integer or out of range");
        };
        let Ok(amount) = parse_integer(amount) else {
            return error("ERR value is not an integer or out of range");
        };
        match self.database.increment(key, amount) {
            Ok(value) => Frame::Integer(value),
            Err(error) => storage_error(error),
        }
    }

    fn key_type(&self, arguments: &[Frame]) -> Frame {
        let [_, key] = arguments else {
            return wrong_arity("type");
        };
        let Some(key) = frame_bytes(key).cloned() else {
            return error("ERR invalid argument type");
        };
        let kind = self
            .database
            .key_snapshot(&key)
            .map_or("none", |snapshot| snapshot.value.type_name());
        simple_string(kind.as_bytes())
    }

    fn mget(&self, arguments: &[Frame]) -> Frame {
        if arguments.len() < 2 {
            return wrong_arity("mget");
        }
        let Some(keys) = collect_keys(&arguments[1..]) else {
            return error("ERR invalid argument type");
        };
        Frame::Array(Some(
            self.database
                .mget(&keys)
                .into_iter()
                .map(bulk_string)
                .collect(),
        ))
    }

    fn mset(&self, arguments: &[Frame]) -> Frame {
        if arguments.len() < 3 || arguments.len().is_multiple_of(2) {
            return wrong_arity("mset");
        }
        let mut pairs = Vec::with_capacity((arguments.len() - 1) / 2);
        for pair in arguments[1..].chunks(2) {
            let Some(key) = frame_bytes(&pair[0]).cloned() else {
                return error("ERR invalid argument type");
            };
            let Some(value) = frame_bytes(&pair[1]).cloned() else {
                return error("ERR invalid argument type");
            };
            pairs.push((key, value));
        }
        self.database.mset(pairs);
        simple_string(b"OK")
    }

    fn hset(&self, arguments: &[Frame]) -> Frame {
        if arguments.len() < 4 || !arguments.len().is_multiple_of(2) {
            return wrong_arity("hset");
        }
        let Some(key) = frame_bytes(&arguments[1]).cloned() else {
            return error("ERR invalid argument type");
        };
        let mut fields = Vec::with_capacity((arguments.len() - 2) / 2);
        for pair in arguments[2..].chunks(2) {
            let Some(field) = frame_bytes(&pair[0]).cloned() else {
                return error("ERR invalid argument type");
            };
            let Some(value) = frame_bytes(&pair[1]).cloned() else {
                return error("ERR invalid argument type");
            };
            fields.push((field, value));
        }
        match self.database.hset(key, fields) {
            Ok(added) => integer(added),
            Err(error) => storage_error(error),
        }
    }

    fn hget(&self, arguments: &[Frame]) -> Frame {
        let [_, key, field] = arguments else {
            return wrong_arity("hget");
        };
        let (Some(key), Some(field)) = (frame_bytes(key), frame_bytes(field)) else {
            return error("ERR invalid argument type");
        };
        match self.database.hget(key, field) {
            Ok(value) => bulk_string(value),
            Err(error) => storage_error(error),
        }
    }

    fn hdel(&self, arguments: &[Frame]) -> Frame {
        if arguments.len() < 3 {
            return wrong_arity("hdel");
        }
        let Some(key) = frame_bytes(&arguments[1]) else {
            return error("ERR invalid argument type");
        };
        let Some(fields) = collect_keys(&arguments[2..]) else {
            return error("ERR invalid argument type");
        };
        match self.database.hdel(key, &fields) {
            Ok(removed) => integer(removed),
            Err(error) => storage_error(error),
        }
    }

    fn hgetall(&self, arguments: &[Frame]) -> Frame {
        let [_, key] = arguments else {
            return wrong_arity("hgetall");
        };
        let Some(key) = frame_bytes(key) else {
            return error("ERR invalid argument type");
        };
        match self.database.hgetall(key) {
            Ok(fields) => Frame::Array(Some(
                fields
                    .into_iter()
                    .flat_map(|(field, value)| [bulk(field), bulk(value)])
                    .collect(),
            )),
            Err(error) => storage_error(error),
        }
    }

    fn lpush(&self, arguments: &[Frame]) -> Frame {
        self.push_list(arguments, true)
    }

    fn rpush(&self, arguments: &[Frame]) -> Frame {
        self.push_list(arguments, false)
    }

    fn push_list(&self, arguments: &[Frame], push_front: bool) -> Frame {
        let command = if push_front { "lpush" } else { "rpush" };
        if arguments.len() < 3 {
            return wrong_arity(command);
        }
        let Some(key) = frame_bytes(&arguments[1]).cloned() else {
            return error("ERR invalid argument type");
        };
        let Some(values) = collect_keys(&arguments[2..]) else {
            return error("ERR invalid argument type");
        };
        let result = if push_front {
            self.database.lpush(key, values)
        } else {
            self.database.rpush(key, values)
        };
        match result {
            Ok(length) => integer(length),
            Err(error) => storage_error(error),
        }
    }

    fn lpop(&self, arguments: &[Frame]) -> Frame {
        self.pop_list(arguments, true)
    }

    fn rpop(&self, arguments: &[Frame]) -> Frame {
        self.pop_list(arguments, false)
    }

    fn pop_list(&self, arguments: &[Frame], pop_front: bool) -> Frame {
        let command = if pop_front { "lpop" } else { "rpop" };
        let [_, key] = arguments else {
            return wrong_arity(command);
        };
        let Some(key) = frame_bytes(key) else {
            return error("ERR invalid argument type");
        };
        let result = if pop_front {
            self.database.lpop(key)
        } else {
            self.database.rpop(key)
        };
        match result {
            Ok(value) => bulk_string(value),
            Err(error) => storage_error(error),
        }
    }

    fn lrange(&self, arguments: &[Frame]) -> Frame {
        let [_, key, start, stop] = arguments else {
            return wrong_arity("lrange");
        };
        let Some(key) = frame_bytes(key) else {
            return error("ERR invalid argument type");
        };
        let Some(start) = frame_bytes(start) else {
            return error("ERR value is not an integer or out of range");
        };
        let Some(stop) = frame_bytes(stop) else {
            return error("ERR value is not an integer or out of range");
        };
        let (Ok(start), Ok(stop)) = (parse_integer(start), parse_integer(stop)) else {
            return error("ERR value is not an integer or out of range");
        };
        match self.database.lrange(key, start, stop) {
            Ok(values) => Frame::Array(Some(values.into_iter().map(bulk).collect())),
            Err(error) => storage_error(error),
        }
    }

    fn sadd(&self, arguments: &[Frame]) -> Frame {
        self.set_members(arguments, true)
    }

    fn srem(&self, arguments: &[Frame]) -> Frame {
        self.set_members(arguments, false)
    }

    fn set_members(&self, arguments: &[Frame], add: bool) -> Frame {
        let command = if add { "sadd" } else { "srem" };
        if arguments.len() < 3 {
            return wrong_arity(command);
        }
        let Some(key) = frame_bytes(&arguments[1]).cloned() else {
            return error("ERR invalid argument type");
        };
        let Some(members) = collect_keys(&arguments[2..]) else {
            return error("ERR invalid argument type");
        };
        let result = if add {
            self.database.sadd(key, members)
        } else {
            self.database.srem(&key, &members)
        };
        match result {
            Ok(count) => integer(count),
            Err(error) => storage_error(error),
        }
    }

    fn smembers(&self, arguments: &[Frame]) -> Frame {
        let [_, key] = arguments else {
            return wrong_arity("smembers");
        };
        let Some(key) = frame_bytes(key) else {
            return error("ERR invalid argument type");
        };
        match self.database.smembers(key) {
            Ok(members) => Frame::Array(Some(members.into_iter().map(bulk).collect())),
            Err(error) => storage_error(error),
        }
    }

    fn sismember(&self, arguments: &[Frame]) -> Frame {
        let [_, key, member] = arguments else {
            return wrong_arity("sismember");
        };
        let (Some(key), Some(member)) = (frame_bytes(key), frame_bytes(member)) else {
            return error("ERR invalid argument type");
        };
        match self.database.sismember(key, member) {
            Ok(found) => Frame::Integer(i64::from(found)),
            Err(error) => storage_error(error),
        }
    }

    fn zadd(&self, arguments: &[Frame]) -> Frame {
        if arguments.len() < 4 {
            return wrong_arity("zadd");
        }
        let Some(key) = frame_bytes(&arguments[1]).cloned() else {
            return error("ERR invalid argument type");
        };
        let mut options = ZAddOptions::default();
        let mut index = 2;
        while index < arguments.len() {
            let Some(option) = frame_bytes(&arguments[index]) else {
                return error("ERR syntax error");
            };
            let target = if option.eq_ignore_ascii_case(b"NX") {
                &mut options.nx
            } else if option.eq_ignore_ascii_case(b"XX") {
                &mut options.xx
            } else if option.eq_ignore_ascii_case(b"GT") {
                &mut options.gt
            } else if option.eq_ignore_ascii_case(b"LT") {
                &mut options.lt
            } else if option.eq_ignore_ascii_case(b"CH") {
                &mut options.ch
            } else {
                break;
            };
            if *target {
                return error("ERR syntax error");
            }
            *target = true;
            index += 1;
        }
        if (options.nx && options.xx)
            || (options.gt && options.lt)
            || (options.nx && (options.gt || options.lt))
        {
            return error("ERR syntax error");
        }
        if index == arguments.len() || !(arguments.len() - index).is_multiple_of(2) {
            return wrong_arity("zadd");
        }

        let mut members = Vec::with_capacity((arguments.len() - index) / 2);
        while index < arguments.len() {
            let Some(score) = frame_bytes(&arguments[index]) else {
                return error("ERR value is not a valid float");
            };
            let Ok(score) = parse_zset_score(score) else {
                return error("ERR value is not a valid float");
            };
            let Some(member) = arguments.get(index + 1).and_then(frame_bytes).cloned() else {
                return error("ERR invalid argument type");
            };
            members.push((score, member));
            index += 2;
        }
        match self.database.zadd(key, members, options) {
            Ok(changed) => integer(changed),
            Err(error) => storage_error(error),
        }
    }

    fn zrem(&self, arguments: &[Frame]) -> Frame {
        if arguments.len() < 3 {
            return wrong_arity("zrem");
        }
        let Some(key) = frame_bytes(&arguments[1]) else {
            return error("ERR invalid argument type");
        };
        let Some(members) = collect_keys(&arguments[2..]) else {
            return error("ERR invalid argument type");
        };
        match self.database.zrem(key, &members) {
            Ok(removed) => integer(removed),
            Err(error) => storage_error(error),
        }
    }

    fn zscore(&self, arguments: &[Frame]) -> Frame {
        let [_, key, member] = arguments else {
            return wrong_arity("zscore");
        };
        let (Some(key), Some(member)) = (frame_bytes(key), frame_bytes(member)) else {
            return error("ERR invalid argument type");
        };
        match self.database.zscore(key, member) {
            Ok(score) => bulk_string(score.map(format_score)),
            Err(error) => storage_error(error),
        }
    }

    fn zrank(&self, arguments: &[Frame]) -> Frame {
        let [_, key, member] = arguments else {
            return wrong_arity("zrank");
        };
        let (Some(key), Some(member)) = (frame_bytes(key), frame_bytes(member)) else {
            return error("ERR invalid argument type");
        };
        match self.database.zrank(key, member) {
            Ok(Some(rank)) => integer(rank),
            Ok(None) => bulk_string(None),
            Err(error) => storage_error(error),
        }
    }

    fn zrange(&self, arguments: &[Frame]) -> Frame {
        if arguments.len() < 4 {
            return wrong_arity("zrange");
        }
        let (Some(key), Some(start), Some(stop)) = (
            arguments.get(1).and_then(frame_bytes),
            arguments.get(2).and_then(frame_bytes),
            arguments.get(3).and_then(frame_bytes),
        ) else {
            return error("ERR invalid argument type");
        };
        let (Ok(start), Ok(stop)) = (parse_integer(start), parse_integer(stop)) else {
            return error("ERR value is not an integer or out of range");
        };
        let with_scores = match arguments.get(4..) {
            Some([]) | None => false,
            Some([option]) => {
                if frame_bytes(option)
                    .is_some_and(|value| value.eq_ignore_ascii_case(b"WITHSCORES"))
                {
                    true
                } else {
                    return error("ERR syntax error");
                }
            }
            Some(_) => return error("ERR syntax error"),
        };
        match self.database.zrange(key, start, stop) {
            Ok(values) => zset_values_frame(values, with_scores),
            Err(error) => storage_error(error),
        }
    }

    fn zrange_by_score(&self, arguments: &[Frame]) -> Frame {
        if arguments.len() < 4 {
            return wrong_arity("zrangebyscore");
        }
        let Some(key) = frame_bytes(&arguments[1]) else {
            return error("ERR invalid argument type");
        };
        let (Some(minimum), Some(maximum)) = (
            arguments.get(2).and_then(frame_bytes),
            arguments.get(3).and_then(frame_bytes),
        ) else {
            return error("ERR min or max is not a float");
        };
        let (Ok(minimum), Ok(maximum)) = (parse_score_bound(minimum), parse_score_bound(maximum))
        else {
            return error("ERR min or max is not a float");
        };
        let mut with_scores = false;
        let mut limit = None;
        let mut index = 4;
        while index < arguments.len() {
            let Some(option) = frame_bytes(&arguments[index]) else {
                return error("ERR syntax error");
            };
            if option.eq_ignore_ascii_case(b"WITHSCORES") && !with_scores {
                with_scores = true;
                index += 1;
                continue;
            }
            if option.eq_ignore_ascii_case(b"LIMIT")
                && limit.is_none()
                && index + 2 < arguments.len()
            {
                let (Some(offset), Some(count)) = (
                    frame_bytes(&arguments[index + 1]),
                    frame_bytes(&arguments[index + 2]),
                ) else {
                    return error("ERR value is not an integer or out of range");
                };
                let (Ok(offset), Ok(count)) = (parse_integer(offset), parse_integer(count)) else {
                    return error("ERR value is not an integer or out of range");
                };
                let (Ok(offset), Ok(count)) = (usize::try_from(offset), usize::try_from(count))
                else {
                    return error("ERR value is not an integer or out of range");
                };
                limit = Some((offset, count));
                index += 3;
                continue;
            }
            return error("ERR syntax error");
        }
        let minimum = Some(minimum.as_score());
        let maximum = Some(maximum.as_score());
        match self.database.zrange_by_score(key, minimum, maximum, limit) {
            Ok(values) => zset_values_frame(values, with_scores),
            Err(error) => storage_error(error),
        }
    }

    fn zrem_range_by_score(&self, arguments: &[Frame]) -> Frame {
        let [_, key, minimum, maximum] = arguments else {
            return wrong_arity("zremrangebyscore");
        };
        let (Some(key), Some(minimum), Some(maximum)) =
            (frame_bytes(key), frame_bytes(minimum), frame_bytes(maximum))
        else {
            return error("ERR min or max is not a float");
        };
        let (Ok(minimum), Ok(maximum)) = (parse_score_bound(minimum), parse_score_bound(maximum))
        else {
            return error("ERR min or max is not a float");
        };
        let minimum = minimum.as_score();
        let maximum = maximum.as_score();
        match self
            .database
            .zrem_range_by_score(key, Some(minimum), Some(maximum))
        {
            Ok(removed) => integer(removed),
            Err(error) => storage_error(error),
        }
    }

    fn zcard(&self, arguments: &[Frame]) -> Frame {
        let [_, key] = arguments else {
            return wrong_arity("zcard");
        };
        let Some(key) = frame_bytes(key) else {
            return error("ERR invalid argument type");
        };
        match self.database.zcard(key) {
            Ok(length) => integer(length),
            Err(error) => storage_error(error),
        }
    }

    fn xadd(&self, arguments: &[Frame]) -> Frame {
        if arguments.len() < 5 {
            return wrong_arity("xadd");
        }
        let Some(key) = frame_bytes(&arguments[1]).cloned() else {
            return error("ERR invalid argument type");
        };

        let mut index = 2;
        let mut trim = None;
        if frame_bytes(&arguments[index])
            .is_some_and(|option| option.eq_ignore_ascii_case(b"MAXLEN"))
        {
            index += 1;
            let mut approximate = false;
            if let Some(mode) = arguments.get(index).and_then(frame_bytes) {
                if mode.as_ref() == b"~" {
                    approximate = true;
                    index += 1;
                } else if mode.as_ref() == b"=" {
                    index += 1;
                }
            }
            let Some(length) = arguments.get(index).and_then(frame_bytes) else {
                return error("ERR syntax error");
            };
            let Ok(length) = parse_nonnegative_integer(length) else {
                return error("ERR value is not an integer or out of range");
            };
            let Ok(length) = usize::try_from(length) else {
                return error("ERR value is not an integer or out of range");
            };
            trim = Some(if approximate {
                StreamTrim::Approximate(length)
            } else {
                StreamTrim::Exact(length)
            });
            index += 1;
        }

        if index >= arguments.len() || (arguments.len() - index - 1) < 2 {
            return wrong_arity("xadd");
        }
        let Some(id_bytes) = frame_bytes(&arguments[index]) else {
            return error("ERR Invalid stream ID specified as stream command argument");
        };
        let requested_id = if id_bytes.as_ref() == b"*" {
            StreamAddId::Auto
        } else {
            match StreamId::parse(id_bytes) {
                Ok(id) => StreamAddId::Explicit(id),
                Err(error_value) => return storage_error(error_value),
            }
        };
        index += 1;
        if !(arguments.len() - index).is_multiple_of(2) {
            return wrong_arity("xadd");
        }
        let mut fields = Vec::with_capacity((arguments.len() - index) / 2);
        let (pairs, _) = arguments[index..].as_chunks::<2>();
        for [field, value] in pairs {
            let (Some(field), Some(value)) = (frame_bytes(field), frame_bytes(value)) else {
                return error("ERR invalid argument type");
            };
            fields.push((field.clone(), value.clone()));
        }

        match self.database.stream_add(&key, requested_id, fields, trim) {
            Ok(id) => bulk_string(Some(Bytes::from(id.to_string()))),
            Err(StorageError::Overflow) => error("ERR stream ID is out of range"),
            Err(error_value) => storage_error(error_value),
        }
    }

    fn xlen(&self, arguments: &[Frame]) -> Frame {
        let [_, key] = arguments else {
            return wrong_arity("xlen");
        };
        let Some(key) = frame_bytes(key) else {
            return error("ERR invalid argument type");
        };
        match self.database.stream_len(key) {
            Ok(length) => integer(length),
            Err(error_value) => storage_error(error_value),
        }
    }

    fn xrange(&self, arguments: &[Frame]) -> Frame {
        if arguments.len() != 4 && arguments.len() != 6 {
            return wrong_arity("xrange");
        }
        let Some(key) = frame_bytes(&arguments[1]) else {
            return error("ERR invalid argument type");
        };
        let (Some(start_bytes), Some(end_bytes)) =
            (frame_bytes(&arguments[2]), frame_bytes(&arguments[3]))
        else {
            return error("ERR invalid stream ID specified as stream command argument");
        };
        let start = match parse_stream_bound(start_bytes, true) {
            Ok(bound) => bound,
            Err(error_value) => return storage_error(error_value),
        };
        let end = match parse_stream_bound(end_bytes, false) {
            Ok(bound) => bound,
            Err(error_value) => return storage_error(error_value),
        };

        let count = if arguments.len() == 6 {
            if !frame_bytes(&arguments[4])
                .is_some_and(|option| option.eq_ignore_ascii_case(b"COUNT"))
            {
                return error("ERR syntax error");
            }
            let Some(count) = frame_bytes(&arguments[5]) else {
                return error("ERR value is not an integer or out of range");
            };
            let Ok(count) = parse_integer(count) else {
                return error("ERR value is not an integer or out of range");
            };
            if count <= 0 {
                return match self.database.stream_last_id(key) {
                    Ok(Some(_)) => Frame::Array(None),
                    Ok(None) => Frame::Array(Some(Vec::new())),
                    Err(error_value) => storage_error(error_value),
                };
            }
            let Ok(count) = usize::try_from(count) else {
                return error("ERR value is not an integer or out of range");
            };
            Some(count)
        } else {
            None
        };

        match self.database.stream_range(key, start, end, count) {
            Ok(entries) => stream_entries_frame(entries),
            Err(error_value) => storage_error(error_value),
        }
    }

    fn xread(&self, arguments: &[Frame]) -> Frame {
        let parsed = match parse_xread(arguments) {
            Ok(parsed) => parsed,
            Err(error_frame) => return error_frame,
        };
        let cursors = match self.resolve_xread_cursors(&parsed) {
            Ok(cursors) => cursors,
            Err(error_value) => return storage_error(error_value),
        };
        match self.read_xread(&parsed, &cursors) {
            Ok(streams) => xread_frame(streams),
            Err(error_value) => storage_error(error_value),
        }
    }

    fn resolve_xread_cursors(&self, request: &ParsedXRead) -> Result<Vec<StreamId>, StorageError> {
        request
            .keys
            .iter()
            .zip(&request.cursors)
            .map(|(key, cursor)| match cursor {
                XReadCursor::Latest => Ok(self
                    .database
                    .stream_last_id(key)?
                    .unwrap_or(StreamId { ms: 0, seq: 0 })),
                XReadCursor::After(id) => Ok(*id),
            })
            .collect()
    }

    fn read_xread(
        &self,
        request: &ParsedXRead,
        cursors: &[StreamId],
    ) -> Result<Vec<(Bytes, Vec<StreamEntry>)>, StorageError> {
        request
            .keys
            .iter()
            .zip(cursors)
            .map(|(key, cursor)| {
                self.database
                    .stream_read_after(key, *cursor, request.count)
                    .map(|entries| (key.clone(), entries))
            })
            .collect()
    }

    fn start_blocking_xread<'a>(
        &'a self,
        request: &Frame,
        client_addr: Option<SocketAddr>,
    ) -> Option<CommandExecution<'a>> {
        let command = request_command(request)?;
        if !command.eq_ignore_ascii_case(b"XREAD") {
            return None;
        }
        let started = Instant::now();
        let Frame::Array(Some(arguments)) = request else {
            return None;
        };
        let parsed = parse_xread(arguments).ok()?;
        parsed.block?;
        let cursors = match self.resolve_xread_cursors(&parsed) {
            Ok(cursors) => cursors,
            Err(error_value) => {
                let response = storage_error(error_value);
                self.record_execution(
                    Some(command.as_ref()),
                    &response,
                    started.elapsed(),
                    client_addr,
                );
                return Some(CommandExecution::ready(response));
            }
        };

        let subscription = self.database.subscribe_streams(&parsed.keys);
        match self.read_xread(&parsed, &cursors) {
            Ok(streams) if streams.iter().any(|(_, entries)| !entries.is_empty()) => {
                let response = xread_frame(streams);
                self.record_execution(
                    Some(command.as_ref()),
                    &response,
                    started.elapsed(),
                    client_addr,
                );
                Some(CommandExecution::ready(response))
            }
            Err(error_value) => {
                let response = storage_error(error_value);
                self.record_execution(
                    Some(command.as_ref()),
                    &response,
                    started.elapsed(),
                    client_addr,
                );
                Some(CommandExecution::ready(response))
            }
            Ok(_) => {
                let response = Frame::Array(None);
                self.record_execution(Some(command), &response, started.elapsed(), client_addr);
                Some(CommandExecution::disconnect_cancellable(
                    self.wait_for_xread(parsed, cursors, subscription),
                ))
            }
        }
    }

    async fn wait_for_xread<'a>(
        &'a self,
        request: ParsedXRead,
        cursors: Vec<StreamId>,
        subscription: StreamSubscription<'a>,
    ) -> Frame {
        let mut remaining_timeout = request.block.filter(|timeout| *timeout != Duration::ZERO);
        loop {
            let wait_started = Instant::now();
            if let Some(remaining) = remaining_timeout {
                if remaining.is_zero() {
                    return Frame::Array(None);
                }
                let wait_slice = remaining.min(Duration::from_secs(24 * 60 * 60));
                if tokio::time::timeout(wait_slice, subscription.wait())
                    .await
                    .is_err()
                {
                    remaining_timeout = Some(remaining.saturating_sub(wait_started.elapsed()));
                    continue;
                }
                remaining_timeout = Some(remaining.saturating_sub(wait_started.elapsed()));
            } else {
                subscription.wait().await;
            }

            match self.read_xread(&request, &cursors) {
                Ok(streams) if streams.iter().any(|(_, entries)| !entries.is_empty()) => {
                    return xread_frame(streams);
                }
                Ok(_) => {}
                Err(error_value) => return storage_error(error_value),
            }
        }
    }

    async fn execute_with_aof<'a>(
        &'a self,
        request: Frame,
        aof: AofWriterHandle,
        lock: impl Future<Output = OwnedMutexGuard<()>> + Send + 'a,
        client_addr: Option<SocketAddr>,
    ) -> Frame {
        let started = Instant::now();
        let command = request_command(&request).cloned();
        let _write_order = lock.await;
        let original = request.clone();

        if command
            .as_deref()
            .is_some_and(|name| name.eq_ignore_ascii_case(b"BGREWRITEAOF"))
        {
            let response = match request_arguments(&original) {
                Some(arguments) if arguments.len() == 1 => match aof
                    .start_rewrite(Arc::clone(&self.database), Arc::clone(&self.write_order))
                    .await
                {
                    Ok(()) => simple_string(b"Background append only file rewriting started"),
                    Err(crate::persistence::AofError::RewriteAlreadyInProgress) => {
                        error("ERR Background append only file rewriting already in progress")
                    }
                    Err(aof_error) => error(&format!("MISCONF AOF rewrite failed: {aof_error}")),
                },
                Some(_) => wrong_arity("bgrewriteaof"),
                None => error("ERR expected RESP array command"),
            };
            self.record_execution(
                command.as_deref(),
                &response,
                started.elapsed(),
                client_addr,
            );
            return response;
        }

        if let Err(aof_error) = aof
            .capture_rewrite_base(&self.database, &rewrite_keys(&original))
            .await
        {
            let response = error(&format!("MISCONF AOF write failed: {aof_error}"));
            self.record_execution(
                command.as_deref(),
                &response,
                started.elapsed(),
                client_addr,
            );
            return response;
        }

        let (response, set_if_equal_record) = if command
            .as_deref()
            .is_some_and(|name| name.eq_ignore_ascii_case(b"SETIFEQ"))
        {
            match request_arguments(&original) {
                Some(arguments) => self.set_if_equal_with_record(arguments),
                None => (error("ERR expected RESP array command"), None),
            }
        } else {
            (self.dispatch(request), None)
        };
        let evicted_keys = self.database.take_aof_evicted_keys();
        let mut records = if command
            .as_deref()
            .is_some_and(|name| name.eq_ignore_ascii_case(b"SETIFEQ"))
        {
            set_if_equal_record.into_iter().collect::<Vec<_>>()
        } else {
            self.persistence_record(&original, &response)
                .into_iter()
                .collect::<Vec<_>>()
        };
        records.extend(
            evicted_keys
                .into_iter()
                .map(|key| array_of_bulk(vec![Bytes::from_static(b"DEL"), key])),
        );
        if records.is_empty() {
            self.record_replication(&original, &response);
            self.record_execution(
                command.as_deref(),
                &response,
                started.elapsed(),
                client_addr,
            );
            return response;
        }
        let mut response = response;
        for record in records {
            if let Err(aof_error) = aof.append(&record).await {
                response = error(&format!("MISCONF AOF write failed: {aof_error}"));
                break;
            }
            self.append_replication_record(&record);
        }
        self.record_execution(
            command.as_deref(),
            &response,
            started.elapsed(),
            client_addr,
        );
        response
    }

    fn persistence_record(&self, request: &Frame, response: &Frame) -> Option<Frame> {
        if !is_successful_mutation(request, response) {
            return None;
        }
        let arguments = match request {
            Frame::Array(Some(arguments)) => arguments,
            _ => return Some(request.clone()),
        };
        let command = arguments.first().and_then(frame_bytes)?;
        if command.eq_ignore_ascii_case(b"XADD") {
            let Frame::BulkString(Some(generated_id)) = response else {
                return None;
            };
            let id_index = xadd_id_argument_index(arguments)?;
            let mut canonical_arguments = arguments.clone();
            *canonical_arguments.get_mut(id_index)? = bulk(generated_id.clone());
            return Some(Frame::Array(Some(canonical_arguments)));
        }
        if command.eq_ignore_ascii_case(b"SET") {
            let key = frame_bytes(arguments.get(1)?)?.clone();
            let value = frame_bytes(arguments.get(2)?)?.clone();
            if set_has_expiration(arguments) {
                return Some(match self.database.expire_at_unix_ms(&key) {
                    Some(deadline) => array_of_bulk(vec![
                        Bytes::from_static(b"SET"),
                        key,
                        value,
                        Bytes::from_static(b"PXAT"),
                        Bytes::from(deadline.to_string()),
                    ]),
                    None => array_of_bulk(vec![Bytes::from_static(b"DEL"), key]),
                });
            }
            return Some(array_of_bulk(vec![Bytes::from_static(b"SET"), key, value]));
        }
        if command.eq_ignore_ascii_case(b"DELIFEQ") {
            let key = frame_bytes(arguments.get(1)?)?.clone();
            return Some(array_of_bulk(vec![Bytes::from_static(b"DEL"), key]));
        }
        if command.eq_ignore_ascii_case(b"ZADD") {
            return Some(request.clone());
        }
        if command.eq_ignore_ascii_case(b"AI.MSG.ADD")
            || command.eq_ignore_ascii_case(b"AI.SUMMARY.SET")
        {
            let session_key = frame_bytes(arguments.get(1)?)?;
            let internal_key = context_internal_key(session_key);
            if arguments
                .get(7)
                .and_then(frame_bytes)?
                .eq_ignore_ascii_case(b"PXAT")
            {
                return Some(request.clone());
            }
            if !arguments
                .get(7)
                .and_then(frame_bytes)
                .is_some_and(|ttl| ttl.as_ref() == b"0")
            {
                let Some(deadline) = self.database.expire_at_unix_ms(&internal_key) else {
                    return Some(request.clone());
                };
                let mut canonical_arguments = arguments
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| *index != 7)
                    .map(|(_, argument)| argument.clone())
                    .collect::<Vec<_>>();
                canonical_arguments.insert(7, bulk(Bytes::from_static(b"PXAT")));
                canonical_arguments.insert(8, bulk(Bytes::from(deadline.to_string())));
                return Some(Frame::Array(Some(canonical_arguments)));
            }
            return Some(request.clone());
        }
        if command.eq_ignore_ascii_case(b"AI.LEASE.ACQUIRE")
            || command.eq_ignore_ascii_case(b"AI.LEASE.RENEW")
        {
            let ttl_index = if command.eq_ignore_ascii_case(b"AI.LEASE.ACQUIRE") {
                3
            } else {
                4
            };
            let resource = frame_bytes(arguments.get(1)?)?;
            if arguments
                .get(ttl_index)
                .and_then(frame_bytes)?
                .eq_ignore_ascii_case(b"PXAT")
            {
                return Some(request.clone());
            }
            let lease_key = lease_internal_key(resource);
            let Some(deadline) = self.database.expire_at_unix_ms(&lease_key) else {
                return Some(request.clone());
            };
            let mut canonical_arguments = arguments.clone();
            *canonical_arguments.get_mut(ttl_index)? = bulk(Bytes::from_static(b"PXAT"));
            canonical_arguments.insert(ttl_index + 1, bulk(Bytes::from(deadline.to_string())));
            return Some(Frame::Array(Some(canonical_arguments)));
        }
        if command.eq_ignore_ascii_case(b"AI.IDEMPOTENCY.START")
            || command.eq_ignore_ascii_case(b"AI.IDEMPOTENCY.COMPLETE")
        {
            let ttl_index = 3;
            if arguments
                .get(ttl_index)
                .and_then(frame_bytes)?
                .eq_ignore_ascii_case(b"PXAT")
            {
                return Some(request.clone());
            }
            let request_id = frame_bytes(arguments.get(1)?)?;
            let idempotency_key = idempotency_internal_key(request_id);
            let Some(deadline) = self.database.expire_at_unix_ms(&idempotency_key) else {
                return Some(request.clone());
            };
            let mut canonical_arguments = arguments.clone();
            *canonical_arguments.get_mut(ttl_index)? = bulk(Bytes::from_static(b"PXAT"));
            canonical_arguments.insert(ttl_index + 1, bulk(Bytes::from(deadline.to_string())));
            return Some(Frame::Array(Some(canonical_arguments)));
        }
        if command.eq_ignore_ascii_case(b"AI.RUN.START") {
            let ttl_index = 3;
            if arguments
                .get(ttl_index)
                .and_then(frame_bytes)?
                .eq_ignore_ascii_case(b"PXAT")
            {
                return Some(request.clone());
            }
            let run_id = frame_bytes(arguments.get(1)?)?;
            let run_key = run_internal_key(run_id);
            let Some(deadline) = self.database.expire_at_unix_ms(&run_key) else {
                return Some(request.clone());
            };
            let mut canonical_arguments = arguments.clone();
            *canonical_arguments.get_mut(ttl_index)? = bulk(Bytes::from_static(b"PXAT"));
            canonical_arguments.insert(ttl_index + 1, bulk(Bytes::from(deadline.to_string())));
            return Some(Frame::Array(Some(canonical_arguments)));
        }
        if command.eq_ignore_ascii_case(b"EXPIRE") || command.eq_ignore_ascii_case(b"PEXPIRE") {
            let key = frame_bytes(arguments.get(1)?)?.clone();
            return Some(match self.database.expire_at_unix_ms(&key) {
                Some(deadline) => array_of_bulk(vec![
                    Bytes::from_static(b"PEXPIREAT"),
                    key,
                    Bytes::from(deadline.to_string()),
                ]),
                None => array_of_bulk(vec![Bytes::from_static(b"DEL"), key]),
            });
        }
        Some(request.clone())
    }
}

impl CommandExecutor for Dispatcher {
    fn execute(&self, request: Frame) -> CommandExecution<'_> {
        self.execute_with_client_addr(request, None)
    }

    fn execute_with_client_addr(
        &self,
        request: Frame,
        client_addr: Option<SocketAddr>,
    ) -> CommandExecution<'_> {
        if let Some(execution) = self.start_blocking_xread(&request, client_addr) {
            return execution;
        }
        let Some(aof) = self.aof.clone() else {
            return CommandExecution::ready(
                self.execute_recorded_with_client_addr(request, client_addr),
            );
        };
        if is_write_command(&request) {
            let write_order = Arc::clone(&self.write_order);
            let lock: Pin<Box<dyn Future<Output = OwnedMutexGuard<()>> + Send>> =
                match Arc::clone(&write_order).try_lock_owned() {
                    Ok(guard) => Box::pin(async move { guard }),
                    Err(_) => Box::pin(write_order.lock_owned()),
                };
            CommandExecution::pending(self.execute_with_aof(request, aof, lock, client_addr))
        } else {
            CommandExecution::ready(self.execute_recorded_with_client_addr(request, client_addr))
        }
    }
}

fn parse_context_expiration(
    arguments: &[Frame],
    index: usize,
) -> Result<(Option<Duration>, usize), Frame> {
    let Some(value) = arguments.get(index).and_then(frame_bytes) else {
        return Err(error("ERR invalid context TTL"));
    };
    if value.eq_ignore_ascii_case(b"PXAT") {
        let Some(deadline) = arguments.get(index + 1).and_then(frame_bytes) else {
            return Err(error("ERR invalid context TTL"));
        };
        let Ok(deadline) = parse_nonnegative_integer(deadline) else {
            return Err(error("ERR invalid context TTL"));
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_millis() as u64)
            .unwrap_or(u64::MAX);
        if deadline <= now {
            return Err(error("ERR invalid context TTL"));
        }
        return Ok((
            Some(Duration::from_millis(deadline.saturating_sub(now))),
            index + 2,
        ));
    }
    let Ok(seconds) = parse_nonnegative_integer(value) else {
        return Err(error("ERR invalid context TTL"));
    };
    if seconds == 0 {
        return Ok((None, index + 1));
    }
    Ok((Some(Duration::from_secs(seconds)), index + 1))
}

fn parse_restore_expiration(
    arguments: &[Frame],
    index: usize,
) -> Result<(Option<Duration>, usize, bool), Frame> {
    let Some(value) = arguments.get(index).and_then(frame_bytes) else {
        return Err(error("ERR invalid context TTL"));
    };
    if value.eq_ignore_ascii_case(b"PXAT") {
        let Some(deadline) = arguments.get(index + 1).and_then(frame_bytes) else {
            return Err(error("ERR invalid context TTL"));
        };
        let Ok(deadline) = parse_nonnegative_integer(deadline) else {
            return Err(error("ERR invalid context TTL"));
        };
        let now = current_unix_time_ms();
        if deadline <= now {
            return Ok((None, index + 2, true));
        }
        return Ok((
            Some(Duration::from_millis(deadline.saturating_sub(now))),
            index + 2,
            false,
        ));
    }
    parse_context_expiration(arguments, index)
        .map(|(expiration, next_index)| (expiration, next_index, false))
}

fn parse_lease_expiration(
    arguments: &[Frame],
    index: usize,
) -> Result<(Option<Duration>, usize), Frame> {
    parse_context_expiration(arguments, index)
}

fn parse_idempotency_expiration(
    arguments: &[Frame],
    index: usize,
) -> Result<(Option<Duration>, usize), Frame> {
    parse_context_expiration(arguments, index)
}

fn current_unix_time_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis().try_into().unwrap_or(u64::MAX))
        .unwrap_or(0)
}

fn render_context_window(
    context: &SessionContext,
    max_tokens: u64,
    strategy: &Bytes,
    _limits: ResourceLimits,
) -> Frame {
    let summary_recent = strategy.eq_ignore_ascii_case(b"summary_recent");
    let mut token_count = 0u64;
    let mut truncated = false;
    let mut messages = Vec::new();
    let mut evidence_ids = Vec::<Bytes>::new();
    let summary_version = context
        .summary
        .as_ref()
        .map_or(0, |summary| summary.version);

    if summary_recent {
        if let Some(summary) = &context.summary {
            if summary.token_count <= max_tokens {
                token_count = token_count.saturating_add(summary.token_count);
                messages.push(context_summary_frame(summary));
                extend_unique(&mut evidence_ids, &summary.covered_ids);
            } else {
                truncated = true;
            }
        }
    }

    let mut selected = Vec::new();
    let mut selected_tokens = token_count;
    for message in context.messages.iter().rev() {
        if summary_recent
            && context.summary.as_ref().is_some_and(|summary| {
                summary
                    .covered_ids
                    .iter()
                    .any(|covered| covered == &message.message_id)
            })
        {
            continue;
        }
        if selected_tokens.saturating_add(message.token_count) > max_tokens {
            truncated = true;
            continue;
        }
        selected_tokens = selected_tokens.saturating_add(message.token_count);
        selected.push(message);
    }
    let eligible_message_count = context
        .messages
        .iter()
        .filter(|message| {
            !summary_recent
                || !context.summary.as_ref().is_some_and(|summary| {
                    summary
                        .covered_ids
                        .iter()
                        .any(|covered| covered == &message.message_id)
                })
        })
        .count();
    if selected.len() < eligible_message_count {
        truncated = true;
    }
    selected.reverse();
    for message in selected {
        token_count = token_count.saturating_add(message.token_count);
        extend_unique(&mut evidence_ids, &message.evidence_ids);
        messages.push(context_message_frame(message));
    }
    Frame::Array(Some(vec![
        Frame::Array(Some(messages)),
        Frame::Integer(i64::try_from(token_count).unwrap_or(i64::MAX)),
        Frame::Integer(if truncated { 1 } else { 0 }),
        Frame::Array(Some(evidence_ids.into_iter().map(bulk).collect())),
        Frame::Integer(i64::try_from(summary_version).unwrap_or(i64::MAX)),
    ]))
}

fn context_message_frame(message: &ContextMessage) -> Frame {
    Frame::Array(Some(vec![
        bulk(message.message_id.clone()),
        Frame::Integer(i64::try_from(message.sequence).unwrap_or(i64::MAX)),
        bulk(message.role.clone()),
        bulk(message.content.clone()),
        Frame::Integer(i64::try_from(message.token_count).unwrap_or(i64::MAX)),
        Frame::Integer(i64::from(message.importance_micros)),
        Frame::Array(Some(
            message.evidence_ids.iter().cloned().map(bulk).collect(),
        )),
        bulk(message.metadata.clone()),
    ]))
}

fn context_summary_frame(summary: &ContextSummary) -> Frame {
    Frame::Array(Some(vec![
        bulk(summary.summary_id.clone()),
        Frame::Integer(0),
        bulk(Bytes::from_static(b"summary")),
        bulk(summary.content.clone()),
        Frame::Integer(i64::try_from(summary.token_count).unwrap_or(i64::MAX)),
        Frame::Integer(1_000_000),
        Frame::Array(Some(
            summary.covered_ids.iter().cloned().map(bulk).collect(),
        )),
        bulk(Bytes::new()),
    ]))
}

fn extend_unique(target: &mut Vec<Bytes>, values: &[Bytes]) {
    for value in values {
        if !target.iter().any(|existing| existing == value) {
            target.push(value.clone());
        }
    }
}

fn context_storage_error(error_value: ContextError) -> StorageError {
    match error_value {
        ContextError::Malformed => StorageError::InvalidContext,
        ContextError::TooLarge => StorageError::ContextTooLarge,
        ContextError::DuplicateConflict => StorageError::ContextDuplicateConflict,
        ContextError::TokenOverflow => StorageError::ContextTokenOverflow,
    }
}

fn context_error_frame(error_value: ContextError) -> Frame {
    context_storage_frame(SetIfEqualError::Storage(context_storage_error(error_value)))
}

fn context_storage_frame(error_value: SetIfEqualError) -> Frame {
    match error_value {
        SetIfEqualError::Storage(error_value) => storage_error(error_value),
        SetIfEqualError::Expiration(_) => error("ERR context TTL is out of range"),
    }
}

fn lease_status_frame(updated: bool, fence_token: u64, ttl_ms: i64) -> Frame {
    Frame::Array(Some(vec![
        Frame::Integer(if updated { 1 } else { 0 }),
        Frame::Integer(i64::try_from(fence_token).unwrap_or(i64::MAX)),
        Frame::Integer(ttl_ms.max(0)),
    ]))
}

fn lease_error_frame(error_value: LeaseError) -> Frame {
    match error_value {
        LeaseError::Malformed => error("ERR malformed Rudis lease value"),
        LeaseError::TooLarge => {
            error("ERR Rudis lease value exceeds the configured resource limit")
        }
    }
}

fn validate_idempotency_field(value: &[u8], max_bytes: usize, field: &str) -> Result<(), Frame> {
    if value.is_empty() || value.len() > max_bytes {
        return Err(error(&format!(
            "ERR idempotency {field} exceeds the configured resource limit"
        )));
    }
    Ok(())
}

fn idempotency_status_frame(created: bool, value: &IdempotencyValue) -> Frame {
    Frame::Array(Some(vec![
        Frame::Integer(if created { 1 } else { 0 }),
        bulk(Bytes::from_static(if value.is_completed() {
            b"completed"
        } else {
            b"started"
        })),
        bulk(value.fingerprint.clone()),
        value
            .result_hash
            .clone()
            .map_or(Frame::BulkString(None), bulk),
    ]))
}

fn idempotency_get_frame(value: &IdempotencyValue) -> Frame {
    Frame::Array(Some(vec![
        bulk(Bytes::from_static(if value.is_completed() {
            b"completed"
        } else {
            b"started"
        })),
        bulk(value.fingerprint.clone()),
        value
            .result_hash
            .clone()
            .map_or(Frame::BulkString(None), bulk),
    ]))
}

fn idempotency_error_frame(error_value: IdempotencyError) -> Frame {
    match error_value {
        IdempotencyError::Malformed => error("ERR malformed Rudis idempotency value"),
        IdempotencyError::TooLarge => {
            error("ERR Rudis idempotency value exceeds the configured resource limit")
        }
    }
}

fn idempotency_storage_frame(error_value: SetIfEqualError) -> Frame {
    match error_value {
        SetIfEqualError::Storage(StorageError::InvalidContext) => {
            error("ERR malformed Rudis idempotency value")
        }
        SetIfEqualError::Storage(StorageError::ContextTooLarge) => {
            error("ERR Rudis idempotency value exceeds the configured resource limit")
        }
        SetIfEqualError::Storage(StorageError::ContextDuplicateConflict) => {
            error("ERR idempotency request conflicts with existing value")
        }
        SetIfEqualError::Storage(error_value) => storage_error(error_value),
        SetIfEqualError::Expiration(_) => error("ERR idempotency TTL is out of range"),
    }
}

fn validate_run_identifier(value: &[u8], max_bytes: usize, field: &str) -> Result<(), Frame> {
    if value.is_empty() || value.len() > max_bytes {
        return Err(error(&format!(
            "ERR run {field} exceeds the configured resource limit"
        )));
    }
    Ok(())
}

fn is_run_state(value: &[u8]) -> bool {
    matches!(
        value,
        b"created"
            | b"running"
            | b"waiting_tool"
            | b"waiting_approval"
            | b"completed"
            | b"failed"
            | b"cancelled"
    )
}

fn run_state_transition_allowed(current: &[u8], next: &[u8]) -> bool {
    if current == next {
        return true;
    }
    match current {
        b"created" => next == b"running" || next == b"cancelled",
        b"running" | b"waiting_tool" | b"waiting_approval" => matches!(
            next,
            b"running"
                | b"waiting_tool"
                | b"waiting_approval"
                | b"completed"
                | b"failed"
                | b"cancelled"
        ),
        b"completed" | b"failed" | b"cancelled" => false,
        _ => false,
    }
}

fn run_start_frame(created: bool, value: &RunStateValue) -> Frame {
    Frame::Array(Some(vec![
        Frame::Integer(if created { 1 } else { 0 }),
        bulk(value.state.clone()),
        bulk(value.agent_type.clone()),
        bulk(value.metadata.clone()),
    ]))
}

fn run_state_frame(updated: bool, value: &RunStateValue) -> Frame {
    Frame::Array(Some(vec![
        Frame::Integer(if updated { 1 } else { 0 }),
        bulk(value.state.clone()),
        bulk(value.metadata.clone()),
    ]))
}

fn run_get_frame(value: &RunStateValue) -> Frame {
    Frame::Array(Some(vec![
        bulk(value.state.clone()),
        bulk(value.agent_type.clone()),
        bulk(value.metadata.clone()),
    ]))
}

fn run_error_frame(error_value: RunStateError) -> Frame {
    match error_value {
        RunStateError::Malformed => error("ERR malformed Rudis run value"),
        RunStateError::TooLarge => {
            error("ERR Rudis run value exceeds the configured resource limit")
        }
    }
}

fn run_storage_error(error_value: RunStateError) -> StorageError {
    match error_value {
        RunStateError::Malformed => StorageError::InvalidContext,
        RunStateError::TooLarge => StorageError::ContextTooLarge,
    }
}

fn run_storage_frame(error_value: SetIfEqualError) -> Frame {
    match error_value {
        SetIfEqualError::Storage(StorageError::InvalidContext) => {
            error("ERR malformed Rudis run value")
        }
        SetIfEqualError::Storage(StorageError::ContextTooLarge) => {
            error("ERR Rudis run value exceeds the configured resource limit")
        }
        SetIfEqualError::Storage(StorageError::ContextDuplicateConflict) => {
            error("ERR invalid run state transition or conflicting run")
        }
        SetIfEqualError::Storage(error_value) => storage_error(error_value),
        SetIfEqualError::Expiration(_) => error("ERR run TTL is out of range"),
    }
}

fn lease_storage_frame(error_value: SetIfEqualError) -> Frame {
    match error_value {
        SetIfEqualError::Storage(StorageError::InvalidContext) => {
            error("ERR malformed Rudis lease value")
        }
        SetIfEqualError::Storage(StorageError::ContextTooLarge) => {
            error("ERR Rudis lease value exceeds the configured resource limit")
        }
        SetIfEqualError::Storage(StorageError::ContextTokenOverflow) => {
            error("ERR lease fencing token would overflow")
        }
        SetIfEqualError::Storage(error_value) => storage_error(error_value),
        SetIfEqualError::Expiration(_) => error("ERR lease TTL is out of range"),
    }
}

fn frame_bytes(frame: &Frame) -> Option<&Bytes> {
    match frame {
        Frame::BulkString(Some(bytes)) | Frame::SimpleString(bytes) => Some(bytes),
        _ => None,
    }
}

fn collect_keys(arguments: &[Frame]) -> Option<Vec<Bytes>> {
    arguments
        .iter()
        .map(|frame| frame_bytes(frame).cloned())
        .collect()
}

fn rewrite_keys(request: &Frame) -> Vec<Bytes> {
    let Some(arguments) = request_arguments(request) else {
        return Vec::new();
    };
    let Some(command) = request_command(request) else {
        return Vec::new();
    };

    if command.eq_ignore_ascii_case(b"DEL") {
        return arguments[1..]
            .iter()
            .filter_map(|argument| frame_bytes(argument).cloned())
            .collect();
    }
    if command.eq_ignore_ascii_case(b"MSET") {
        return arguments[1..]
            .iter()
            .step_by(2)
            .filter_map(|argument| frame_bytes(argument).cloned())
            .collect();
    }
    if command.eq_ignore_ascii_case(b"AI.MSG.ADD")
        || command.eq_ignore_ascii_case(b"AI.SUMMARY.SET")
    {
        return arguments
            .get(1)
            .and_then(frame_bytes)
            .map(|key| vec![context_internal_key(key)])
            .unwrap_or_default();
    }
    if command.eq_ignore_ascii_case(b"AI.LEASE.ACQUIRE")
        || command.eq_ignore_ascii_case(b"AI.LEASE.RENEW")
        || command.eq_ignore_ascii_case(b"AI.LEASE.RELEASE")
    {
        let Some(resource) = arguments.get(1).and_then(frame_bytes) else {
            return Vec::new();
        };
        let mut keys = vec![lease_internal_key(resource)];
        if command.eq_ignore_ascii_case(b"AI.LEASE.ACQUIRE") {
            keys.push(lease_sequence_internal_key(resource));
        }
        return keys;
    }
    if command.eq_ignore_ascii_case(b"AI.IDEMPOTENCY.START")
        || command.eq_ignore_ascii_case(b"AI.IDEMPOTENCY.COMPLETE")
    {
        return arguments
            .get(1)
            .and_then(frame_bytes)
            .map(|request_id| vec![idempotency_internal_key(request_id)])
            .unwrap_or_default();
    }
    if command.eq_ignore_ascii_case(b"AI.RUN.START")
        || command.eq_ignore_ascii_case(b"AI.RUN.STATE")
        || command.eq_ignore_ascii_case(b"AI.RUN.CANCEL")
    {
        return arguments
            .get(1)
            .and_then(frame_bytes)
            .map(|run_id| vec![run_internal_key(run_id)])
            .unwrap_or_default();
    }
    if is_write_command(request) && !command.eq_ignore_ascii_case(b"BGREWRITEAOF") {
        return arguments
            .get(1)
            .and_then(frame_bytes)
            .cloned()
            .into_iter()
            .collect();
    }
    Vec::new()
}

fn parse_integer(bytes: &[u8]) -> Result<i64, ()> {
    crate::storage::parse_integer(bytes).map_err(|_| ())
}

fn parse_nonnegative_integer(bytes: &[u8]) -> Result<u64, ()> {
    if bytes.is_empty() || !bytes.iter().all(u8::is_ascii_digit) {
        return Err(());
    }
    std::str::from_utf8(bytes)
        .map_err(|_| ())?
        .parse::<u64>()
        .map_err(|_| ())
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum ZSetRangeBound {
    NegativeInfinity,
    Finite(f64),
    PositiveInfinity,
}

impl ZSetRangeBound {
    fn as_score(self) -> f64 {
        match self {
            Self::NegativeInfinity => f64::NEG_INFINITY,
            Self::Finite(score) => score,
            Self::PositiveInfinity => f64::INFINITY,
        }
    }
}

fn parse_zset_score(bytes: &[u8]) -> Result<f64, ()> {
    let score = std::str::from_utf8(bytes)
        .map_err(|_| ())?
        .parse::<f64>()
        .map_err(|_| ())?;
    if score.is_nan() {
        return Err(());
    }
    Ok(if score == 0.0 { 0.0 } else { score })
}

fn parse_score_bound(bytes: &[u8]) -> Result<ZSetRangeBound, ()> {
    if bytes.eq_ignore_ascii_case(b"-inf") {
        return Ok(ZSetRangeBound::NegativeInfinity);
    }
    if bytes.eq_ignore_ascii_case(b"+inf") || bytes.eq_ignore_ascii_case(b"inf") {
        return Ok(ZSetRangeBound::PositiveInfinity);
    }
    let score = parse_zset_score(bytes)?;
    if score.is_finite() {
        Ok(ZSetRangeBound::Finite(score))
    } else {
        Err(())
    }
}

fn format_score(score: f64) -> Bytes {
    Bytes::from(score.to_string())
}

fn zset_values_frame(values: Vec<(Bytes, f64)>, with_scores: bool) -> Frame {
    let mut frames =
        Vec::with_capacity(values.len().saturating_mul(if with_scores { 2 } else { 1 }));
    for (member, score) in values {
        frames.push(bulk(member));
        if with_scores {
            frames.push(bulk(format_score(score)));
        }
    }
    Frame::Array(Some(frames))
}

fn parse_xread(arguments: &[Frame]) -> Result<ParsedXRead, Frame> {
    let mut count = None;
    let mut block = None;
    let mut index = 1;
    let mut saw_count = false;
    let mut saw_block = false;
    while index < arguments.len() {
        let Some(option) = frame_bytes(&arguments[index]) else {
            return Err(error("ERR syntax error"));
        };
        if option.eq_ignore_ascii_case(b"STREAMS") {
            index += 1;
            break;
        }
        if option.eq_ignore_ascii_case(b"COUNT") {
            if saw_count || index + 1 >= arguments.len() {
                return Err(error("ERR syntax error"));
            }
            let Some(value) = frame_bytes(&arguments[index + 1]) else {
                return Err(error("ERR value is not an integer or out of range"));
            };
            let Ok(value) = parse_integer(value) else {
                return Err(error("ERR value is not an integer or out of range"));
            };
            let Ok(value) = usize::try_from(value.max(0)) else {
                return Err(error("ERR value is not an integer or out of range"));
            };
            count = (value > 0).then_some(value);
            saw_count = true;
            index += 2;
            continue;
        }
        if option.eq_ignore_ascii_case(b"BLOCK") {
            if saw_block || index + 1 >= arguments.len() {
                return Err(error("ERR syntax error"));
            }
            let Some(value) = frame_bytes(&arguments[index + 1]) else {
                return Err(error("ERR timeout is not a valid integer"));
            };
            let Ok(value) = parse_nonnegative_integer(value) else {
                return Err(error("ERR timeout is not a valid integer"));
            };
            block = Some(Duration::from_millis(value));
            saw_block = true;
            index += 2;
            continue;
        }
        return Err(error("ERR syntax error"));
    }

    let remaining = arguments.len().saturating_sub(index);
    if remaining < 2 || !remaining.is_multiple_of(2) {
        return Err(error("ERR syntax error"));
    }
    let stream_count = remaining / 2;
    let mut keys = Vec::with_capacity(stream_count);
    for key in &arguments[index..index + stream_count] {
        let Some(key) = frame_bytes(key) else {
            return Err(error("ERR invalid argument type"));
        };
        keys.push(key.clone());
    }
    let mut cursors = Vec::with_capacity(stream_count);
    for id in &arguments[index + stream_count..] {
        let Some(id) = frame_bytes(id) else {
            return Err(error(
                "ERR invalid stream ID specified as stream command argument",
            ));
        };
        if id.as_ref() == b"$" {
            cursors.push(XReadCursor::Latest);
        } else {
            let Ok(id) = parse_xread_id(id) else {
                return Err(error(
                    "ERR Invalid stream ID specified as stream command argument",
                ));
            };
            cursors.push(XReadCursor::After(id));
        }
    }
    Ok(ParsedXRead {
        keys,
        cursors,
        count,
        block,
    })
}

fn parse_xread_id(bytes: &[u8]) -> Result<StreamId, StorageError> {
    if !bytes.contains(&b'-') {
        let ms = parse_nonnegative_integer(bytes).map_err(|_| StorageError::InvalidStreamId)?;
        return Ok(StreamId { ms, seq: 0 });
    }
    StreamId::parse(bytes)
}

fn parse_stream_bound(bytes: &[u8], is_start: bool) -> Result<StreamBound, StorageError> {
    if bytes == b"-" {
        return Ok(StreamBound::Min);
    }
    if bytes == b"+" {
        return Ok(StreamBound::Max);
    }
    if let Some(exclusive_id) = bytes.strip_prefix(b"(") {
        let id = StreamId::parse(exclusive_id)?;
        return Ok(if is_start {
            successor_stream_bound(id)
        } else {
            predecessor_stream_bound(id)
        });
    }
    StreamId::parse(bytes).map(StreamBound::Inclusive)
}

fn predecessor_stream_bound(id: StreamId) -> StreamBound {
    if id.seq > 0 {
        return StreamBound::Inclusive(StreamId {
            ms: id.ms,
            seq: id.seq - 1,
        });
    }
    if id.ms > 0 {
        return StreamBound::Inclusive(StreamId {
            ms: id.ms - 1,
            seq: u64::MAX,
        });
    }
    StreamBound::Min
}

fn successor_stream_bound(id: StreamId) -> StreamBound {
    if let Some(seq) = id.seq.checked_add(1) {
        return StreamBound::Inclusive(StreamId { ms: id.ms, seq });
    }
    if let Some(ms) = id.ms.checked_add(1) {
        return StreamBound::Inclusive(StreamId { ms, seq: 0 });
    }
    StreamBound::Max
}

fn stream_entries_frame(entries: Vec<StreamEntry>) -> Frame {
    Frame::Array(Some(entries.into_iter().map(stream_entry_frame).collect()))
}

fn stream_entry_frame(entry: StreamEntry) -> Frame {
    let fields = Frame::Array(Some(
        entry
            .fields
            .into_iter()
            .flat_map(|(field, value)| [bulk(field), bulk(value)])
            .collect(),
    ));
    Frame::Array(Some(vec![bulk(Bytes::from(entry.id.to_string())), fields]))
}

fn xread_frame(streams: Vec<(Bytes, Vec<StreamEntry>)>) -> Frame {
    let streams = streams
        .into_iter()
        .filter(|(_, entries)| !entries.is_empty())
        .map(|(key, entries)| Frame::Array(Some(vec![bulk(key), stream_entries_frame(entries)])))
        .collect::<Vec<_>>();
    if streams.is_empty() {
        Frame::Array(None)
    } else {
        Frame::Array(Some(streams))
    }
}

fn is_write_command(request: &Frame) -> bool {
    let Some(command) = request_command(request) else {
        return false;
    };

    [
        b"SET".as_slice(),
        b"DELIFEQ",
        b"SETIFEQ",
        b"DEL",
        b"EXPIRE",
        b"PEXPIRE",
        b"PEXPIREAT",
        b"PERSIST",
        b"INCR",
        b"INCRBY",
        b"DECR",
        b"MSET",
        b"HSET",
        b"HDEL",
        b"LPUSH",
        b"RPUSH",
        b"LPOP",
        b"RPOP",
        b"SADD",
        b"SREM",
        b"ZADD",
        b"ZREM",
        b"ZREMRANGEBYSCORE",
        b"XADD",
        b"AI.MSG.ADD",
        b"AI.SUMMARY.SET",
        b"AI.CONTEXT.RESTORE",
        b"AI.LEASE.ACQUIRE",
        b"AI.LEASE.RENEW",
        b"AI.LEASE.RELEASE",
        b"AI.LEASE.RESTORE",
        b"AI.IDEMPOTENCY.START",
        b"AI.IDEMPOTENCY.COMPLETE",
        b"AI.IDEMPOTENCY.RESTORE",
        b"AI.RUN.START",
        b"AI.RUN.STATE",
        b"AI.RUN.CANCEL",
        b"AI.RUN.RESTORE",
        b"BGREWRITEAOF",
    ]
    .iter()
    .any(|name| command.eq_ignore_ascii_case(name))
}

fn set_has_expiration(arguments: &[Frame]) -> bool {
    arguments.get(3..).is_some_and(|options| {
        options.iter().any(|argument| {
            frame_bytes(argument).is_some_and(|option| {
                option.eq_ignore_ascii_case(b"EX")
                    || option.eq_ignore_ascii_case(b"PX")
                    || option.eq_ignore_ascii_case(b"PXAT")
            })
        })
    })
}

fn is_successful_mutation(request: &Frame, response: &Frame) -> bool {
    if matches!(response, Frame::Error(_)) {
        return false;
    }
    let Some(command) = request_command(request) else {
        return false;
    };

    if command.eq_ignore_ascii_case(b"SET") || command.eq_ignore_ascii_case(b"MSET") {
        return matches!(response, Frame::SimpleString(value) if value.as_ref() == b"OK");
    }
    if command.eq_ignore_ascii_case(b"DELIFEQ") || command.eq_ignore_ascii_case(b"SETIFEQ") {
        return matches!(response, Frame::Integer(1));
    }
    if command.eq_ignore_ascii_case(b"ZADD") {
        return matches!(response, Frame::Integer(_));
    }
    if command.eq_ignore_ascii_case(b"INCR")
        || command.eq_ignore_ascii_case(b"INCRBY")
        || command.eq_ignore_ascii_case(b"DECR")
    {
        return matches!(response, Frame::Integer(_));
    }
    if command.eq_ignore_ascii_case(b"XADD") {
        return matches!(response, Frame::BulkString(Some(_)));
    }
    if command.eq_ignore_ascii_case(b"AI.MSG.ADD") {
        return matches!(response, Frame::Array(Some(values)) if values.len() == 3);
    }
    if command.eq_ignore_ascii_case(b"AI.SUMMARY.SET") {
        return matches!(response, Frame::Integer(1));
    }
    if command.eq_ignore_ascii_case(b"AI.CONTEXT.RESTORE") {
        return matches!(response, Frame::SimpleString(value) if value.as_ref() == b"OK");
    }
    if command.eq_ignore_ascii_case(b"AI.LEASE.ACQUIRE")
        || command.eq_ignore_ascii_case(b"AI.LEASE.RENEW")
    {
        return matches!(response, Frame::Array(Some(values))
            if values.len() == 3 && values.first() == Some(&Frame::Integer(1)));
    }
    if command.eq_ignore_ascii_case(b"AI.LEASE.RELEASE") {
        return matches!(response, Frame::Integer(1));
    }
    if command.eq_ignore_ascii_case(b"AI.LEASE.RESTORE") {
        return matches!(response, Frame::SimpleString(value) if value.as_ref() == b"OK");
    }
    if command.eq_ignore_ascii_case(b"AI.IDEMPOTENCY.START")
        || command.eq_ignore_ascii_case(b"AI.IDEMPOTENCY.COMPLETE")
    {
        return matches!(response, Frame::Array(Some(values))
            if values.len() == 4 && values.first() == Some(&Frame::Integer(1)));
    }
    if command.eq_ignore_ascii_case(b"AI.IDEMPOTENCY.RESTORE") {
        return matches!(response, Frame::SimpleString(value) if value.as_ref() == b"OK");
    }
    if command.eq_ignore_ascii_case(b"AI.RUN.START") {
        return matches!(response, Frame::Array(Some(values))
            if values.len() == 4 && values.first() == Some(&Frame::Integer(1)));
    }
    if command.eq_ignore_ascii_case(b"AI.RUN.STATE") {
        return matches!(response, Frame::Array(Some(values))
            if values.len() == 3 && values.first() == Some(&Frame::Integer(1)));
    }
    if command.eq_ignore_ascii_case(b"AI.RUN.CANCEL") {
        return matches!(response, Frame::Integer(1));
    }
    if command.eq_ignore_ascii_case(b"AI.RUN.RESTORE") {
        return matches!(response, Frame::SimpleString(value) if value.as_ref() == b"OK");
    }
    if command.eq_ignore_ascii_case(b"LPOP") || command.eq_ignore_ascii_case(b"RPOP") {
        return matches!(response, Frame::BulkString(Some(_)));
    }
    if command.eq_ignore_ascii_case(b"HSET") {
        return matches!(response, Frame::Integer(_));
    }
    if [
        b"DEL".as_slice(),
        b"EXPIRE",
        b"PEXPIRE",
        b"PEXPIREAT",
        b"PERSIST",
        b"HDEL",
        b"LPUSH",
        b"RPUSH",
        b"SADD",
        b"SREM",
        b"ZREM",
        b"ZREMRANGEBYSCORE",
    ]
    .iter()
    .any(|name| command.eq_ignore_ascii_case(name))
    {
        return matches!(response, Frame::Integer(value) if *value > 0);
    }
    false
}

fn request_command(request: &Frame) -> Option<&Bytes> {
    match request {
        Frame::Array(Some(arguments)) => arguments.first().and_then(frame_bytes),
        _ => None,
    }
}

fn request_arguments(request: &Frame) -> Option<&[Frame]> {
    match request {
        Frame::Array(Some(arguments)) => Some(arguments),
        _ => None,
    }
}

fn xadd_id_argument_index(arguments: &[Frame]) -> Option<usize> {
    let mut index = 2;
    if arguments
        .get(index)
        .and_then(frame_bytes)
        .is_some_and(|option| option.eq_ignore_ascii_case(b"MAXLEN"))
    {
        index += 1;
        if arguments
            .get(index)
            .and_then(frame_bytes)
            .is_some_and(|mode| mode.as_ref() == b"~" || mode.as_ref() == b"=")
        {
            index += 1;
        }
        index += 1;
    }
    arguments.get(index).and_then(frame_bytes).map(|_| index)
}

fn array_of_bulk(values: Vec<Bytes>) -> Frame {
    Frame::Array(Some(
        values
            .into_iter()
            .map(|value| Frame::BulkString(Some(value)))
            .collect(),
    ))
}

fn bulk(value: Bytes) -> Frame {
    Frame::BulkString(Some(value))
}

fn simple_string(bytes: &'static [u8]) -> Frame {
    Frame::SimpleString(Bytes::from_static(bytes))
}

fn bulk_string(bytes: Option<Bytes>) -> Frame {
    Frame::BulkString(bytes)
}

fn integer(value: usize) -> Frame {
    Frame::Integer(i64::try_from(value).unwrap_or(i64::MAX))
}

fn error(message: &str) -> Frame {
    Frame::Error(Bytes::copy_from_slice(message.as_bytes()))
}

fn wrong_type_error() -> Frame {
    error("WRONGTYPE Operation against a key holding the wrong kind of value")
}

fn storage_error(error_value: StorageError) -> Frame {
    match error_value {
        StorageError::WrongType => wrong_type_error(),
        StorageError::NotInteger => error("ERR value is not an integer or out of range"),
        StorageError::Overflow => error("ERR increment or decrement would overflow"),
        StorageError::InvalidFloat => error("ERR value is not a valid float"),
        value @ (StorageError::InvalidStreamId | StorageError::NonIncreasingStreamId) => {
            error(&value.to_string())
        }
        value @ (StorageError::InvalidContext
        | StorageError::ContextTooLarge
        | StorageError::ContextDuplicateConflict
        | StorageError::ContextTokenOverflow) => error(&value.to_string()),
    }
}

fn wrong_arity(command: &str) -> Frame {
    error(&format!(
        "ERR wrong number of arguments for '{command}' command"
    ))
}

#[cfg(test)]
mod tests {
    use super::{
        CommandKeyScope, CommandMeta, CostClass, Dispatcher, ExtensionCommand, ReplicationLogHandle,
    };
    use crate::persistence::{replay, AofWriter, AppendFsync};
    use crate::protocol::Frame;
    use crate::replication::{LogPosition, NodeId, ReplicationLog};
    use crate::storage::ShardedDb;
    use crate::ResourceLimits;
    use crate::{CommandExecution, CommandExecutor};
    use bytes::Bytes;
    use parking_lot::Mutex;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    fn dispatcher() -> Dispatcher {
        Dispatcher::new(Arc::new(ShardedDb::new(8).unwrap()))
    }

    fn replication_dispatcher() -> (Dispatcher, ReplicationLogHandle) {
        let log = Arc::new(Mutex::new(ReplicationLog::for_leader(
            NodeId::from_bytes([7; 16]),
        )));
        let dispatcher = Dispatcher::with_replication_log(
            Arc::new(ShardedDb::new(8).unwrap()),
            Arc::clone(&log),
        );
        (dispatcher, log)
    }

    static AOF_TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

    fn aof_test_path() -> PathBuf {
        let sequence = AOF_TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "rudis-dispatch-aof-{}-{sequence}.resp",
            std::process::id(),
        ))
    }

    fn command(parts: &[&[u8]]) -> Frame {
        Frame::Array(Some(
            parts
                .iter()
                .map(|part| Frame::BulkString(Some(Bytes::copy_from_slice(part))))
                .collect(),
        ))
    }

    #[test]
    fn replication_recorder_appends_successful_write_commands() {
        let (dispatcher, log) = replication_dispatcher();
        assert_eq!(
            dispatcher.execute_sync(command(&[b"SET", b"replicated", b"value"])),
            Frame::SimpleString(Bytes::from_static(b"OK"))
        );
        assert_eq!(
            log.lock().last_position(),
            Some(LogPosition::new(1, 1))
        );
    }

    #[test]
    fn replication_recorder_skips_reads_and_failed_writes() {
        let (dispatcher, log) = replication_dispatcher();
        assert_eq!(
            dispatcher.execute_sync(command(&[b"GET", b"replicated"])),
            Frame::BulkString(None)
        );
        assert!(matches!(
            dispatcher.execute_sync(command(&[b"SET", b"replicated"])),
            Frame::Error(_)
        ));
        assert_eq!(log.lock().last_position(), None);
    }

    #[test]
    fn dispatcher_without_replication_recorder_keeps_existing_path() {
        let dispatcher = dispatcher();
        assert_eq!(
            dispatcher.execute_sync(command(&[b"SET", b"ordinary", b"value"])),
            Frame::SimpleString(Bytes::from_static(b"OK"))
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"GET", b"ordinary"])),
            Frame::BulkString(Some(Bytes::from_static(b"value")))
        );
    }

    struct TestExtension {
        metadata: CommandMeta,
    }

    impl ExtensionCommand for TestExtension {
        fn metadata(&self) -> &CommandMeta {
            &self.metadata
        }

        fn execute(&self, _arguments: &[Frame]) -> Frame {
            Frame::SimpleString(Bytes::from_static(b"EXTENSION_OK"))
        }
    }

    fn namespace_extension() -> Arc<TestExtension> {
        Arc::new(TestExtension {
            metadata: CommandMeta {
                name: "AI.TEST",
                read_only: true,
                atomic: true,
                min_args: 1,
                max_args: 1,
                timeout_ms: 10,
                cost_class: CostClass::Low,
                key_scope: CommandKeyScope::NamespaceKey(1),
            },
        })
    }

    #[test]
    fn extension_registry_validates_namespace_and_dispatches_registered_command() {
        let dispatcher = dispatcher();
        assert_eq!(dispatcher.command_metadata(b"get").unwrap().name, "GET");
        dispatcher
            .register_extension(namespace_extension())
            .expect("register extension");
        assert_eq!(
            dispatcher.command_metadata(b"ai.test").unwrap().timeout_ms,
            10
        );

        assert_eq!(
            dispatcher.execute_sync(command(&[
                b"ai.test",
                b"ai:tenant:application:agent:actor:session:resource:v1",
            ])),
            Frame::SimpleString(Bytes::from_static(b"EXTENSION_OK"))
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"AI.TEST", b"plain-key"])),
            Frame::Error(Bytes::from_static(b"ERR key is not in the AI namespace"))
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"AI.TEST"])),
            Frame::Error(Bytes::from_static(
                b"ERR wrong number of arguments for 'ai.test' command",
            ))
        );
    }

    #[test]
    fn extension_registry_rejects_invalid_duplicate_and_builtin_names() {
        let dispatcher = dispatcher();
        let invalid = Arc::new(TestExtension {
            metadata: CommandMeta {
                name: "AI TEST",
                read_only: true,
                atomic: false,
                min_args: 0,
                max_args: 0,
                timeout_ms: 0,
                cost_class: CostClass::Low,
                key_scope: CommandKeyScope::None,
            },
        });
        assert_eq!(
            dispatcher.register_extension(invalid),
            Err(super::CommandRegistryError::InvalidName)
        );

        let write_extension = Arc::new(TestExtension {
            metadata: CommandMeta {
                name: "AI.WRITE",
                read_only: false,
                atomic: true,
                min_args: 0,
                max_args: 0,
                timeout_ms: 0,
                cost_class: CostClass::Medium,
                key_scope: CommandKeyScope::None,
            },
        });
        assert_eq!(
            dispatcher.register_extension(write_extension),
            Err(super::CommandRegistryError::WriteCommandRequiresPersistenceContract)
        );

        dispatcher
            .register_extension(namespace_extension())
            .expect("register extension");
        assert_eq!(
            dispatcher.register_extension(namespace_extension()),
            Err(super::CommandRegistryError::DuplicateName)
        );

        let builtin = Arc::new(TestExtension {
            metadata: CommandMeta {
                name: "GET",
                read_only: true,
                atomic: false,
                min_args: 0,
                max_args: 0,
                timeout_ms: 0,
                cost_class: CostClass::Low,
                key_scope: CommandKeyScope::None,
            },
        });
        assert_eq!(
            dispatcher.register_extension(builtin),
            Err(super::CommandRegistryError::BuiltinName)
        );
    }

    #[test]
    fn reserved_system_keys_are_hidden_from_builtin_commands() {
        let dispatcher = dispatcher();
        assert_eq!(
            dispatcher.execute_sync(command(&[b"SET", b"__ai__:internal", b"value"])),
            Frame::Error(Bytes::from_static(b"ERR reserved Rudis system key"))
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"GET", b"__ai__:internal"])),
            Frame::Error(Bytes::from_static(b"ERR reserved Rudis system key"))
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"SET", b"ordinary", b"__ai__:value"])),
            Frame::SimpleString(Bytes::from_static(b"OK"))
        );
    }

    #[test]
    fn extension_requests_enforce_resource_limits() {
        let limits = ResourceLimits {
            max_extension_arguments: 1,
            max_extension_argument_bytes: 4,
            max_extension_request_bytes: 6,
            ..ResourceLimits::default()
        };
        let dispatcher = Dispatcher::with_resource_limits(
            Arc::new(ShardedDb::new(8).expect("create database")),
            limits,
        );
        let extension = Arc::new(TestExtension {
            metadata: CommandMeta {
                name: "LIMIT.TEST",
                read_only: true,
                atomic: false,
                min_args: 0,
                max_args: 4,
                timeout_ms: 0,
                cost_class: CostClass::Low,
                key_scope: CommandKeyScope::None,
            },
        });
        dispatcher
            .register_extension(extension)
            .expect("register extension");

        assert_eq!(
            dispatcher.execute_sync(command(&[b"LIMIT.TEST", b"one", b"two"])),
            Frame::Error(Bytes::from_static(
                b"ERR extension request exceeds maximum argument count",
            ))
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"LIMIT.TEST", b"12345"])),
            Frame::Error(Bytes::from_static(
                b"ERR extension argument exceeds maximum size",
            ))
        );
    }

    fn bulk(frame: Frame) -> Option<Bytes> {
        match frame {
            Frame::BulkString(value) => value,
            other => panic!("expected bulk string, got {other:?}"),
        }
    }

    #[test]
    fn info_commands_borrow_the_compile_time_server_section() {
        let dispatcher = dispatcher();
        for request in [
            command(&[b"INFO"]),
            command(&[b"INFO", b"server"]),
            command(&[b"iNfO", b"SeRvEr"]),
        ] {
            let payload = bulk(dispatcher.execute_sync(request)).expect("server section");
            assert_eq!(payload.as_ref(), crate::INFO_SERVER.as_bytes());
            assert!(!payload.is_unique());
        }

        let metadata = crate::BUILD_INFO;
        for (name, value) in [
            ("rudis_version", metadata.version),
            ("rudis_git_sha", metadata.git_sha),
            (
                "rudis_git_dirty",
                if metadata.dirty { "true" } else { "false" },
            ),
            ("rudis_build_time", metadata.build_time),
            ("rudis_build_profile", metadata.profile),
            ("rudis_build_target", metadata.target),
        ] {
            assert!(crate::INFO_SERVER
                .split("\r\n")
                .any(|line| line == format!("{name}:{value}")));
        }
    }

    #[test]
    fn info_unknown_sections_and_invalid_arguments_follow_resp_errors() {
        let dispatcher = dispatcher();
        assert_eq!(
            dispatcher.execute_sync(command(&[b"INFO", b"memory"])),
            Frame::BulkString(Some(Bytes::new()))
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"INFO", b"server", b"extra"])),
            Frame::Error(Bytes::from_static(
                b"ERR wrong number of arguments for 'info' command"
            ))
        );
        assert_eq!(
            dispatcher.execute_sync(Frame::Array(Some(vec![
                Frame::BulkString(Some(Bytes::from_static(b"INFO"))),
                Frame::Integer(1),
            ]))),
            Frame::Error(Bytes::from_static(b"ERR invalid argument type"))
        );
    }

    #[test]
    fn info_is_ready_read_only_and_never_generates_a_persistence_record() {
        let dispatcher = dispatcher();
        let request = command(&[b"INFO", b"server"]);
        let response = dispatcher.execute_sync(request.clone());
        assert!(!super::is_write_command(&request));
        assert!(!super::is_successful_mutation(&request, &response));
        assert!(dispatcher.persistence_record(&request, &response).is_none());
        assert!(matches!(
            dispatcher.execute(request),
            CommandExecution::Ready(Some(Frame::BulkString(Some(_))))
        ));
    }

    #[test]
    fn string_and_conditional_set_commands_follow_redis_responses() {
        let dispatcher = dispatcher();
        assert_eq!(
            dispatcher.execute_sync(command(&[b"ping"])),
            Frame::SimpleString(Bytes::from_static(b"PONG"))
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"SeT", b"key", b"one", b"NX"])),
            Frame::SimpleString(Bytes::from_static(b"OK"))
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"SET", b"key", b"two", b"NX"])),
            Frame::BulkString(None)
        );
        assert_eq!(
            bulk(dispatcher.execute_sync(command(&[b"GET", b"key"]))),
            Some(Bytes::from_static(b"one"))
        );
    }

    #[test]
    fn handshake_type_pttl_and_increment_by_commands_work() {
        let dispatcher = dispatcher();
        assert_eq!(
            dispatcher.execute_sync(command(&[b"QUIT"])),
            Frame::SimpleString(Bytes::from_static(b"OK"))
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"SELECT", b"0"])),
            Frame::SimpleString(Bytes::from_static(b"OK"))
        );
        assert!(matches!(
            dispatcher.execute_sync(command(&[b"SELECT", b"1"])),
            Frame::Error(message) if message.as_ref() == b"ERR DB index is out of range"
        ));
        assert_eq!(
            dispatcher.execute_sync(command(&[b"CLIENT", b"SETNAME", b"test-client"])),
            Frame::SimpleString(Bytes::from_static(b"OK"))
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"CLIENT", b"SETINFO", b"LIB-NAME", b"redis-rs"])),
            Frame::SimpleString(Bytes::from_static(b"OK"))
        );
        assert!(matches!(
            dispatcher.execute_sync(command(&[b"HELLO", b"3"])),
            Frame::Error(message) if message.as_ref() == b"ERR unknown command 'HELLO'"
        ));

        assert_eq!(
            dispatcher.execute_sync(command(&[b"TYPE", b"missing"])),
            Frame::SimpleString(Bytes::from_static(b"none"))
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"SET", b"counter", b"40", b"PX", b"5000"])),
            Frame::SimpleString(Bytes::from_static(b"OK"))
        );
        assert!(matches!(
            dispatcher.execute_sync(command(&[b"PTTL", b"counter"])),
            Frame::Integer(1..=5000)
        ));
        assert_eq!(
            dispatcher.execute_sync(command(&[b"INCRBY", b"counter", b"2"])),
            Frame::Integer(42)
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"TYPE", b"counter"])),
            Frame::SimpleString(Bytes::from_static(b"string"))
        );
        assert!(matches!(
            dispatcher.execute_sync(command(&[b"PTTL", b"missing"])),
            Frame::Integer(-2)
        ));
    }

    #[test]
    fn stream_commands_add_range_read_and_use_resp2_shapes() {
        let dispatcher = dispatcher();
        assert_eq!(
            dispatcher.execute_sync(command(&[b"XADD", b"events", b"1-0", b"kind", b"open"])),
            bulk_frame(b"1-0")
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"XADD", b"events", b"2-0", b"kind", b"close"])),
            bulk_frame(b"2-0")
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"XLEN", b"events"])),
            Frame::Integer(2)
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"XRANGE", b"events", b"(1-0", b"+"])),
            Frame::Array(Some(vec![Frame::Array(Some(vec![
                bulk_frame(b"2-0"),
                Frame::Array(Some(vec![bulk_frame(b"kind"), bulk_frame(b"close")])),
            ]))]))
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[
                b"XREAD", b"COUNT", b"1", b"STREAMS", b"events", b"1-0"
            ])),
            Frame::Array(Some(vec![Frame::Array(Some(vec![
                bulk_frame(b"events"),
                Frame::Array(Some(vec![Frame::Array(Some(vec![
                    bulk_frame(b"2-0"),
                    Frame::Array(Some(vec![bulk_frame(b"kind"), bulk_frame(b"close")])),
                ]))])),
            ]))]))
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"XREAD", b"STREAMS", b"events", b"$",])),
            Frame::Array(None)
        );
        dispatcher.execute_sync(command(&[b"SET", b"string", b"value"]));
        assert_wrongtype(dispatcher.execute_sync(command(&[b"XLEN", b"string"])))
    }

    #[test]
    fn nonblocking_xread_accepts_zero_cursors_and_zero_count() {
        let dispatcher = dispatcher();
        dispatcher.execute_sync(command(&[b"XADD", b"events", b"1-0", b"kind", b"open"]));
        dispatcher.execute_sync(command(&[b"XADD", b"events", b"2-0", b"kind", b"close"]));

        let requests = [
            command(&[b"XREAD", b"STREAMS", b"events", b"0"]),
            command(&[b"XREAD", b"STREAMS", b"events", b"0-0"]),
            command(&[b"XREAD", b"COUNT", b"0", b"STREAMS", b"events", b"0"]),
        ];
        let mut expected = None;
        for request in requests {
            let CommandExecution::Ready(response) = dispatcher.execute(request) else {
                panic!("non-blocking XREAD should complete immediately");
            };
            let Some(Frame::Array(Some(streams))) = response.as_ref() else {
                panic!("expected XREAD stream array, got {response:?}");
            };
            assert_eq!(streams.len(), 1);
            let Frame::Array(Some(stream)) = &streams[0] else {
                panic!("expected stream tuple, got {:?}", streams[0]);
            };
            assert_eq!(stream[0], bulk_frame(b"events"));
            let Frame::Array(Some(entries)) = &stream[1] else {
                panic!("expected stream entries, got {:?}", stream[1]);
            };
            assert_eq!(entries.len(), 2);
            if let Some(expected) = &expected {
                assert_eq!(&response, expected);
            } else {
                expected = Some(response);
            }
        }
    }

    #[test]
    fn aof_canonicalizes_generated_xadd_ids_while_preserving_trim_options() {
        let dispatcher = dispatcher();
        let request = command(&[
            b"XADD", b"events", b"MAXLEN", b"~", b"20", b"*", b"kind", b"open",
        ]);
        let response = dispatcher.execute_sync(request.clone());
        let Some(Frame::Array(Some(record))) = dispatcher.persistence_record(&request, &response)
        else {
            panic!("expected canonical XADD record");
        };
        assert_eq!(record[2], bulk_frame(b"MAXLEN"));
        assert_eq!(record[3], bulk_frame(b"~"));
        assert_eq!(record[4], bulk_frame(b"20"));
        assert_eq!(record[5], response);
    }

    #[tokio::test]
    async fn blocking_xread_uses_snapshot_and_handles_a_large_timeout() {
        let dispatcher = dispatcher();
        dispatcher.execute_sync(command(&[b"XADD", b"events", b"1-0", b"kind", b"old"]));
        let execution = dispatcher.execute(command(&[
            b"XREAD",
            b"BLOCK",
            b"18446744073709551615",
            b"STREAMS",
            b"events",
            b"$",
        ]));
        assert!(matches!(
            &execution,
            CommandExecution::DisconnectCancellable(_)
        ));

        let write = async {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            dispatcher.execute_sync(command(&[b"XADD", b"events", b"2-0", b"kind", b"new"]))
        };
        let (response, write_response) = tokio::join!(execution, write);
        assert_eq!(write_response, bulk_frame(b"2-0"));
        assert_eq!(
            response,
            Frame::Array(Some(vec![Frame::Array(Some(vec![
                bulk_frame(b"events"),
                Frame::Array(Some(vec![Frame::Array(Some(vec![
                    bulk_frame(b"2-0"),
                    Frame::Array(Some(vec![bulk_frame(b"kind"), bulk_frame(b"new")])),
                ]))])),
            ]))]))
        );
    }

    #[test]
    fn ttl_integer_and_multi_key_commands_work() {
        let dispatcher = dispatcher();
        dispatcher.execute_sync(command(&[b"MSET", b"a", b"3", b"b", b"4"]));
        assert_eq!(
            dispatcher.execute_sync(command(&[b"INCR", b"a"])),
            Frame::Integer(4)
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"DECR", b"a"])),
            Frame::Integer(3)
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"EXPIRE", b"a", b"10"])),
            Frame::Integer(1)
        );
        assert!(matches!(
            dispatcher.execute_sync(command(&[b"TTL", b"a"])),
            Frame::Integer(0..=10)
        ));
        assert_eq!(
            dispatcher.execute_sync(command(&[b"MGET", b"a", b"missing", b"b"])),
            Frame::Array(Some(vec![
                Frame::BulkString(Some(Bytes::from_static(b"3"))),
                Frame::BulkString(None),
                Frame::BulkString(Some(Bytes::from_static(b"4"))),
            ]))
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"EXISTS", b"b", b"b"])),
            Frame::Integer(2)
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"DEL", b"b", b"b"])),
            Frame::Integer(1)
        );
    }

    #[test]
    fn malformed_commands_return_errors_without_panicking() {
        let dispatcher = dispatcher();
        assert!(matches!(
            dispatcher.execute_sync(command(&[b"SET", b"key"])),
            Frame::Error(_)
        ));
        assert!(matches!(
            dispatcher.execute_sync(command(&[b"SET", b"key", b"v", b"EX", b"0"])),
            Frame::Error(_)
        ));
        assert!(matches!(
            dispatcher.execute_sync(command(&[b"INCR", b"key"])),
            Frame::Integer(1)
        ));
        assert!(matches!(
            dispatcher.execute_sync(command(&[b"DECR", b"key"])),
            Frame::Integer(0)
        ));
        assert_eq!(
            dispatcher.execute_sync(command(&[b"INCR", b"key"])),
            Frame::Integer(1)
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"SET", b"key", b"not-an-integer"])),
            Frame::SimpleString(Bytes::from_static(b"OK"))
        );
        assert!(matches!(
            dispatcher.execute_sync(command(&[b"INCR", b"key"])),
            Frame::Error(_)
        ));
    }

    #[test]
    fn hash_list_and_set_commands_follow_resp2_semantics() {
        let dispatcher = dispatcher();
        assert_eq!(
            dispatcher.execute_sync(command(&[b"HSET", b"hash", b"one", b"1", b"two", b"2"])),
            Frame::Integer(2)
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"HSET", b"hash", b"one", b"updated"])),
            Frame::Integer(0)
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"HGET", b"hash", b"one"])),
            Frame::BulkString(Some(Bytes::from_static(b"updated")))
        );

        let Frame::Array(Some(hash_items)) =
            dispatcher.execute_sync(command(&[b"HGETALL", b"hash"]))
        else {
            panic!("expected HGETALL array");
        };
        assert_eq!(hash_items.len(), 4);
        assert_eq!(
            dispatcher.execute_sync(command(&[b"HDEL", b"hash", b"one", b"missing"])),
            Frame::Integer(1)
        );

        assert_eq!(
            dispatcher.execute_sync(command(&[b"LPUSH", b"list", b"a", b"b"])),
            Frame::Integer(2)
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"RPUSH", b"list", b"c"])),
            Frame::Integer(3)
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"LRANGE", b"list", b"-3", b"-1"])),
            Frame::Array(Some(vec![
                bulk_frame(b"b"),
                bulk_frame(b"a"),
                bulk_frame(b"c"),
            ]))
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"LPOP", b"list"])),
            bulk_frame(b"b")
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"RPOP", b"list"])),
            bulk_frame(b"c")
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"RPOP", b"list"])),
            bulk_frame(b"a")
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"LPOP", b"list"])),
            Frame::BulkString(None)
        );

        assert_eq!(
            dispatcher.execute_sync(command(&[b"SADD", b"set", b"x", b"y", b"x"])),
            Frame::Integer(2)
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"SISMEMBER", b"set", b"x"])),
            Frame::Integer(1)
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"SREM", b"set", b"x", b"missing"])),
            Frame::Integer(1)
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"SMEMBERS", b"set"])),
            Frame::Array(Some(vec![bulk_frame(b"y")]))
        );
    }

    #[test]
    fn collection_commands_return_wrongtype_errors() {
        let dispatcher = dispatcher();
        dispatcher.execute_sync(command(&[b"SET", b"string", b"value"]));
        dispatcher.execute_sync(command(&[b"HSET", b"hash", b"field", b"value"]));
        dispatcher.execute_sync(command(&[b"LPUSH", b"list", b"value"]));
        dispatcher.execute_sync(command(&[b"SADD", b"set", b"member"]));

        for response in [
            dispatcher.execute_sync(command(&[b"HGET", b"string", b"field"])),
            dispatcher.execute_sync(command(&[b"LRANGE", b"hash", b"0", b"-1"])),
            dispatcher.execute_sync(command(&[b"SISMEMBER", b"list", b"member"])),
            dispatcher.execute_sync(command(&[b"HSET", b"set", b"field", b"value"])),
            dispatcher.execute_sync(command(&[b"GET", b"hash"])),
            dispatcher.execute_sync(command(&[b"INCR", b"list"])),
        ] {
            assert_wrongtype(response);
        }
    }

    #[test]
    fn pxat_and_pexpireat_return_redis_integer_and_bulk_responses() {
        let dispatcher = dispatcher();
        let deadline = unix_time_ms() + 5_000;
        let deadline_bytes = deadline.to_string();
        let deadline_arg = deadline_bytes.as_bytes();
        assert_eq!(
            dispatcher.execute_sync(command(&[b"SET", b"key", b"value", b"PXAT", deadline_arg,])),
            Frame::SimpleString(Bytes::from_static(b"OK"))
        );
        assert!(matches!(
            dispatcher.execute_sync(command(&[b"TTL", b"key"])),
            Frame::Integer(1..=5)
        ));

        assert_eq!(
            dispatcher.execute_sync(command(&[b"PEXPIREAT", b"key", deadline_arg,])),
            Frame::Integer(1)
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"GET", b"missing"])),
            Frame::BulkString(None)
        );
    }

    #[test]
    fn aof_records_expirations_with_absolute_deadlines_and_skips_failed_writes() {
        let dispatcher = dispatcher();
        let key = Bytes::from_static(b"key");
        let value = Bytes::from_static(b"value");
        let set_request = command(&[b"SET", b"key", b"value", b"PX", b"10000", b"NX"]);
        let set_response = dispatcher.execute_sync(set_request.clone());
        assert_eq!(set_response, Frame::SimpleString(Bytes::from_static(b"OK")));

        let Some(Frame::Array(Some(set_record))) =
            dispatcher.persistence_record(&set_request, &set_response)
        else {
            panic!("expected canonical SET record");
        };
        assert_eq!(set_record[0], bulk_frame(b"SET"));
        assert_eq!(set_record[1], Frame::BulkString(Some(key.clone())));
        assert_eq!(set_record[2], Frame::BulkString(Some(value)));
        assert_eq!(set_record[3], bulk_frame(b"PXAT"));
        let Frame::BulkString(Some(deadline_bytes)) = &set_record[4] else {
            panic!("expected absolute expiry argument");
        };
        let deadline = std::str::from_utf8(deadline_bytes.as_ref())
            .expect("UTF-8 integer")
            .parse::<u64>()
            .expect("integer Unix timestamp");
        let now = unix_time_ms();
        assert!(deadline > now);
        assert!(deadline <= now + 10_000);

        let expire_request = command(&[b"EXPIRE", b"key", b"20"]);
        let expire_response = dispatcher.execute_sync(expire_request.clone());
        let Some(Frame::Array(Some(expire_record))) =
            dispatcher.persistence_record(&expire_request, &expire_response)
        else {
            panic!("expected canonical PEXPIREAT record");
        };
        assert_eq!(expire_record[0], bulk_frame(b"PEXPIREAT"));

        let failed_set = command(&[b"SET", b"key", b"other", b"NX"]);
        let failed_response = dispatcher.execute_sync(failed_set.clone());
        assert!(dispatcher
            .persistence_record(&failed_set, &failed_response)
            .is_none());

        let ready = dispatcher.execute(command(&[b"PING"]));
        assert!(matches!(ready, CommandExecution::Ready(_)));
    }

    #[tokio::test]
    async fn aof_backed_dispatcher_waits_for_append_and_replays_absolute_ttl() {
        let path = aof_test_path();
        let (writer, writer_task) = AofWriter::start(&path, AppendFsync::Always, 8)
            .await
            .expect("start AOF writer");
        let aof_dispatcher = Dispatcher::with_aof(
            Arc::new(ShardedDb::new(8).expect("create database")),
            writer,
        );

        assert_eq!(
            aof_dispatcher
                .execute(command(&[b"SET", b"persisted", b"value", b"PX", b"5000"]))
                .await,
            Frame::SimpleString(Bytes::from_static(b"OK"))
        );
        drop(aof_dispatcher);
        writer_task
            .await
            .expect("join AOF writer")
            .expect("writer should finish successfully");

        let replay_dispatcher = dispatcher();
        assert_eq!(
            replay(&path, |request| replay_dispatcher.execute_sync(request))
                .await
                .expect("replay AOF"),
            1
        );
        assert_eq!(
            replay_dispatcher.execute_sync(command(&[b"GET", b"persisted"])),
            bulk_frame(b"value")
        );
        assert!(matches!(
            replay_dispatcher.execute_sync(command(&[b"TTL", b"persisted"])),
            Frame::Integer(1..=5)
        ));
        tokio::fs::remove_file(path)
            .await
            .expect("remove AOF test file");
    }

    #[test]
    fn r2_context_commands_are_idempotent_bounded_and_monotonic() {
        let dispatcher = dispatcher();
        let key = b"ai:t:a:g:r:s:messages:v1";
        let add = command(&[
            b"AI.MSG.ADD",
            key,
            b"m1",
            b"user",
            b"hello",
            b"2",
            b"0.5",
            b"0",
            b"e1,e2",
            b"{}",
        ]);
        let expected_add = Frame::Array(Some(vec![
            bulk_frame(b"m1"),
            Frame::Integer(1),
            Frame::Integer(2),
        ]));
        assert_eq!(dispatcher.execute_sync(add.clone()), expected_add);
        assert_eq!(dispatcher.execute_sync(add), expected_add);

        let conflict = command(&[
            b"AI.MSG.ADD",
            key,
            b"m1",
            b"user",
            b"changed",
            b"2",
            b"0.5",
            b"0",
        ]);
        assert_eq!(
            dispatcher.execute_sync(conflict),
            Frame::Error(Bytes::from_static(
                b"ERR message_id is already present with different content",
            ))
        );

        let window = dispatcher.execute_sync(command(&[b"AI.MSG.WINDOW", key, b"10", b"recent"]));
        let Frame::Array(Some(window_values)) = window else {
            panic!("expected context window response");
        };
        assert_eq!(window_values[1], Frame::Integer(2));
        assert_eq!(window_values[2], Frame::Integer(0));
        assert_eq!(window_values[4], Frame::Integer(0));

        assert_eq!(
            dispatcher.execute_sync(command(&[
                b"AI.SUMMARY.SET",
                key,
                b"sum-2",
                b"short summary",
                b"1",
                b"m1",
                b"2",
                b"0",
            ])),
            Frame::Integer(1)
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[
                b"AI.SUMMARY.SET",
                key,
                b"sum-1",
                b"older summary",
                b"1",
                b"m1",
                b"1",
                b"0",
            ])),
            Frame::Integer(0)
        );
        let summary_window =
            dispatcher.execute_sync(command(&[b"AI.MSG.WINDOW", key, b"10", b"summary_recent"]));
        let Frame::Array(Some(summary_values)) = summary_window else {
            panic!("expected summary context window response");
        };
        assert_eq!(summary_values[4], Frame::Integer(2));
        assert_eq!(summary_values[2], Frame::Integer(0));
    }

    #[test]
    fn r2_context_writes_use_absolute_ttl_records_for_aof() {
        let dispatcher = dispatcher();
        let request = command(&[
            b"AI.MSG.ADD",
            b"ai:t:a:g:r:s:messages:v1",
            b"m1",
            b"user",
            b"hello",
            b"1",
            b"0",
            b"5",
        ]);
        let response = dispatcher.execute_sync(request.clone());
        let Some(Frame::Array(Some(record))) = dispatcher.persistence_record(&request, &response)
        else {
            panic!("expected canonical AOF record");
        };
        assert_eq!(record[0], bulk_frame(b"AI.MSG.ADD"));
        assert_eq!(record[7], bulk_frame(b"PXAT"));
        assert!(matches!(&record[8], Frame::BulkString(Some(_))));
    }

    #[test]
    fn r3_lease_lifecycle_fences_and_rejects_stale_owners() {
        let dispatcher = dispatcher();
        let key = b"ai:t:a:g:r:s:lease:v1";
        let acquired =
            dispatcher.execute_sync(command(&[b"AI.LEASE.ACQUIRE", key, b"owner-1", b"30"]));
        let Frame::Array(Some(values)) = acquired else {
            panic!("expected lease acquire response");
        };
        assert_eq!(values[0], Frame::Integer(1));
        let Frame::Integer(token) = values[1] else {
            panic!("expected lease fencing token");
        };
        assert_eq!(token, 1);

        let conflict =
            dispatcher.execute_sync(command(&[b"AI.LEASE.ACQUIRE", key, b"owner-2", b"30"]));
        assert!(matches!(
            conflict,
            Frame::Array(Some(values)) if values[0] == Frame::Integer(0) && values[1] == Frame::Integer(1)
        ));
        assert_eq!(
            dispatcher.execute_sync(command(&[b"AI.LEASE.RENEW", key, b"owner-2", b"1", b"30",])),
            Frame::Integer(0)
        );
        assert!(matches!(
            dispatcher.execute_sync(command(&[
                b"AI.LEASE.RENEW",
                key,
                b"owner-1",
                b"1",
                b"30",
            ])),
            Frame::Array(Some(values)) if values[0] == Frame::Integer(1)
        ));
        assert_eq!(
            dispatcher.execute_sync(command(&[b"AI.LEASE.RELEASE", key, b"owner-2", b"1",])),
            Frame::Integer(0)
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"AI.LEASE.RELEASE", key, b"owner-1", b"1",])),
            Frame::Integer(1)
        );
        let reacquired =
            dispatcher.execute_sync(command(&[b"AI.LEASE.ACQUIRE", key, b"owner-2", b"1"]));
        assert!(matches!(
            reacquired,
            Frame::Array(Some(values)) if values[0] == Frame::Integer(1) && values[1] == Frame::Integer(2)
        ));

        std::thread::sleep(Duration::from_millis(1_100));
        assert_eq!(
            dispatcher.execute_sync(command(&[b"AI.LEASE.RENEW", key, b"owner-2", b"2", b"30",])),
            Frame::Integer(0)
        );
        let after_expiry =
            dispatcher.execute_sync(command(&[b"AI.LEASE.ACQUIRE", key, b"owner-3", b"30"]));
        assert!(matches!(
            after_expiry,
            Frame::Array(Some(values)) if values[0] == Frame::Integer(1) && values[1] == Frame::Integer(3)
        ));
    }

    #[test]
    fn r3_lease_writes_use_absolute_ttl_records_for_aof() {
        let dispatcher = dispatcher();
        let request = command(&[
            b"AI.LEASE.ACQUIRE",
            b"ai:t:a:g:r:s:lease:v1",
            b"owner-1",
            b"5",
        ]);
        let response = dispatcher.execute_sync(request.clone());
        let Some(Frame::Array(Some(record))) = dispatcher.persistence_record(&request, &response)
        else {
            panic!("expected canonical lease AOF record");
        };
        assert_eq!(record[0], bulk_frame(b"AI.LEASE.ACQUIRE"));
        assert_eq!(record[3], bulk_frame(b"PXAT"));
        assert!(matches!(&record[4], Frame::BulkString(Some(_))));
    }

    #[test]
    fn r3_idempotency_start_complete_is_idempotent_and_conflict_safe() {
        let dispatcher = dispatcher();
        let request_id = b"request-1";
        let started = dispatcher.execute_sync(command(&[
            b"AI.IDEMPOTENCY.START",
            request_id,
            b"fingerprint-1",
            b"30",
        ]));
        assert_eq!(
            started,
            Frame::Array(Some(vec![
                Frame::Integer(1),
                bulk_frame(b"started"),
                bulk_frame(b"fingerprint-1"),
                Frame::BulkString(None),
            ]))
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[
                b"AI.IDEMPOTENCY.START",
                request_id,
                b"fingerprint-1",
                b"30",
            ])),
            Frame::Array(Some(vec![
                Frame::Integer(0),
                bulk_frame(b"started"),
                bulk_frame(b"fingerprint-1"),
                Frame::BulkString(None),
            ]))
        );
        assert!(matches!(
            dispatcher.execute_sync(command(&[
                b"AI.IDEMPOTENCY.START",
                request_id,
                b"different",
                b"30",
            ])),
            Frame::Error(message) if message.starts_with(b"ERR idempotency request conflicts")
        ));
        assert_eq!(
            dispatcher.execute_sync(command(&[
                b"AI.IDEMPOTENCY.COMPLETE",
                request_id,
                b"result-1",
                b"30",
            ])),
            Frame::Array(Some(vec![
                Frame::Integer(1),
                bulk_frame(b"completed"),
                bulk_frame(b"fingerprint-1"),
                bulk_frame(b"result-1"),
            ]))
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"AI.IDEMPOTENCY.GET", request_id])),
            Frame::Array(Some(vec![
                bulk_frame(b"completed"),
                bulk_frame(b"fingerprint-1"),
                bulk_frame(b"result-1"),
            ]))
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[
                b"AI.IDEMPOTENCY.COMPLETE",
                request_id,
                b"result-1",
                b"30",
            ])),
            Frame::Array(Some(vec![
                Frame::Integer(0),
                bulk_frame(b"completed"),
                bulk_frame(b"fingerprint-1"),
                bulk_frame(b"result-1"),
            ]))
        );
        assert!(matches!(
            dispatcher.execute_sync(command(&[
                b"AI.IDEMPOTENCY.COMPLETE",
                request_id,
                b"different-result",
                b"30",
            ])),
            Frame::Error(message) if message.starts_with(b"ERR idempotency request conflicts")
        ));
    }

    #[test]
    fn r3_idempotency_writes_use_absolute_ttl_records_for_aof() {
        let dispatcher = dispatcher();
        let request = command(&[
            b"AI.IDEMPOTENCY.START",
            b"request-2",
            b"fingerprint-2",
            b"5",
        ]);
        let response = dispatcher.execute_sync(request.clone());
        let Some(Frame::Array(Some(record))) = dispatcher.persistence_record(&request, &response)
        else {
            panic!("expected canonical idempotency AOF record");
        };
        assert_eq!(record[0], bulk_frame(b"AI.IDEMPOTENCY.START"));
        assert_eq!(record[3], bulk_frame(b"PXAT"));
        assert!(matches!(&record[4], Frame::BulkString(Some(_))));
    }

    #[test]
    fn r3_run_state_enforces_transitions_and_is_idempotent() {
        let dispatcher = dispatcher();
        let run_id = b"run-1";
        assert_eq!(
            dispatcher.execute_sync(command(&[b"AI.RUN.START", run_id, b"agent", b"30"])),
            Frame::Array(Some(vec![
                Frame::Integer(1),
                bulk_frame(b"created"),
                bulk_frame(b"agent"),
                bulk_frame(b""),
            ]))
        );
        assert!(matches!(
            dispatcher.execute_sync(command(&[b"AI.RUN.STATE", run_id, b"completed", b"done"])),
            Frame::Error(message) if message.starts_with(b"ERR invalid run state transition")
        ));
        assert_eq!(
            dispatcher.execute_sync(command(&[b"AI.RUN.STATE", run_id, b"running", b"start"])),
            Frame::Array(Some(vec![
                Frame::Integer(1),
                bulk_frame(b"running"),
                bulk_frame(b"start"),
            ]))
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[
                b"AI.RUN.STATE",
                run_id,
                b"waiting_tool",
                b"tool",
            ])),
            Frame::Array(Some(vec![
                Frame::Integer(1),
                bulk_frame(b"waiting_tool"),
                bulk_frame(b"tool"),
            ]))
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[
                b"AI.RUN.STATE",
                run_id,
                b"waiting_tool",
                b"tool",
            ])),
            Frame::Array(Some(vec![
                Frame::Integer(0),
                bulk_frame(b"waiting_tool"),
                bulk_frame(b"tool"),
            ]))
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"AI.RUN.CANCEL", run_id, b"user request"])),
            Frame::Integer(1)
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"AI.RUN.CANCEL", run_id, b"again"])),
            Frame::Integer(0)
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"AI.RUN.GET", run_id])),
            Frame::Array(Some(vec![
                bulk_frame(b"cancelled"),
                bulk_frame(b"agent"),
                bulk_frame(b"user request"),
            ]))
        );
    }

    #[test]
    fn r3_run_start_uses_absolute_ttl_records_for_aof() {
        let dispatcher = dispatcher();
        let request = command(&[b"AI.RUN.START", b"run-2", b"agent", b"5"]);
        let response = dispatcher.execute_sync(request.clone());
        let Some(Frame::Array(Some(record))) = dispatcher.persistence_record(&request, &response)
        else {
            panic!("expected canonical run AOF record");
        };
        assert_eq!(record[0], bulk_frame(b"AI.RUN.START"));
        assert_eq!(record[3], bulk_frame(b"PXAT"));
        assert!(matches!(&record[4], Frame::BulkString(Some(_))));
    }

    #[test]
    fn restore_skips_records_that_expired_while_offline() {
        let dispatcher = dispatcher();
        assert!(matches!(
            dispatcher.execute_sync(command(&[b"AI.RUN.START", b"run-expired", b"agent", b"30"])),
            Frame::Array(Some(_))
        ));
        let key = super::run_internal_key(b"run-expired");
        let value = dispatcher
            .database
            .get(&key)
            .expect("read run value")
            .expect("run value exists");
        let deadline = super::current_unix_time_ms().saturating_sub(1).to_string();
        assert_eq!(
            dispatcher.execute_sync(command(&[
                b"AI.RUN.RESTORE",
                key.as_ref(),
                value.as_ref(),
                b"PXAT",
                deadline.as_bytes(),
            ])),
            Frame::SimpleString(Bytes::from_static(b"OK"))
        );
        assert_eq!(
            dispatcher.execute_sync(command(&[b"AI.RUN.GET", b"run-expired"])),
            Frame::Array(None)
        );
    }

    fn bulk_frame(value: &[u8]) -> Frame {
        Frame::BulkString(Some(Bytes::copy_from_slice(value)))
    }

    fn assert_wrongtype(response: Frame) {
        match response {
            Frame::Error(message) => assert!(message
                .starts_with(b"WRONGTYPE Operation against a key holding the wrong kind of value")),
            other => panic!("expected WRONGTYPE, got {other:?}"),
        }
    }

    fn unix_time_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    }
}
