use crate::metrics::MetricsRegistry;
use crate::persistence::AofWriterHandle;
use crate::protocol::Frame;
use crate::storage::{ExpirationError, IncrementError, SetCondition, ShardedDb, StorageError};
use crate::{CommandExecution, CommandExecutor};
use bytes::Bytes;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, OwnedMutexGuard};

pub struct Dispatcher {
    database: Arc<ShardedDb>,
    metrics: Arc<MetricsRegistry>,
    aof: Option<AofWriterHandle>,
    write_order: Arc<Mutex<()>>,
}

impl Dispatcher {
    pub fn new(database: Arc<ShardedDb>) -> Self {
        let metrics = Arc::new(MetricsRegistry::new(database.shard_count()));
        Self::with_metrics(database, metrics)
    }

    pub fn with_metrics(database: Arc<ShardedDb>, metrics: Arc<MetricsRegistry>) -> Self {
        Self {
            database,
            metrics,
            aof: None,
            write_order: Arc::new(Mutex::new(())),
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
        Self {
            database,
            metrics,
            aof: Some(aof),
            write_order: Arc::new(Mutex::new(())),
        }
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
        let response = self.dispatch(request);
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

    fn dispatch(&self, request: Frame) -> Frame {
        let Frame::Array(Some(arguments)) = request else {
            return error("ERR expected RESP array command");
        };
        let Some(command_bytes) = arguments.first().and_then(frame_bytes) else {
            return error("ERR empty command");
        };

        if command_bytes.eq_ignore_ascii_case(b"PING") {
            return self.ping(&arguments);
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
        if command_bytes.eq_ignore_ascii_case(b"INCR") {
            return self.increment(&arguments, 1, "incr");
        }
        if command_bytes.eq_ignore_ascii_case(b"DECR") {
            return self.increment(&arguments, -1, "decr");
        }
        if command_bytes.eq_ignore_ascii_case(b"MGET") {
            return self.mget(&arguments);
        }
        if command_bytes.eq_ignore_ascii_case(b"MSET") {
            return self.mset(&arguments);
        }

        let command = String::from_utf8_lossy(command_bytes);
        error(&format!("ERR unknown command '{command}'"))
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
                let parsed_amount = if option.eq_ignore_ascii_case(b"PXAT") {
                    parse_nonnegative_integer(amount)
                } else {
                    parse_positive_integer(amount)
                };
                let Ok(amount) = parsed_amount else {
                    return error("ERR invalid expire time in 'set' command");
                };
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
        let [_, key, seconds] = arguments else {
            return wrong_arity("expire");
        };
        let Some(key) = frame_bytes(key) else {
            return error("ERR invalid argument type");
        };
        let Some(seconds) = frame_bytes(seconds) else {
            return error("ERR value is not an integer or out of range");
        };
        let Ok(seconds) = parse_integer(seconds) else {
            return error("ERR value is not an integer or out of range");
        };

        if seconds <= 0 {
            return integer(usize::from(
                self.database.delete_many(std::slice::from_ref(key)) > 0,
            ));
        }
        match self
            .database
            .expire_after(key, Duration::from_secs(seconds as u64))
        {
            Ok(expired) => integer(usize::from(expired)),
            Err(ExpirationError::OutOfRange) => {
                error("ERR invalid expire time in 'expire' command")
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
        let Ok(timestamp) = parse_nonnegative_integer(timestamp) else {
            return error("ERR value is not an integer or out of range");
        };

        match self.database.set_expire_at_unix_ms(key, timestamp) {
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
        }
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
        let response = self.dispatch(request);
        let Some(record) = self.persistence_record(&original, &response) else {
            self.record_execution(
                command.as_deref(),
                &response,
                started.elapsed(),
                client_addr,
            );
            return response;
        };
        let response = match aof.append(&record).await {
            Ok(()) => response,
            Err(aof_error) => error(&format!("MISCONF AOF write failed: {aof_error}")),
        };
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
        if command.eq_ignore_ascii_case(b"EXPIRE") {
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

fn parse_integer(bytes: &[u8]) -> Result<i64, ()> {
    std::str::from_utf8(bytes)
        .map_err(|_| ())?
        .parse::<i64>()
        .map_err(|_| ())
}

fn parse_positive_integer(bytes: &[u8]) -> Result<u64, ()> {
    let value = parse_integer(bytes).map_err(|_| ())?;
    if value <= 0 {
        return Err(());
    }
    Ok(value as u64)
}

fn parse_nonnegative_integer(bytes: &[u8]) -> Result<u64, ()> {
    std::str::from_utf8(bytes)
        .map_err(|_| ())?
        .parse::<u64>()
        .map_err(|_| ())
}

fn is_write_command(request: &Frame) -> bool {
    let Some(command) = request_command(request) else {
        return false;
    };

    [
        b"SET".as_slice(),
        b"DEL",
        b"EXPIRE",
        b"PEXPIREAT",
        b"INCR",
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
    if command.eq_ignore_ascii_case(b"INCR") || command.eq_ignore_ascii_case(b"DECR") {
        return matches!(response, Frame::Integer(_));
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
        b"PEXPIREAT",
        b"HDEL",
        b"LPUSH",
        b"RPUSH",
        b"SADD",
        b"SREM",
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
    }
}

fn wrong_arity(command: &str) -> Frame {
    error(&format!(
        "ERR wrong number of arguments for '{command}' command"
    ))
}

#[cfg(test)]
mod tests {
    use super::Dispatcher;
    use crate::persistence::{replay, AofWriter, AppendFsync};
    use crate::protocol::Frame;
    use crate::storage::ShardedDb;
    use crate::{CommandExecution, CommandExecutor};
    use bytes::Bytes;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn dispatcher() -> Dispatcher {
        Dispatcher::new(Arc::new(ShardedDb::new(8).unwrap()))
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

    fn bulk(frame: Frame) -> Option<Bytes> {
        match frame {
            Frame::BulkString(value) => value,
            other => panic!("expected bulk string, got {other:?}"),
        }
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
