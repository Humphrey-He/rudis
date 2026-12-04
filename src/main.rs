use std::{
    error::Error,
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    sync::Arc,
};

use clap::{Parser, ValueEnum};
use rudis::{
    cmd::Dispatcher,
    metrics::MetricsRegistry,
    persistence::{self, AofRewriteConfig, AofWriter, AppendFsync},
    server,
    storage::ShardedDb,
};
use tokio::sync::watch;

#[derive(Debug, Parser)]
#[command(
    name = "rudis",
    version = rudis::BUILD_VERSION,
    about = "A high-performance Redis-compatible server"
)]
struct Args {
    #[arg(long, default_value = "127.0.0.1")]
    host: IpAddr,

    #[arg(long, default_value_t = 6379)]
    port: u16,

    #[arg(long, default_value_t = 64, value_parser = parse_shard_count)]
    shards: usize,

    /// Approximate total storage memory limit in bytes.
    #[arg(long)]
    maxmemory: Option<usize>,

    /// Append-only file path. Omit to disable persistence.
    #[arg(long)]
    aof: Option<PathBuf>,

    #[arg(long, value_enum, default_value_t = FsyncArg::EverySecond)]
    appendfsync: FsyncArg,

    #[arg(long, default_value_t = 8192)]
    aof_queue_capacity: usize,

    /// Maximum rewrite-only buffered data before the rewrite is aborted.
    #[arg(long, default_value_t = 67_108_864, value_parser = parse_positive_usize)]
    aof_rewrite_buffer_limit_bytes: usize,

    /// Enable automatic rewrite after AOF growth reaches this integer multiple.
    /// Omit to disable automatic rewrites.
    #[arg(long, value_parser = parse_growth_multiplier)]
    aof_rewrite_auto_growth_multiplier: Option<u32>,

    /// Minimum AOF size before automatic rewrite can start.
    #[arg(long, default_value_t = 67_108_864, value_parser = parse_positive_u64)]
    aof_rewrite_auto_min_size_bytes: u64,

    /// HTTP address for the built-in administration panel.
    #[cfg(feature = "admin-ui")]
    #[arg(long, default_value = "127.0.0.1:18084")]
    admin_addr: SocketAddr,

    /// Disable the HTTP administration listener while keeping the UI compiled in.
    #[cfg(feature = "admin-ui")]
    #[arg(long, default_value_t = false)]
    disable_admin: bool,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum FsyncArg {
    Always,
    #[value(name = "everysec")]
    EverySecond,
    No,
}

impl From<FsyncArg> for AppendFsync {
    fn from(value: FsyncArg) -> Self {
        match value {
            FsyncArg::Always => Self::Always,
            FsyncArg::EverySecond => Self::EverySecond,
            FsyncArg::No => Self::No,
        }
    }
}

fn parse_shard_count(value: &str) -> Result<usize, String> {
    let count = value
        .parse::<usize>()
        .map_err(|_| "shard count must be a positive power of two".to_owned())?;

    if count.is_power_of_two() {
        Ok(count)
    } else {
        Err("shard count must be a positive power of two".to_owned())
    }
}

fn parse_positive_usize(value: &str) -> Result<usize, String> {
    let parsed = value
        .parse::<usize>()
        .map_err(|_| "value must be a positive integer".to_owned())?;
    if parsed == 0 {
        return Err("value must be a positive integer".to_owned());
    }
    Ok(parsed)
}

fn parse_positive_u64(value: &str) -> Result<u64, String> {
    let parsed = value
        .parse::<u64>()
        .map_err(|_| "value must be a positive integer".to_owned())?;
    if parsed == 0 {
        return Err("value must be a positive integer".to_owned());
    }
    Ok(parsed)
}

fn parse_growth_multiplier(value: &str) -> Result<u32, String> {
    let parsed = value
        .parse::<u32>()
        .map_err(|_| "growth multiplier must be an integer greater than 1".to_owned())?;
    if parsed <= 1 {
        return Err("growth multiplier must be an integer greater than 1".to_owned());
    }
    Ok(parsed)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    let addr = SocketAddr::new(args.host, args.port);
    let db = Arc::new(ShardedDb::with_maxmemory(args.shards, args.maxmemory)?);

    let (aof_handle, aof_task) = if let Some(path) = args.aof {
        let replay_dispatcher = Dispatcher::new(Arc::clone(&db));
        persistence::replay(&path, |request| replay_dispatcher.execute_sync(request)).await?;
        let rewrite_config = AofRewriteConfig {
            buffer_limit_bytes: args.aof_rewrite_buffer_limit_bytes,
            auto_growth_multiplier: args.aof_rewrite_auto_growth_multiplier,
            auto_min_size_bytes: args.aof_rewrite_auto_min_size_bytes,
        };
        let (aof, task) = AofWriter::start_with_config(
            path,
            args.appendfsync.into(),
            args.aof_queue_capacity,
            rewrite_config,
        )
        .await?;
        (Some(aof), Some(task))
    } else {
        (None, None)
    };

    let metrics = Arc::new(MetricsRegistry::new(args.shards));
    let aof_enabled = aof_handle.is_some();
    let dispatcher = Arc::new(match aof_handle {
        Some(aof) => Dispatcher::with_aof_and_metrics(Arc::clone(&db), aof, Arc::clone(&metrics)),
        None => Dispatcher::with_metrics(Arc::clone(&db), Arc::clone(&metrics)),
    });

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let cleanup_task = tokio::spawn(Arc::clone(&db).run_expiry_cleanup(shutdown_rx.clone()));
    let mut server_task = {
        let dispatcher = Arc::clone(&dispatcher);
        let metrics = Arc::clone(&metrics);
        let server_shutdown = shutdown_rx.clone();
        #[cfg(feature = "admin-ui")]
        let admin_shutdown = shutdown_rx.clone();
        #[cfg(feature = "admin-ui")]
        let admin_state = rudis::admin::AdminState::new(
            Arc::clone(&db),
            Arc::clone(&dispatcher),
            Arc::clone(&metrics),
            aof_enabled,
        );

        tokio::spawn(async move {
            #[cfg(feature = "admin-ui")]
            {
                if args.disable_admin {
                    server::run_with_metrics(addr, dispatcher, server_shutdown, metrics).await
                } else {
                    tokio::select! {
                        result = server::run_with_metrics(addr, dispatcher, server_shutdown, metrics) => result,
                        result = rudis::admin::run(args.admin_addr, admin_state, admin_shutdown) => result,
                    }
                }
            }

            #[cfg(not(feature = "admin-ui"))]
            {
                let _ = aof_enabled;
                server::run_with_metrics(addr, dispatcher, server_shutdown, metrics).await
            }
        })
    };

    let server_result = tokio::select! {
        result = &mut server_task => result?,
        signal_result = tokio::signal::ctrl_c() => {
            signal_result?;
            let _ = shutdown_tx.send(true);
            server_task.await?
        }
    };

    let _ = shutdown_tx.send(true);
    cleanup_task.await?;
    drop(dispatcher);

    if let Some(task) = aof_task {
        task.await??;
    }

    server_result?;
    Ok(())
}
