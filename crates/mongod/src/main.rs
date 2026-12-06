//! `rustmongod` — MongoDB-compatible server binary.

use bson::Document;
use server::{handle_message, Server, ServerConfig, SessionState};
use std::io::{Cursor, Write};
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::watch;
use wire_protocol::{
    encode_message, parse_header, Message, Msg, Reply, HEADER_SIZE, MAX_MESSAGE_SIZE,
    OP_MSG_EXHAUST_ALLOWED, OP_MSG_MORE_TO_COME,
};
use wire_protocol::codec::read_message;

#[derive(Clone, Debug)]
struct Cli {
    port: u16,
    dbpath: PathBuf,
    bind_ips: Vec<IpAddr>,
    logpath: Option<PathBuf>,
    auth: bool,
    max_connections: usize,
    cache_size_bytes: usize,
}

impl Default for Cli {
    fn default() -> Self {
        Self {
            port: 27017,
            dbpath: PathBuf::from("data"),
            bind_ips: vec![IpAddr::from([0, 0, 0, 0])],
            logpath: None,
            auth: false,
            max_connections: 1_000,
            cache_size_bytes: 16 * 1024 * 1024,
        }
    }
}

fn usage() -> &'static str {
    "usage: rustmongod [--port N] [--dbpath DIR] [--bind_ip IP[,IP]] \
[--logpath FILE] [--fork] [--auth] [--maxIncomingConnections N] \
[--wiredTigerCacheSizeGB F]\n\
env: RUSTMONGOD_WORKERS=N caps tokio worker threads (default min(cores, 4))"
}

fn parse_args() -> Result<Cli, String> {
    parse_from(std::env::args().skip(1))
}

fn parse_from<I>(args: I) -> Result<Cli, String>
where
    I: IntoIterator<Item = String>,
{
    let mut cli = Cli::default();
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let (flag, inline) = match arg.split_once('=') {
            Some((flag, value)) => (flag.to_string(), Some(value.to_string())),
            None => (arg, None),
        };
        let mut take = |name: &str| -> Result<String, String> {
            inline
                .clone()
                .or_else(|| args.next())
                .filter(|value| !value.is_empty())
                .ok_or_else(|| format!("{name} requires a value"))
        };
        match flag.as_str() {
            "--port" => {
                cli.port = take("--port")?
                    .parse()
                    .map_err(|_| "--port must be a number".to_string())?;
            }
            "--dbpath" => cli.dbpath = PathBuf::from(take("--dbpath")?),
            "--bind_ip" | "--bind_ip_all" => {
                let value = if flag == "--bind_ip_all" {
                    "0.0.0.0".to_string()
                } else {
                    take("--bind_ip")?
                };
                let mut ips = Vec::new();
                for entry in value.split(',') {
                    let ip = match entry.trim() {
                        "localhost" => IpAddr::from([127, 0, 0, 1]),
                        other => other
                            .parse()
                            .map_err(|_| format!("invalid bind address: {other}"))?,
                    };
                    ips.push(ip);
                }
                cli.bind_ips = ips;
            }
            "--logpath" => cli.logpath = Some(PathBuf::from(take("--logpath")?)),
            "--auth" => {
                if inline.is_some() {
                    return Err("--auth takes no value".into());
                }
                cli.auth = true;
            }
            "--fork" => {
                if cfg!(windows) {
                    return Err("--fork is not supported on Windows; run rustmongod in the background instead".into());
                }
                return Err("--fork is not supported by this build; use a process supervisor".into());
            }
            "--maxIncomingConnections" => {
                cli.max_connections = take("--maxIncomingConnections")?
                    .parse()
                    .map_err(|_| "--maxIncomingConnections must be a number".to_string())?;
            }
            "--wiredTigerCacheSizeGB" => {
                let gb: f64 = take("--wiredTigerCacheSizeGB")?
                    .parse()
                    .map_err(|_| "--wiredTigerCacheSizeGB must be a number".to_string())?;
                if !(gb > 0.0) {
                    return Err("--wiredTigerCacheSizeGB must be positive".into());
                }
                cli.cache_size_bytes = (gb * 1024.0 * 1024.0 * 1024.0) as usize;
            }
            "-h" | "--help" => {
                println!("{}", usage());
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}\n{}", usage())),
        }
    }
    Ok(cli)
}

#[derive(Clone)]
struct Logger {
    file: Option<Arc<parking_lot::Mutex<std::fs::File>>>,
}

impl Logger {
    fn open(path: Option<&PathBuf>) -> Result<Self, String> {
        let file = match path {
            Some(path) => {
                let file = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
                    .map_err(|error| format!("cannot open {}: {error}", path.display()))?;
                Some(Arc::new(parking_lot::Mutex::new(file)))
            }
            None => None,
        };
        Ok(Self { file })
    }

    fn log(&self, message: &str) {
        eprintln!("{message}");
        if let Some(file) = &self.file {
            let _ = writeln!(file.lock(), "{message}");
        }
    }
}

async fn read_frame(stream: &mut TcpStream, frame: &mut Vec<u8>) -> std::io::Result<bool> {
    frame.clear();
    frame.resize(HEADER_SIZE, 0);
    let mut filled = 0;
    while filled < HEADER_SIZE {
        match stream.read(&mut frame[filled..]).await? {
            0 if filled == 0 => return Ok(false),
            0 => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "truncated header",
                ))
            }
            n => filled += n,
        }
    }
    let length = i32::from_le_bytes([frame[0], frame[1], frame[2], frame[3]]);
    if length < HEADER_SIZE as i32 || length as usize > MAX_MESSAGE_SIZE {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("invalid message length {length}"),
        ));
    }
    let total = length as usize;
    frame.resize(total, 0);
    stream.read_exact(&mut frame[HEADER_SIZE..]).await?;
    Ok(true)
}

fn reply_message(reply: Document, is_query: bool) -> Message {
    if is_query {
        Message::Reply(Reply {
            response_flags: 0,
            cursor_id: 0,
            starting_from: 0,
            documents: vec![reply],
        })
    } else {
        Message::Msg(Msg::new(reply))
    }
}

async fn serve_connection(
    mut stream: TcpStream,
    server: Arc<Server>,
    connection_id: i32,
    next_request_id: Arc<AtomicI32>,
    log: Logger,
    mut shutdown: watch::Receiver<bool>,
) {
    server.connection_opened();
    let peer = stream
        .peer_addr()
        .map(|address| address.to_string())
        .unwrap_or_else(|_| "unknown".into());
    let mut session = SessionState::new(connection_id);
    let mut frame = Vec::new();
    loop {
        let readable = tokio::select! {
            _ = shutdown.changed() => break,
            result = read_frame(&mut stream, &mut frame) => match result {
                Ok(true) => true,
                Ok(false) => break,
                Err(error) => {
                    log.log(&format!("connection {connection_id} ({peer}) read error: {error}"));
                    break;
                }
            },
        };
        if !readable {
            break;
        }
        let header = match parse_header(&frame[..HEADER_SIZE]) {
            Ok(header) => header,
            Err(error) => {
                log.log(&format!("connection {connection_id} ({peer}) header error: {error}"));
                break;
            }
        };
        let message = match read_message(&mut Cursor::new(frame.as_slice())) {
            Ok(Some(message)) => message,
            Ok(None) => break,
            Err(error) => {
                log.log(&format!("connection {connection_id} ({peer}) decode error: {error}"));
                let reply = server_internal_error(&error.to_string());
                let _ = send(&mut stream, reply, false, &next_request_id, header.request_id, false).await;
                break;
            }
        };
        let is_query = matches!(message, Message::Query(_));
        if std::env::var_os("MONGOD_LOG_COMMANDS").is_some() {
            log.log(&format!(
                "connection {connection_id} command {}",
                describe_command(&message)
            ));
        }
        let reply = handle_message(&server, &message, &mut session);
        let awaitable = is_awaitable_hello(&message);
        if !send(
            &mut stream,
            reply,
            is_query,
            &next_request_id,
            header.request_id,
            awaitable,
        )
        .await
        {
            break;
        }
        if awaitable {
            let interval = awaitable_interval(&message);
            loop {
                tokio::select! {
                    _ = shutdown.changed() => return finish(&server, connection_id),
                    _ = tokio::time::sleep(interval) => {}
                }
                let reply = handle_message(&server, &message, &mut session);
                if !send(&mut stream, reply, false, &next_request_id, header.request_id, true).await {
                    break;
                }
            }
            break;
        }
    }
    server.connection_closed();
}

fn finish(server: &Server, _connection_id: i32) {
    server.connection_closed();
}

fn describe_command(message: &Message) -> String {
    match message {
        Message::Msg(msg) => msg
            .body()
            .map(describe_document)
            .unwrap_or_else(|| "<no body>".into()),
        Message::Query(query) => describe_document(&query.query),
        other => format!("{other:?}"),
    }
}

fn describe_document(document: &Document) -> String {
    document
        .keys()
        .take(3)
        .map(str::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

fn is_awaitable_hello(message: &Message) -> bool {
    let Message::Msg(msg) = message else {
        return false;
    };
    if msg.flags & OP_MSG_EXHAUST_ALLOWED == 0 {
        return false;
    }
    let Some(body) = msg.body() else {
        return false;
    };
    let hello = body.contains_key("hello")
        || body.contains_key("isMaster")
        || body.contains_key("ismaster");
    hello && body.contains_key("topologyVersion") && body.contains_key("maxAwaitTimeMS")
}

fn awaitable_interval(message: &Message) -> std::time::Duration {
    let millis = message
        .as_msg()
        .and_then(Msg::body)
        .and_then(|body| body.get("maxAwaitTimeMS"))
        .and_then(bson_value_i64)
        .unwrap_or(10_000)
        .clamp(250, 60_000);
    std::time::Duration::from_millis(millis as u64)
}

fn bson_value_i64(value: &bson::Value) -> Option<i64> {
    match value {
        bson::Value::Int32(number) => Some(i64::from(*number)),
        bson::Value::Int64(number) => Some(*number),
        bson::Value::Double(number) => Some(*number as i64),
        _ => None,
    }
}

async fn send(
    stream: &mut TcpStream,
    reply: Document,
    is_query: bool,
    next_request_id: &AtomicI32,
    response_to: i32,
    more_to_come: bool,
) -> bool {
    let request_id = next_request_id.fetch_add(1, Ordering::Relaxed);
    let mut message = reply_message(reply, is_query);
    if more_to_come {
        if let Message::Msg(msg) = &mut message {
            msg.flags |= OP_MSG_MORE_TO_COME;
        }
    }
    match encode_message(&message, request_id, response_to) {
        Ok(bytes) => stream.write_all(&bytes).await.is_ok(),
        Err(_) => false,
    }
}

fn server_internal_error(message: &str) -> Document {
    bson::doc! { "ok" => 0.0f64, "errmsg" => message, "code" => 22i32, "codeName" => "InvalidArgument" }
}

fn bind_addresses(cli: &Cli) -> Vec<SocketAddr> {
    cli.bind_ips
        .iter()
        .map(|ip| SocketAddr::new(*ip, cli.port))
        .collect()
}

fn bind_listener(address: SocketAddr) -> std::io::Result<TcpListener> {
    let socket = if address.is_ipv4() {
        TcpSocket::new_v4()?
    } else {
        TcpSocket::new_v6()?
    };
    socket.set_reuseaddr(true)?;
    socket.bind(address)?;
    socket.listen(1024)
}

async fn bind_with_retry(address: SocketAddr) -> std::io::Result<TcpListener> {
    let mut last = None;
    for attempt in 0..20u64 {
        match bind_listener(address) {
            Ok(listener) => return Ok(listener),
            Err(error) if retryable_bind(&error) => {
                last = Some(error);
                tokio::time::sleep(std::time::Duration::from_millis(100 + attempt * 25)).await;
            }
            Err(error) => return Err(error),
        }
    }
    Err(last.expect("at least one bind attempt"))
}

fn retryable_bind(error: &std::io::Error) -> bool {
    error.kind() == std::io::ErrorKind::AddrInUse
        || matches!(error.raw_os_error(), Some(10013) | Some(10048))
}

fn main() {
    let worker_threads = std::env::var("RUSTMONGOD_WORKERS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or_else(default_worker_threads);
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads)
        .max_blocking_threads(2)
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("cannot start runtime: {error}");
            std::process::exit(1);
        }
    };
    runtime.block_on(run());
}

fn default_worker_threads() -> usize {
    std::thread::available_parallelism()
        .map(|value| value.get().clamp(1, 4))
        .unwrap_or(2)
}

async fn run() {
    let cli = match parse_args() {
        Ok(cli) => cli,
        Err(error) => {
            eprintln!("{error}");
            std::process::exit(2);
        }
    };
    let log = match Logger::open(cli.logpath.as_ref()) {
        Ok(log) => log,
        Err(error) => {
            eprintln!("{error}");
            std::process::exit(2);
        }
    };
    if let Err(error) = std::fs::create_dir_all(&cli.dbpath) {
        log.log(&format!("cannot create dbpath {}: {error}", cli.dbpath.display()));
        std::process::exit(2);
    }
    let config = ServerConfig {
        data_dir: cli.dbpath.clone(),
        auth_required: cli.auth,
        max_incoming_connections: cli.max_connections,
        cache_size_bytes: cli.cache_size_bytes,
        sync_on_commit: true,
        maintenance: true,
    };
    let server = match Server::open(config) {
        Ok(server) => Arc::new(server),
        Err(error) => {
            log.log(&format!("cannot open storage: {error}"));
            std::process::exit(1);
        }
    };

    let mut listeners = Vec::new();
    for address in bind_addresses(&cli) {
        match bind_with_retry(address).await {
            Ok(listener) => listeners.push((address, listener)),
            Err(error) => {
                log.log(&format!("cannot bind {address}: {error}"));
                std::process::exit(1);
            }
        }
    }
    for (address, _) in &listeners {
        log.log(&format!(
            "rustmongod listening on {address} dbpath={} auth={}",
            cli.dbpath.display(),
            cli.auth
        ));
    }

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let next_request_id = Arc::new(AtomicI32::new(1));
    let mut tasks = tokio::task::JoinSet::new();
    for (_, listener) in listeners {
        let server = Arc::clone(&server);
        let log = log.clone();
        let next_request_id = Arc::clone(&next_request_id);
        let shutdown = shutdown_rx.clone();
        tasks.spawn(async move {
            let mut shutdown = shutdown;
            loop {
                let accepted = tokio::select! {
                    _ = shutdown.changed() => break,
                    accepted = listener.accept() => accepted,
                };
                let (stream, _) = match accepted {
                    Ok(accepted) => accepted,
                    Err(error) => {
                        log.log(&format!("accept error: {error}"));
                        continue;
                    }
                };
                if server.active_connections() as usize >= cli_limit(&server) {
                    drop(stream);
                    continue;
                }
                let connection_id = server.next_connection_id();
                let server = Arc::clone(&server);
                let log = log.clone();
                let next_request_id = Arc::clone(&next_request_id);
                let shutdown = shutdown.clone();
                tokio::spawn(async move {
                    serve_connection(stream, server, connection_id, next_request_id, log, shutdown)
                        .await;
                });
            }
        });
    }

    if let Err(error) = tokio::signal::ctrl_c().await {
        log.log(&format!("signal handler error: {error}"));
    }
    log.log("shutdown requested");
    let _ = shutdown_tx.send(true);
    while tasks.join_next().await.is_some() {}
    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    server.storage().close();
    log.log("shutdown complete");
}

fn cli_limit(server: &Server) -> usize {
    server.config().max_incoming_connections
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(values: &[&str]) -> Result<Cli, String> {
        parse_from(values.iter().map(|value| value.to_string()))
    }

    #[test]
    fn runtime_thread_default_is_capped_and_nonzero() {
        let workers = default_worker_threads();
        assert!((1..=4).contains(&workers), "unexpected worker count {workers}");
    }

    #[test]
    fn parses_defaults_and_separate_values() {
        let cli = parse(&[
            "--port",
            "27018",
            "--dbpath",
            "data",
            "--auth",
            "--maxIncomingConnections",
            "32",
            "--wiredTigerCacheSizeGB",
            "2",
        ])
        .unwrap();
        assert_eq!(cli.port, 27018);
        assert_eq!(cli.dbpath, PathBuf::from("data"));
        assert!(cli.auth);
        assert_eq!(cli.max_connections, 32);
        assert_eq!(cli.cache_size_bytes, 2 * 1024 * 1024 * 1024);
        assert_eq!(cli.bind_ips, vec![IpAddr::from([0, 0, 0, 0])]);
    }

    #[test]
    fn parses_inline_values_and_multiple_bind_addresses() {
        let cli = parse(&[
            "--port=27019",
            "--bind_ip=127.0.0.1,::1",
            "--logpath=server.log",
        ])
        .unwrap();
        assert_eq!(cli.port, 27019);
        assert_eq!(
            cli.bind_ips,
            vec![
                IpAddr::from([127, 0, 0, 1]),
                "::1".parse::<IpAddr>().unwrap()
            ]
        );
        assert_eq!(cli.logpath, Some(PathBuf::from("server.log")));
    }

    #[test]
    fn rejects_invalid_values_and_unknown_flags() {
        assert!(parse(&["--port", "nope"]).is_err());
        assert!(parse(&["--wiredTigerCacheSizeGB", "0"]).is_err());
        assert!(parse(&["--bind_ip", "300.1.1.1"]).is_err());
        assert!(parse(&["--notAFlag"]).is_err());
    }

    #[test]
    fn rejects_fork_on_windows() {
        let error = parse(&["--fork"]).unwrap_err();
        assert!(error.contains("fork"));
    }
}
