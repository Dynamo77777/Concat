// SPDX-License-Identifier: AGPL-3.0-or-later
// SPDX-FileCopyrightText: 2026 Jareer Abdullah and Concat contributors

//! MCP over HTTP/1.1, with no external HTTP dependency.
//!
//! This serves the same MCP protocol as [`crate::protocol::serve`], but over
//! HTTP so remote or local clients can connect by URL. It supports:
//!
//! - **Streamable HTTP** (`/mcp`): `POST` accepts a JSON-RPC message. Requests
//!   return a JSON response, or an SSE stream when the client asks for
//!   `text/event-stream` and provides a progress token. Notifications return
//!   `202 Accepted`. `GET` is not supported (405) and `DELETE` ends the session
//!   (204).
//! - **Legacy HTTP+SSE** (`/sse` and `/messages`): `GET /sse` opens an SSE
//!   stream and announces a message endpoint; `POST /messages?sessionId=...`
//!   accepts a JSON-RPC message and returns `202 Accepted`, with replies sent
//!   as SSE `message` events.
//!
//! Every request must present `Authorization: Bearer <token>`. The token is
//! compared in constant time and failed attempts are throttled.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{IpAddr, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex, RwLock};
use std::thread::JoinHandle;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};

use crate::backend::Backend;
use crate::protocol::{Output, Server};
use crate::tools::Toolbox;
use concat_server::throttle::{Peer, Throttle};

/// Maximum accepted HTTP request body size (16 MiB).
const MAX_BODY: usize = 16 * 1024 * 1024;
/// Maximum header block size.
const MAX_HEADERS: usize = 64 * 1024;
/// How long a keepalive/ping is emitted on idle SSE streams.
const SSE_PING_EVERY: Duration = Duration::from_secs(15);

/// Configuration for the HTTP MCP server.
#[derive(Clone, Debug)]
pub struct HttpConfig {
    /// Address to bind.
    pub address: SocketAddr,
    /// Bearer token required by clients. When `None` or empty, a token is
    /// minted at startup.
    pub token: Option<String>,
    /// Maximum number of active connections.
    pub max_connections: usize,
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            address: SocketAddr::from((IpAddr::from([127, 0, 0, 1]), 0)),
            token: None,
            max_connections: 64,
        }
    }
}

/// Live telemetry for the HTTP MCP server.
#[derive(Clone, Debug, Default)]
pub struct HttpStats {
    /// Number of currently active HTTP connections.
    pub active_connections: usize,
    /// Number of active MCP sessions.
    pub active_sessions: usize,
    /// Total number of valid MCP JSON-RPC requests handled.
    pub total_requests: u64,
    /// Total number of failed authentication attempts.
    pub auth_failures: u64,
    /// Name of the last MCP client that initialized a session.
    pub last_client: String,
    /// Unix epoch milliseconds of the last valid request/activity.
    pub last_seen_ms: u64,
    /// Last authentication error message, if any.
    pub last_auth_error: String,
    /// Unix epoch milliseconds of the last authentication error.
    pub last_auth_error_ms: u64,
}

#[derive(Clone, Debug, Default)]
struct Telemetry {
    total_requests: u64,
    auth_failures: u64,
    last_client: String,
    last_seen_ms: u64,
    last_auth_error: String,
    last_auth_error_ms: u64,
}

fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[derive(Clone)]
struct Shared {
    backend: Arc<Mutex<Box<dyn Backend>>>,
    token: Arc<RwLock<String>>,
    throttle: Arc<Throttle>,
    stop: Arc<AtomicBool>,
    active: Arc<AtomicUsize>,
    sessions: Arc<Mutex<HashMap<String, SseSession>>>,
    next_session: Arc<AtomicU64>,
    max_connections: usize,
    telemetry: Arc<Mutex<Telemetry>>,
}

#[derive(Clone)]
struct SseSession {
    sender: Sender<Value>,
    cancels: Arc<Mutex<crate::protocol::Cancels>>,
}

impl Shared {
    fn telemetry_mut(&self) -> std::sync::MutexGuard<'_, Telemetry> {
        self.telemetry
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn record_auth_failure(&self) {
        let mut telemetry = self.telemetry_mut();
        telemetry.auth_failures += 1;
        telemetry.last_auth_error =
            "401 Unauthorized (invalid or missing Bearer token)".to_owned();
        telemetry.last_auth_error_ms = now_epoch_ms();
    }

    fn record_auth_success(&self) {
        let mut telemetry = self.telemetry_mut();
        telemetry.last_auth_error.clear();
        telemetry.last_auth_error_ms = 0;
        telemetry.last_seen_ms = now_epoch_ms();
    }

    fn record_request(&self, message: &Value) {
        let now = now_epoch_ms();
        let client = if message.get("method").and_then(Value::as_str) == Some("initialize") {
            message
                .pointer("/params/clientInfo/name")
                .and_then(Value::as_str)
                .filter(|name| !name.is_empty())
                .map(str::to_owned)
        } else {
            None
        };
        let mut telemetry = self.telemetry_mut();
        telemetry.total_requests += 1;
        telemetry.last_seen_ms = now;
        telemetry.last_auth_error.clear();
        telemetry.last_auth_error_ms = 0;
        if let Some(client) = client {
            telemetry.last_client = client;
        }
    }

    fn record_sse_open(&self) {
        let mut telemetry = self.telemetry_mut();
        telemetry.last_seen_ms = now_epoch_ms();
        telemetry.last_auth_error.clear();
        telemetry.last_auth_error_ms = 0;
    }
}

/// A running MCP HTTP server.
pub struct HttpServer {
    address: SocketAddr,
    token: Arc<RwLock<String>>,
    stop: Arc<AtomicBool>,
    active: Arc<AtomicUsize>,
    listener: Option<TcpListener>,
    thread: Option<JoinHandle<()>>,
    backend: Arc<Mutex<Box<dyn Backend>>>,
    sessions: Arc<Mutex<HashMap<String, SseSession>>>,
    telemetry: Arc<Mutex<Telemetry>>,
}

impl HttpServer {
    /// Starts an MCP HTTP server.
    ///
    /// The backend is owned by the server and is finished when the server is
    /// stopped or dropped.
    pub fn start(config: HttpConfig, backend: Box<dyn Backend>) -> Result<HttpServer, String> {
        let token = match config.token.as_deref().filter(|t| !t.is_empty()) {
            Some(token) => {
                concat_server::check_token(token)?;
                token.to_owned()
            }
            None => concat_server::mint_token()?,
        };
        let listener = TcpListener::bind(config.address)
            .map_err(|error| format!("could not bind {}: {error}", config.address))?;
        let address = listener
            .local_addr()
            .map_err(|error| format!("could not read bound address: {error}"))?;
        listener
            .set_nonblocking(true)
            .map_err(|error| format!("could not configure listener: {error}"))?;

        let shared = Shared {
            backend: Arc::new(Mutex::new(backend)),
            token: Arc::new(RwLock::new(token)),
            throttle: Arc::new(Throttle::default()),
            stop: Arc::new(AtomicBool::new(false)),
            active: Arc::new(AtomicUsize::new(0)),
            sessions: Arc::new(Mutex::new(HashMap::new())),
            next_session: Arc::new(AtomicU64::new(1)),
            max_connections: config.max_connections.max(1),
            telemetry: Arc::new(Mutex::new(Telemetry::default())),
        };

        let stop = Arc::clone(&shared.stop);
        let active = Arc::clone(&shared.active);
        let token_lock = Arc::clone(&shared.token);
        let backend_arc = Arc::clone(&shared.backend);
        let sessions = Arc::clone(&shared.sessions);
        let telemetry = Arc::clone(&shared.telemetry);
        let listener_for_thread = listener
            .try_clone()
            .map_err(|error| format!("could not clone listener: {error}"))?;
        let thread = std::thread::Builder::new()
            .name("concat-mcp-http".to_owned())
            .spawn(move || accept_loop(listener_for_thread, shared))
            .map_err(|error| format!("could not start MCP HTTP server: {error}"))?;

        Ok(HttpServer {
            address,
            token: token_lock,
            stop,
            active,
            listener: Some(listener),
            thread: Some(thread),
            backend: backend_arc,
            sessions,
            telemetry,
        })
    }

    /// The bound address.
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// The current bearer token.
    pub fn token(&self) -> String {
        self.token
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Replaces the bearer token.
    pub fn set_token(&self, token: &str) -> Result<(), String> {
        concat_server::check_token(token)?;
        *self
            .token
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = token.to_owned();
        Ok(())
    }

    /// Mints and installs a new bearer token.
    pub fn rotate_token(&self) -> Result<String, String> {
        let token = concat_server::mint_token()?;
        *self
            .token
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = token.clone();
        Ok(token)
    }

    /// Number of currently active connections.
    pub fn active_connections(&self) -> usize {
        self.active.load(Ordering::Relaxed)
    }

    /// Live connection, request and authentication telemetry.
    pub fn stats(&self) -> HttpStats {
        let telemetry = self
            .telemetry
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        HttpStats {
            active_connections: self.active_connections(),
            active_sessions: self.sessions.lock().map(|s| s.len()).unwrap_or(0),
            total_requests: telemetry.total_requests,
            auth_failures: telemetry.auth_failures,
            last_client: telemetry.last_client,
            last_seen_ms: telemetry.last_seen_ms,
            last_auth_error: telemetry.last_auth_error,
            last_auth_error_ms: telemetry.last_auth_error_ms,
        }
    }

    /// Stops the server and waits for the accept loop.
    pub fn stop(mut self) {
        self.shutdown();
    }

    fn shutdown(&mut self) {
        if self.stop.swap(true, Ordering::Relaxed) {
            return;
        }
        // Wake the accept loop.
        if let Some(listener) = self.listener.take() {
            drop(listener);
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        if let Ok(mut backend) = self.backend.lock() {
            backend.finish();
        }
    }
}

impl Drop for HttpServer {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn accept_loop(listener: TcpListener, shared: Shared) {
    while !shared.stop.load(Ordering::Relaxed) {
        match listener.accept() {
            Ok((stream, _)) => {
                if shared.active.load(Ordering::Relaxed) >= shared.max_connections {
                    let _ = write_response(
                        stream,
                        503,
                        "Service Unavailable",
                        &[("Content-Type", "text/plain; charset=utf-8")],
                        b"too many connections",
                    );
                    continue;
                }
                shared.active.fetch_add(1, Ordering::Relaxed);
                let shared = shared.clone();
                let _ = std::thread::Builder::new()
                    .name("concat-mcp-http-conn".to_owned())
                    .spawn(move || {
                        let _ = handle_connection(stream, &shared);
                        shared.active.fetch_sub(1, Ordering::Relaxed);
                    });
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(_) => {
                if shared.stop.load(Ordering::Relaxed) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }
}

#[derive(Debug)]
struct HttpRequest {
    method: String,
    path: String,
    query: HashMap<String, String>,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

fn handle_connection(mut stream: TcpStream, shared: &Shared) -> Result<(), String> {
    let peer_ip = stream
        .peer_addr()
        .map(|addr| addr.ip())
        .unwrap_or(IpAddr::from([127, 0, 0, 1]));
    let peer = Peer::Ip(peer_ip);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(30)));

    let request = match read_request(&mut stream)? {
        Some(request) => request,
        None => return Ok(()),
    };

    // CORS preflight and OAuth well-known discovery probes do not carry a
    // Bearer token; answer them directly without counting against auth throttle.
    if request.method == "OPTIONS" {
        return write_response(stream, 204, "No Content", &[], b"");
    }
    if request.path.starts_with("/.well-known/") {
        return write_response(
            stream,
            404,
            "Not Found",
            &[("Content-Type", "text/plain; charset=utf-8")],
            b"not found",
        );
    }

    let expected = shared
        .token
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    let presented = bearer_token(request.headers.get("authorization").map(String::as_str))
        .or_else(|| request.headers.get("x-api-key").map(|v| v.trim().to_owned()));
    let ok = presented
        .as_deref()
        .is_some_and(|presented| concat_server::constant_time_eq(presented.as_bytes(), expected.as_bytes()));
    // Loopback clients still need the Bearer/X-API-Key token, but must never
    // be locked out with 429 after local wrong-token probes.
    let throttled = !peer_ip.is_loopback();
    if ok {
        if throttled {
            shared.throttle.succeeded(peer);
        }
        shared.record_auth_success();
    } else {
        shared.record_auth_failure();
        if throttled {
            if let Some(wait) = shared.throttle.wait(peer) {
                return write_response(
                    stream,
                    429,
                    "Too Many Requests",
                    &[
                        ("Content-Type", "text/plain; charset=utf-8"),
                        ("Retry-After", &wait.as_secs().max(1).to_string()),
                    ],
                    b"too many failed authentication attempts",
                );
            }
            shared.throttle.failed(peer);
        }
        return write_response(
            stream,
            401,
            "Unauthorized",
            &[
                ("Content-Type", "text/plain; charset=utf-8"),
                ("WWW-Authenticate", "Bearer"),
            ],
            b"unauthorized",
        );
    }

    match (request.method.as_str(), request.path.as_str()) {
        ("POST", "/mcp") => handle_streamable_post(stream, request, shared),
        ("GET", "/mcp") => write_response(
            stream,
            405,
            "Method Not Allowed",
            &[
                ("Allow", "POST, DELETE, OPTIONS"),
                ("Content-Type", "text/plain; charset=utf-8"),
            ],
            b"method not allowed",
        ),
        ("DELETE", "/mcp") => handle_delete(stream, &request, shared),
        ("GET", "/sse") => handle_legacy_sse(stream, shared),
        ("POST", "/messages") => handle_legacy_messages(stream, request, shared),
        _ => write_response(
            stream,
            404,
            "Not Found",
            &[("Content-Type", "text/plain; charset=utf-8")],
            b"not found",
        ),
    }
}

fn read_request(stream: &mut TcpStream) -> Result<Option<HttpRequest>, String> {
    let mut reader = BufReader::new(
        stream
            .try_clone()
            .map_err(|error| format!("could not clone stream: {error}"))?,
    );
    let mut first = String::new();
    let n = reader
        .read_line(&mut first)
        .map_err(|error| format!("could not read request line: {error}"))?;
    if n == 0 {
        return Ok(None);
    }
    let mut parts = first.trim_end_matches(['\r', '\n']).split_whitespace();
    let method = parts.next().unwrap_or_default().to_ascii_uppercase();
    let target = parts.next().unwrap_or("/");
    let _version = parts.next().unwrap_or("HTTP/1.1");
    let (path, query) = parse_target(target);

    let mut headers = HashMap::new();
    let mut header_bytes = 0usize;
    loop {
        let mut line = String::new();
        let n = reader
            .read_line(&mut line)
            .map_err(|error| format!("could not read header: {error}"))?;
        if n == 0 {
            break;
        }
        header_bytes += n;
        if header_bytes > MAX_HEADERS {
            return Err("request headers too large".to_owned());
        }
        if line == "\r\n" || line == "\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
        }
    }

    if headers
        .get("expect")
        .is_some_and(|value| value.to_ascii_lowercase().contains("100-continue"))
    {
        let _ = stream
            .write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
            .and_then(|_| stream.flush());
    }

    let is_chunked = headers
        .get("transfer-encoding")
        .is_some_and(|value| value.to_ascii_lowercase().contains("chunked"));
    let body = if is_chunked {
        read_chunked_body(&mut reader)?
    } else {
        let content_length = headers
            .get("content-length")
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(0);
        if content_length > MAX_BODY {
            return Err("request body too large".to_owned());
        }
        let mut body = vec![0u8; content_length];
        if content_length > 0 {
            reader
                .read_exact(&mut body)
                .map_err(|error| format!("could not read request body: {error}"))?;
        }
        body
    };
    // drain BufReader by dropping it; we've cloned the stream for writing.

    Ok(Some(HttpRequest {
        method,
        path,
        query,
        headers,
        body,
    }))
}

fn read_chunked_body(reader: &mut impl BufRead) -> Result<Vec<u8>, String> {
    let mut body = Vec::new();
    loop {
        let mut size_line = String::new();
        let n = reader
            .read_line(&mut size_line)
            .map_err(|error| format!("could not read chunk size: {error}"))?;
        if n == 0 {
            return Err("unexpected EOF in chunked body".to_owned());
        }
        let hex_part = size_line
            .split(';')
            .next()
            .unwrap_or_default()
            .trim();
        let chunk_len = usize::from_str_radix(hex_part, 16)
            .map_err(|_| "invalid chunk size".to_owned())?;
        if chunk_len == 0 {
            // Drain optional trailer headers until blank line.
            loop {
                let mut trailer = String::new();
                let n = reader
                    .read_line(&mut trailer)
                    .map_err(|error| format!("could not read chunk trailer: {error}"))?;
                if n == 0 || trailer == "\r\n" || trailer == "\n" {
                    break;
                }
            }
            return Ok(body);
        }
        if body.len().saturating_add(chunk_len) > MAX_BODY {
            return Err("request body too large".to_owned());
        }
        let start = body.len();
        body.resize(start + chunk_len, 0);
        reader
            .read_exact(&mut body[start..])
            .map_err(|error| format!("could not read chunk data: {error}"))?;
        let mut crlf = String::new();
        reader
            .read_line(&mut crlf)
            .map_err(|error| format!("could not read chunk terminator: {error}"))?;
    }
}

fn parse_target(target: &str) -> (String, HashMap<String, String>) {
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let mut map = HashMap::new();
    for pair in query.split('&').filter(|part| !part.is_empty()) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        map.insert(url_decode(key), url_decode(value));
    }
    (url_decode(path), map)
}

fn url_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' if i + 2 < bytes.len() => {
                if let (Some(hi), Some(lo)) = (hex(bytes[i + 1]), hex(bytes[i + 2])) {
                    out.push((hi << 4) | lo);
                    i += 3;
                    continue;
                }
                out.push(bytes[i]);
                i += 1;
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn bearer_token(header: Option<&str>) -> Option<String> {
    let header = header?.trim();
    let prefix = "Bearer ";
    if header.len() < prefix.len() || !header[..prefix.len()].eq_ignore_ascii_case(prefix) {
        return None;
    }
    Some(header[prefix.len()..].trim().to_owned())
}

fn write_response(
    mut stream: TcpStream,
    status: u16,
    reason: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> Result<(), String> {
    let mut head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nConnection: close\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Allow-Headers: Authorization, Content-Type, Accept, Mcp-Session-Id, X-API-Key\r\nAccess-Control-Allow-Methods: GET, POST, DELETE, OPTIONS\r\nAccess-Control-Expose-Headers: Mcp-Session-Id\r\n",
        body.len()
    );
    for (name, value) in headers {
        head.push_str(name);
        head.push_str(": ");
        head.push_str(value);
        head.push_str("\r\n");
    }
    head.push_str("\r\n");
    stream
        .write_all(head.as_bytes())
        .and_then(|_| stream.write_all(body))
        .and_then(|_| stream.flush())
        .map_err(|error| format!("could not write response: {error}"))
}

fn handle_delete(stream: TcpStream, request: &HttpRequest, shared: &Shared) -> Result<(), String> {
    if let Some(session_id) = request.headers.get("mcp-session-id")
        && let Ok(mut sessions) = shared.sessions.lock()
    {
        sessions.remove(session_id);
    }
    write_response(stream, 204, "No Content", &[], b"").map(|_| ())
}

fn handle_streamable_post(
    mut stream: TcpStream,
    request: HttpRequest,
    shared: &Shared,
) -> Result<(), String> {
    let message: Value = match serde_json::from_slice(&request.body) {
        Ok(message) => message,
        Err(error) => {
            let reply = json!({
                "jsonrpc": "2.0",
                "id": null,
                "error": { "code": -32700, "message": format!("not JSON: {error}") }
            });
            let body = serde_json::to_vec(&reply).unwrap_or_default();
            return write_response(
                stream,
                400,
                "Bad Request",
                &[("Content-Type", "application/json")],
                &body,
            );
        }
    };
    shared.record_request(&message);
    let is_notification = is_notification(&message);
    let wants_sse = request
        .headers
        .get("accept")
        .map(|v| v.contains("text/event-stream"))
        .unwrap_or(false)
        && has_progress_token(&message);

    // Session id: accept provided one, or mint one.
    let session_id = request
        .headers
        .get("mcp-session-id")
        .cloned()
        .unwrap_or_else(|| next_session_id(shared));

    // Per-session cancellation registry (shared across POSTs for this session).
    let cancels = {
        let mut sessions = shared
            .sessions
            .lock()
            .map_err(|_| "session lock poisoned".to_owned())?;
        let entry = sessions.entry(session_id.clone()).or_insert_with(|| SseSession {
            sender: {
                let (tx, _rx) = mpsc::channel();
                tx
            },
            cancels: Arc::new(Mutex::new(crate::protocol::Cancels::default())),
        });
        Arc::clone(&entry.cancels)
    };

    if is_notification || message.get("method").is_none() {
        if is_notification {
            Server::handle_notification(&message, &cancels);
        }
        return write_response(
            stream,
            202,
            "Accepted",
            &[("Mcp-Session-Id", &session_id)],
            b"",
        );
    }

    if wants_sse {
        write_sse_head(&mut stream, &session_id)?;
        let (tx, rx) = mpsc::channel::<Value>();
        let output = Output::channel(tx);
        let output_for_reply = output.clone();
        let backend_arc = Arc::clone(&shared.backend);
        let cancels_for_worker = Arc::clone(&cancels);
        let worker = std::thread::spawn(move || {
            let mut server = Server::with_cancels(Toolbox::new(), output, cancels_for_worker);
            let mut backend = match backend_arc.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            if let Some(reply) = server.handle_message(message, backend.as_mut()) {
                output_for_reply.send(&reply);
            }
        });
        // Forward messages as SSE.
        while let Ok(msg) = rx.recv() {
            if !write_sse_message(&mut stream, &msg)? {
                break;
            }
        }
        let _ = worker.join();
        // End of stream; client closes.
        return Ok(());
    }

    // Plain JSON response.
    let (tx, rx) = mpsc::channel::<Value>();
    let mut server = Server::with_cancels(Toolbox::new(), Output::channel(tx), cancels);
    let mut backend = shared
        .backend
        .lock()
        .map_err(|_| "backend lock poisoned".to_owned())?;
    let reply = server.handle_message(message, backend.as_mut());
    drop(backend);
    // Drain any incidental messages (shouldn't be any without SSE progress).
    let _ = rx.try_recv();

    let reply = reply.unwrap_or_else(|| {
        json!({"jsonrpc":"2.0","id":null,"error":{"code":-32603,"message":"internal error"}})
    });
    let body = serde_json::to_vec(&reply).map_err(|error| format!("could not encode reply: {error}"))?;
    write_response(
        stream,
        200,
        "OK",
        &[
            ("Content-Type", "application/json"),
            ("Mcp-Session-Id", &session_id),
        ],
        &body,
    )
    .map(|_| ())
}

fn handle_legacy_sse(mut stream: TcpStream, shared: &Shared) -> Result<(), String> {
    shared.record_sse_open();
    let session_id = next_session_id(shared);
    let (tx, rx): (Sender<Value>, Receiver<Value>) = mpsc::channel();
    {
        let mut sessions = shared
            .sessions
            .lock()
            .map_err(|_| "session lock poisoned".to_owned())?;
        sessions.insert(
            session_id.clone(),
            SseSession {
                sender: tx,
                cancels: Arc::new(Mutex::new(crate::protocol::Cancels::default())),
            },
        );
    }

    write_sse_head(&mut stream, &session_id)?;
    // Legacy SSE transport announces endpoint event.
    let endpoint = format!("/messages?sessionId={session_id}");
    write_sse_event(&mut stream, "endpoint", &endpoint)?;

    let _ = stream.set_read_timeout(Some(SSE_PING_EVERY));
    while !shared.stop.load(Ordering::Relaxed) {
        match rx.recv_timeout(SSE_PING_EVERY) {
            Ok(msg) => {
                if !write_sse_message(&mut stream, &msg)? {
                    break;
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                // Comment ping.
                if stream.write_all(b": ping\n\n").and_then(|_| stream.flush()).is_err() {
                    break;
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }

    if let Ok(mut sessions) = shared.sessions.lock() {
        sessions.remove(&session_id);
    }
    Ok(())
}

fn handle_legacy_messages(
    stream: TcpStream,
    request: HttpRequest,
    shared: &Shared,
) -> Result<(), String> {
    let session_id = match request.query.get("sessionId") {
        Some(id) => id.clone(),
        None => {
            return write_response(
                stream,
                400,
                "Bad Request",
                &[("Content-Type", "text/plain; charset=utf-8")],
                b"missing sessionId",
            )
            .map(|_| ());
        }
    };
    let session = {
        let sessions = shared
            .sessions
            .lock()
            .map_err(|_| "session lock poisoned".to_owned())?;
        sessions.get(&session_id).cloned()
    };
    let Some(session) = session else {
        return write_response(
            stream,
            404,
            "Not Found",
            &[("Content-Type", "text/plain; charset=utf-8")],
            b"unknown session",
        )
        .map(|_| ());
    };

    let message: Value = match serde_json::from_slice(&request.body) {
        Ok(message) => message,
        Err(error) => {
            let reply = json!({
                "jsonrpc": "2.0",
                "id": null,
                "error": { "code": -32700, "message": format!("not JSON: {error}") }
            });
            let body = serde_json::to_vec(&reply).unwrap_or_default();
            return write_response(
                stream,
                400,
                "Bad Request",
                &[("Content-Type", "application/json")],
                &body,
            );
        }
    };
    shared.record_request(&message);
    // Accept first, process async.
    write_response(stream, 202, "Accepted", &[], b"")?;

    if is_notification(&message) {
        Server::handle_notification(&message, &session.cancels);
        return Ok(());
    }

    let backend_arc = Arc::clone(&shared.backend);
    let sender = session.sender.clone();
    let cancels = Arc::clone(&session.cancels);
    let _ = std::thread::Builder::new()
        .name("concat-mcp-legacy-msg".to_owned())
        .spawn(move || {
            let (tx, rx) = mpsc::channel::<Value>();
            // Forward progress/replies from protocol output to the SSE session.
            let forward = {
                let sender = sender.clone();
                std::thread::spawn(move || {
                    while let Ok(msg) = rx.recv() {
                        let _ = sender.send(msg);
                    }
                })
            };
            let mut server = Server::with_cancels(Toolbox::new(), Output::channel(tx.clone()), cancels);
            let mut backend = match backend_arc.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            if let Some(reply) = server.handle_message(message, backend.as_mut()) {
                let _ = tx.send(reply);
            }
            drop(tx);
            drop(server);
            let _ = forward.join();
        });
    Ok(())
}

fn next_session_id(shared: &Shared) -> String {
    let n = shared.next_session.fetch_add(1, Ordering::Relaxed);
    format!("mcp-{n}")
}

fn is_notification(message: &Value) -> bool {
    message.get("method").is_some() && message.get("id").is_none()
}

fn has_progress_token(message: &Value) -> bool {
    message
        .pointer("/params/_meta/progressToken")
        .is_some()
}

fn write_sse_head(stream: &mut TcpStream, session_id: &str) -> Result<(), String> {
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: close\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Expose-Headers: Mcp-Session-Id\r\nMcp-Session-Id: {session_id}\r\n\r\n"
    );
    stream
        .write_all(head.as_bytes())
        .and_then(|_| stream.flush())
        .map_err(|error| format!("could not write SSE head: {error}"))
}

fn write_sse_event(stream: &mut TcpStream, event: &str, data: &str) -> Result<(), String> {
    let mut block = String::new();
    block.push_str("event: ");
    block.push_str(event);
    block.push('\n');
    for line in data.lines() {
        block.push_str("data: ");
        block.push_str(line);
        block.push('\n');
    }
    block.push('\n');
    stream
        .write_all(block.as_bytes())
        .and_then(|_| stream.flush())
        .map_err(|error| format!("could not write SSE event: {error}"))
}

fn write_sse_message(stream: &mut TcpStream, message: &Value) -> Result<bool, String> {
    let data = serde_json::to_string(message)
        .map_err(|error| format!("could not encode SSE message: {error}"))?;
    let ok = write_sse_event(stream, "message", &data).is_ok();
    Ok(ok)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::Backend;
    use concat_api::{ApiError, Request};
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpStream;
    use std::time::Duration;

    struct TestBackend;

    impl Backend for TestBackend {
        fn call(&mut self, _: Request) -> Result<Value, ApiError> {
            Ok(json!({ "ok": true }))
        }

        fn describe(&self) -> Value {
            json!({ "mode": "test" })
        }
    }

    fn start_server() -> HttpServer {
        HttpServer::start(
            HttpConfig {
                address: SocketAddr::from((IpAddr::from([127, 0, 0, 1]), 0)),
                token: Some("test-token-1234567890".to_owned()),
                max_connections: 16,
            },
            Box::new(TestBackend),
        )
        .expect("server starts")
    }

    fn connect(addr: SocketAddr) -> TcpStream {
        let stream = TcpStream::connect(addr).expect("connect");
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        stream
    }

    fn send_http(
        addr: SocketAddr,
        req: &str,
        body: &[u8],
        headers: &[(&str, &str)],
    ) -> (u16, HashMap<String, String>, Vec<u8>) {
        let mut stream = connect(addr);
        let mut head = format!("{req}\r\nContent-Length: {}\r\nConnection: close\r\n", body.len());
        for (name, value) in headers {
            head.push_str(name);
            head.push_str(": ");
            head.push_str(value);
            head.push_str("\r\n");
        }
        head.push_str("\r\n");
        stream.write_all(head.as_bytes()).unwrap();
        stream.write_all(body).unwrap();
        stream.flush().unwrap();

        let mut reader = BufReader::new(stream);
        let mut status_line = String::new();
        reader.read_line(&mut status_line).unwrap();
        let status = status_line
            .split_whitespace()
            .nth(1)
            .unwrap_or("0")
            .parse::<u16>()
            .unwrap();
        let mut headers_out = HashMap::new();
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            if line == "\r\n" || line == "\n" || line.is_empty() {
                break;
            }
            if let Some((name, value)) = line.split_once(':') {
                headers_out.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
            }
        }
        let mut body_out = Vec::new();
        if let Some(len) = headers_out.get("content-length").and_then(|v| v.parse::<usize>().ok()) {
            body_out.resize(len, 0);
            reader.read_exact(&mut body_out).unwrap();
        } else {
            // read to end (for SSE / close-delimited)
            let _ = reader.read_to_end(&mut body_out);
        }
        (status, headers_out, body_out)
    }

    fn jsonrpc_request(id: i64, method: &str, params: Value) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params
        }))
        .unwrap()
    }

    #[test]
    fn rejects_missing_or_bad_auth() {
        let server = start_server();
        let body = jsonrpc_request(1, "tools/list", json!({}));
        let (status, _, _) = send_http(server.address(), "POST /mcp HTTP/1.1", &body, &[("Host", "localhost")]);
        assert_eq!(status, 401);

        let (status, _, _) = send_http(
            server.address(),
            "POST /mcp HTTP/1.1",
            &body,
            &[("Host", "localhost"), ("Authorization", "Bearer wrong-token-000000")],
        );
        assert_eq!(status, 401);
    }

    #[test]
    fn loopback_never_throttles_and_tracks_telemetry() {
        let server = start_server();
        let body = jsonrpc_request(1, "tools/list", json!({}));
        for _ in 0..6 {
            let (status, _, _) = send_http(
                server.address(),
                "POST /mcp HTTP/1.1",
                &body,
                &[("Host", "localhost"), ("Authorization", "Bearer wrong-token-000000")],
            );
            assert_eq!(status, 401, "loopback must get 401, never 429");
        }
        let stats = server.stats();
        assert_eq!(stats.auth_failures, 6);
        assert_eq!(
            stats.last_auth_error,
            "401 Unauthorized (invalid or missing Bearer token)"
        );
        assert!(stats.last_auth_error_ms > 0);
        assert_eq!(stats.total_requests, 0);
        assert!(stats.last_client.is_empty());

        let init = jsonrpc_request(1, "initialize", json!({
            "protocolVersion": "2025-11-25",
            "capabilities": {},
            "clientInfo": {"name": "claude-desktop", "version": "1"}
        }));
        let (status, _, _) = send_http(
            server.address(),
            "POST /mcp HTTP/1.1",
            &init,
            &[("Host", "localhost"), ("Authorization", "Bearer test-token-1234567890")],
        );
        assert_eq!(status, 200);
        let stats = server.stats();
        assert_eq!(stats.auth_failures, 6);
        assert_eq!(stats.total_requests, 1);
        assert_eq!(stats.last_client, "claude-desktop");
        assert!(stats.last_seen_ms > 0);
        assert_eq!(stats.last_auth_error, "");
        assert_eq!(stats.last_auth_error_ms, 0);
        assert_eq!(stats.active_sessions, 1);
    }

    #[test]
    fn streamable_http_initialize_and_tools_list_and_call() {
        let server = start_server();
        let auth = ("Authorization", "Bearer test-token-1234567890");

        // initialize
        let init = jsonrpc_request(1, "initialize", json!({
            "protocolVersion": "2025-11-25",
            "capabilities": {},
            "clientInfo": {"name": "test", "version": "1"}
        }));
        let (status, headers, body) = send_http(
            server.address(),
            "POST /mcp HTTP/1.1",
            &init,
            &[("Host", "localhost"), auth, ("Content-Type", "application/json")],
        );
        assert_eq!(status, 200);
        assert!(headers.get("mcp-session-id").is_some());
        let reply: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(reply["id"], 1);
        assert_eq!(reply["result"]["serverInfo"]["name"], "concat");

        // tools/list
        let list = jsonrpc_request(2, "tools/list", json!({}));
        let (status, _, body) = send_http(
            server.address(),
            "POST /mcp HTTP/1.1",
            &list,
            &[("Host", "localhost"), auth, ("Content-Type", "application/json")],
        );
        assert_eq!(status, 200);
        let reply: Value = serde_json::from_slice(&body).unwrap();
        assert!(reply["result"]["tools"].is_array());
        let tools = reply["result"]["tools"].as_array().unwrap();
        assert!(tools.iter().any(|t| t["name"] == "project_list"));

        // tools/call (version calls backend directly; use concat_version which goes through method)
        let call = jsonrpc_request(3, "tools/call", json!({
            "name": "concat_version",
            "arguments": {}
        }));
        let (status, _, body) = send_http(
            server.address(),
            "POST /mcp HTTP/1.1",
            &call,
            &[("Host", "localhost"), auth, ("Content-Type", "application/json")],
        );
        assert_eq!(status, 200);
        let reply: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(reply["id"], 3);
        // result has content
        assert!(reply["result"]["content"].is_array());
    }

    #[test]
    fn streamable_get_is_405_and_delete_is_204() {
        let server = start_server();
        let auth = ("Authorization", "Bearer test-token-1234567890");
        let (status, headers, _) = send_http(server.address(), "GET /mcp HTTP/1.1", b"", &[("Host", "localhost"), auth]);
        assert_eq!(status, 405);
        assert!(headers.get("allow").unwrap().contains("POST"));

        let (status, _, _) = send_http(server.address(), "DELETE /mcp HTTP/1.1", b"", &[("Host", "localhost"), auth]);
        assert_eq!(status, 204);
    }

    #[test]
    fn legacy_sse_and_messages_flow() {
        let server = start_server();
        let auth = "Bearer test-token-1234567890";

        // Open SSE stream.
        let mut sse = connect(server.address());
        let req = format!(
            "GET /sse HTTP/1.1\r\nHost: localhost\r\nAuthorization: {auth}\r\nAccept: text/event-stream\r\nConnection: close\r\n\r\n"
        );
        sse.write_all(req.as_bytes()).unwrap();
        sse.flush().unwrap();
        let mut reader = BufReader::new(sse.try_clone().unwrap());

        // Read headers.
        let mut status_line = String::new();
        reader.read_line(&mut status_line).unwrap();
        assert!(status_line.contains("200"));
        let mut session_id = String::new();
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            if line == "\r\n" || line == "\n" { break; }
            if let Some((name, value)) = line.split_once(':') {
                if name.trim().eq_ignore_ascii_case("mcp-session-id") {
                    session_id = value.trim().to_owned();
                }
            }
        }
        assert!(!session_id.is_empty(), "session id");

        // Read endpoint event.
        let mut event = String::new();
        let mut data = String::new();
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            if line.starts_with("event:") {
                event = line.trim_start_matches("event:").trim().to_owned();
            } else if line.starts_with("data:") {
                data = line.trim_start_matches("data:").trim().to_owned();
            } else if line == "\n" || line == "\r\n" {
                if !event.is_empty() { break; }
            }
        }
        assert_eq!(event, "endpoint");
        assert!(data.contains("sessionId="));

        // Send initialize via /messages.
        let msg = serde_json::to_vec(&json!({
            "jsonrpc":"2.0","id":1,"method":"initialize",
            "params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"t","version":"1"}}
        })).unwrap();
        let (status, _, _) = send_http(
            server.address(),
            &format!("POST /messages?sessionId={session_id} HTTP/1.1"),
            &msg,
            &[("Host", "localhost"), ("Authorization", auth), ("Content-Type", "application/json")],
        );
        assert_eq!(status, 202);

        // Read reply from SSE.
        let mut got_reply = false;
        let mut buf_event = String::new();
        let mut buf_data = String::new();
        for _ in 0..50 {
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap() == 0 { break; }
            if line.starts_with("event:") {
                buf_event = line.trim_start_matches("event:").trim().to_owned();
            } else if line.starts_with("data:") {
                buf_data = line.trim_start_matches("data:").trim().to_owned();
            } else if line == "\n" || line == "\r\n" {
                if buf_event == "message" {
                    let v: Value = serde_json::from_str(&buf_data).unwrap();
                    if v["id"] == 1 {
                        assert_eq!(v["result"]["serverInfo"]["name"], "concat");
                        got_reply = true;
                        break;
                    }
                }
                buf_event.clear();
                buf_data.clear();
            }
        }
        assert!(got_reply, "should receive initialize reply on SSE");
    }

    #[test]
    fn token_rotation_requires_new_token() {
        let server = start_server();
        let old = server.token();
        let new = server.rotate_token().expect("rotate");
        assert_ne!(old, new);

        let body = jsonrpc_request(1, "tools/list", json!({}));
        let (status, _, _) = send_http(
            server.address(),
            "POST /mcp HTTP/1.1",
            &body,
            &[("Host", "localhost"), ("Authorization", "Bearer test-token-1234567890")],
        );
        assert_eq!(status, 401);

        let (status, _, _) = send_http(
            server.address(),
            "POST /mcp HTTP/1.1",
            &body,
            &[("Host", "localhost"), ("Authorization", &format!("Bearer {new}"))],
        );
        assert_eq!(status, 200);
    }

    #[test]
    fn options_and_well_known_do_not_trigger_auth_or_throttle() {
        let server = start_server();
        for _ in 0..5 {
            let (status, headers, _) =
                send_http(server.address(), "OPTIONS /mcp HTTP/1.1", b"", &[("Host", "localhost")]);
            assert_eq!(status, 204);
            assert_eq!(headers.get("access-control-allow-origin").map(String::as_str), Some("*"));

            let (status, _, _) = send_http(
                server.address(),
                "GET /.well-known/oauth-protected-resource HTTP/1.1",
                b"",
                &[("Host", "localhost")],
            );
            assert_eq!(status, 404);
        }

        let body = jsonrpc_request(1, "tools/list", json!({}));
        let (status, _, _) = send_http(
            server.address(),
            "POST /mcp HTTP/1.1",
            &body,
            &[("Host", "localhost"), ("Authorization", "Bearer test-token-1234567890")],
        );
        assert_eq!(status, 200);
    }

    #[test]
    fn valid_token_is_not_blocked_after_failed_attempts() {
        let server = start_server();
        let body = jsonrpc_request(1, "tools/list", json!({}));
        for _ in 0..5 {
            let (status, _, _) = send_http(
                server.address(),
                "POST /mcp HTTP/1.1",
                &body,
                &[("Host", "localhost"), ("Authorization", "Bearer wrong-token-000000")],
            );
            assert_eq!(status, 401);
        }

        // Valid token on loopback always succeeds.
        let (status, _, _) = send_http(
            server.address(),
            "POST /mcp HTTP/1.1",
            &body,
            &[("Host", "localhost"), ("Authorization", "Bearer test-token-1234567890")],
        );
        assert_eq!(status, 200);

        // Non-loopback peers are throttled after repeated bad tokens, and cleared on valid auth.
        let throttle = Throttle::default();
        let remote = Peer::Ip("192.0.2.10".parse().unwrap());
        for _ in 0..4 {
            throttle.failed(remote);
        }
        assert!(throttle.wait(remote).is_some());
        throttle.succeeded(remote);
        assert!(throttle.wait(remote).is_none());
    }

    #[test]
    fn chunked_body_and_x_api_key_work() {
        let server = start_server();
        let payload = jsonrpc_request(1, "tools/list", json!({}));
        let chunked = format!("{:x}\r\n{}\r\n0\r\n\r\n", payload.len(), String::from_utf8(payload).unwrap());
        let mut stream = connect(server.address());
        let req = format!(
            "POST /mcp HTTP/1.1\r\nHost: localhost\r\nX-API-Key: test-token-1234567890\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{chunked}"
        );
        stream.write_all(req.as_bytes()).unwrap();
        stream.flush().unwrap();
        let mut raw = String::new();
        stream.read_to_string(&mut raw).unwrap();
        assert!(raw.starts_with("HTTP/1.1 200 OK"), "{raw}");
        assert!(raw.contains("project_list"), "{raw}");
    }
}
