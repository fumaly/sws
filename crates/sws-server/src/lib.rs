//! WebSocket server for SWS.
//!
//! The server owns the listening socket in standalone mode: it accepts TCP
//! (optionally TLS) connections, parses and validates the HTTP upgrade
//! request, applies the configured limits, asks the embedder for an accept
//! decision (so application level checks such as `verifyClient` and
//! `handleProtocols` can run), completes the handshake and hands the stream
//! to the embedder, which starts the protocol engine from `sws-core`.
//!
//! Connections accepted by an external HTTP server can be upgraded with
//! [`upgrade_external`] using the same validation and decision flow.

#![forbid(unsafe_code)]

use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::net::TcpListener as StdTcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use socket2::{Domain, Protocol, Socket, Type};
use sws_compression::{negotiate_server, DeflateContext, DeflateOptions};
use sws_core::ConnectionConfig;
use sws_transport::http::{
    build_error_response, build_handshake_response, parse_request, validate_upgrade_request,
    HttpRequest, Rejection, DEFAULT_MAX_HEADER_SIZE,
};
use sws_transport::{build_server_config, Stream, TlsError, TlsServerOptions};
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, Notify};
use tokio_rustls::TlsAcceptor;

/// Time allowed for an accepted connection to send its HTTP request head.
pub const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// Time an embedder may take to answer an [`ServerEvent::Upgrade`] request.
pub const DEFAULT_DECISION_TIMEOUT: Duration = Duration::from_secs(30);
/// Maximum number of pending connections accepted but not yet upgraded or
/// rejected, regardless of `max_connections`.
pub const DEFAULT_MAX_PENDING: usize = 1024;

#[derive(Debug, Clone)]
pub struct ServerOptions {
    /// Address to bind. `"0.0.0.0"` listens on every IPv4 interface.
    pub host: String,
    /// Port to bind; `0` picks a free port.
    pub port: u16,
    /// Listen backlog.
    pub backlog: u32,
    /// When set, only requests whose path (without the query string) equals
    /// this value are upgraded; others receive `400 Bad Request`.
    pub path: Option<String>,
    pub max_payload: usize,
    pub per_message_deflate: Option<DeflateOptions>,
    /// Maximum number of simultaneously accepted connections. `0` = unlimited.
    pub max_connections: usize,
    /// Maximum number of connections that have been accepted but have not
    /// completed their handshake. Excess connections receive `503`.
    pub max_pending: usize,
    pub handshake_timeout: Duration,
    pub decision_timeout: Duration,
    pub max_header_size: usize,
    /// Extra headers sent with the `101 Switching Protocols` response.
    pub headers: Vec<(String, String)>,
    pub tls: Option<TlsServerOptions>,
    /// Connection level limits forwarded to `sws-core`.
    pub connection: ConnectionTuning,
}

/// Connection level limits forwarded to every accepted connection.
#[derive(Debug, Clone)]
pub struct ConnectionTuning {
    pub skip_utf8_validation: bool,
    pub auto_pong: bool,
    pub max_pending_auto_pongs: usize,
    pub max_fragments: u32,
    pub close_timeout: Duration,
    pub write_buffer_limit: usize,
    pub write_timeout: Duration,
    pub idle_timeout: Option<Duration>,
    pub heartbeat: Option<sws_core::Heartbeat>,
}

impl Default for ConnectionTuning {
    fn default() -> Self {
        ConnectionTuning {
            skip_utf8_validation: false,
            auto_pong: true,
            max_pending_auto_pongs: sws_core::DEFAULT_MAX_PENDING_AUTO_PONGS,
            max_fragments: sws_core::DEFAULT_MAX_FRAGMENTS,
            close_timeout: sws_core::DEFAULT_CLOSE_TIMEOUT,
            write_buffer_limit: sws_core::DEFAULT_WRITE_BUFFER_LIMIT,
            write_timeout: sws_core::DEFAULT_WRITE_TIMEOUT,
            idle_timeout: None,
            heartbeat: None,
        }
    }
}

impl Default for ServerOptions {
    fn default() -> Self {
        ServerOptions {
            host: "0.0.0.0".to_owned(),
            port: 0,
            backlog: 1024,
            path: None,
            max_payload: sws_core::DEFAULT_MAX_PAYLOAD,
            per_message_deflate: None,
            max_connections: 0,
            max_pending: DEFAULT_MAX_PENDING,
            handshake_timeout: DEFAULT_HANDSHAKE_TIMEOUT,
            decision_timeout: DEFAULT_DECISION_TIMEOUT,
            max_header_size: DEFAULT_MAX_HEADER_SIZE,
            headers: Vec::new(),
            tls: None,
            connection: ConnectionTuning::default(),
        }
    }
}

impl ServerOptions {
    pub fn validate(&self) -> Result<(), ServerError> {
        if let Some(deflate) = &self.per_message_deflate {
            deflate.validate().map_err(ServerError::InvalidOptions)?;
        }
        if self.host.parse::<std::net::IpAddr>().is_err() {
            return Err(ServerError::InvalidOptions(format!(
                "host must be an IP address, got {:?} (resolve hostnames before binding)",
                self.host
            )));
        }
        Ok(())
    }

    pub fn connection_config(&self, deflate: Option<Box<DeflateContext>>) -> ConnectionConfig {
        ConnectionConfig {
            max_payload: self.max_payload,
            skip_utf8_validation: self.connection.skip_utf8_validation,
            auto_pong: self.connection.auto_pong,
            max_pending_auto_pongs: self.connection.max_pending_auto_pongs,
            max_fragments: self.connection.max_fragments,
            close_timeout: self.connection.close_timeout,
            write_buffer_limit: self.connection.write_buffer_limit,
            write_timeout: self.connection.write_timeout,
            idle_timeout: self.connection.idle_timeout,
            heartbeat: self.connection.heartbeat,
            deflate,
            ..ConnectionConfig::default()
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorSource {
    Listener,
    TlsHandshake,
}

#[derive(Debug, Error)]
pub enum ServerError {
    #[error("failed to bind {host}:{port}: {source}")]
    Bind {
        host: String,
        port: u16,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid server options: {0}")]
    InvalidOptions(String),
    #[error("TLS configuration error: {0}")]
    Tls(#[from] TlsError),
}

/// What the embedder knows about a client when the handshake is pending.
#[derive(Debug, Clone)]
pub struct RequestInfo {
    pub method: String,
    /// Raw request target, e.g. `/chat?room=1`.
    pub target: String,
    /// Header names in lower case, like Node.js.
    pub headers: Vec<(String, String)>,
    pub remote_address: Option<SocketAddr>,
    pub encrypted: bool,
}

impl RequestInfo {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    /// Path without the query string.
    pub fn path(&self) -> &str {
        self.target.split('?').next().unwrap_or("/")
    }
}

impl From<&HttpRequest> for RequestInfo {
    fn from(request: &HttpRequest) -> Self {
        RequestInfo {
            method: request.method.clone(),
            target: request.target.clone(),
            headers: request
                .headers
                .iter()
                .map(|(k, v)| (k.to_owned(), v.to_owned()))
                .collect(),
            remote_address: None,
            encrypted: false,
        }
    }
}

/// The embedder's answer to an upgrade request.
#[derive(Debug, Clone)]
pub enum Decision {
    /// Accept the connection. `protocol` selects one of the offered
    /// subprotocols; `headers` are added to the `101` response.
    Accept {
        protocol: Option<String>,
        headers: Vec<(String, String)>,
    },
    /// Refuse the connection with an HTTP response.
    Reject {
        status: u16,
        body: String,
        headers: Vec<(String, String)>,
    },
}

/// Keeps a connection counted against `max_connections` until dropped.
pub struct ConnectionPermit {
    active: Arc<AtomicUsize>,
}

impl fmt::Debug for ConnectionPermit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectionPermit").finish_non_exhaustive()
    }
}

impl Drop for ConnectionPermit {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::AcqRel);
    }
}

/// A fully upgraded connection ready for the protocol engine.
pub struct Accepted {
    pub stream: Stream,
    /// Bytes received after the HTTP request head.
    pub leftover: Vec<u8>,
    /// Embedder tag echoed from the upgrade request (`0` for standalone).
    pub tag: u64,
    pub request: RequestInfo,
    pub protocol: Option<String>,
    pub extensions: Option<String>,
    pub deflate: Option<Box<DeflateContext>>,
    /// Keep alive for as long as the connection exists.
    pub permit: ConnectionPermit,
}

#[derive(Debug)]
pub enum ServerEvent {
    /// An upgrade request passed protocol validation. The embedder must
    /// answer on `respond` within `decision_timeout`.
    Upgrade {
        request: RequestInfo,
        /// Opaque value supplied by the embedder for external upgrades (`0`
        /// for connections accepted by the standalone listener).
        tag: u64,
        /// Raw `Sec-WebSocket-Extensions` offer, when present.
        extensions: Option<String>,
        /// Subprotocols offered by the client, in order.
        protocols: Vec<String>,
        respond: oneshot::Sender<Decision>,
    },
    /// The handshake completed.
    Connection(Accepted),
    /// A request was refused before or after an upgrade decision.
    Rejected {
        request: Option<RequestInfo>,
        status: u16,
        tag: u64,
    },
    /// Non-fatal error. `source` tells whether it concerns the listener
    /// itself (`Listener`) or a client that failed its TLS handshake
    /// (`TlsHandshake`), which the embedder may surface differently.
    Error {
        message: String,
        source: ErrorSource,
    },
}

impl fmt::Debug for Accepted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Accepted")
            .field("request", &self.request)
            .field("protocol", &self.protocol)
            .field("extensions", &self.extensions)
            .finish()
    }
}

/// A standalone WebSocket server owning its listening socket.
pub struct WebSocketServer {
    local_addr: SocketAddr,
    shutdown: Arc<Notify>,
    /// Set once the accept loop dropped the listening socket.
    listener_released: Arc<(Mutex<bool>, Condvar)>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl WebSocketServer {
    /// Binds and starts accepting connections. Events are delivered on
    /// `events`; drop the receiver to stop the server.
    pub async fn bind(
        options: ServerOptions,
        events: mpsc::Sender<ServerEvent>,
    ) -> Result<Self, ServerError> {
        options.validate()?;
        let addr = SocketAddr::new(options.host.parse().expect("validated"), options.port);
        let listener =
            bind_with_backlog(addr, options.backlog).map_err(|source| ServerError::Bind {
                host: options.host.clone(),
                port: options.port,
                source,
            })?;
        let local_addr = listener.local_addr().map_err(|source| ServerError::Bind {
            host: options.host.clone(),
            port: options.port,
            source,
        })?;
        let shutdown = Arc::new(Notify::new());
        let listener_released = Arc::new((Mutex::new(false), Condvar::new()));
        let task = tokio::spawn(accept_loop(
            listener,
            options,
            events,
            shutdown.clone(),
            listener_released.clone(),
        ));
        Ok(WebSocketServer {
            local_addr,
            shutdown,
            listener_released,
            task: Some(task),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Stops accepting new connections. Existing connections are unaffected.
    ///
    /// Returns once the listening socket is closed, so the port can be
    /// bound again right away (like `http.Server.close()` in Node.js).
    ///
    /// The accept loop runs on the runtime; this call waits for it to drop
    /// the socket, for at most half a second. On a multi-threaded runtime,
    /// including the one inside the Node.js addon, that takes a few
    /// microseconds. On a current-thread runtime the caller must yield for
    /// the loop to run; the wait then ends at the deadline and
    /// [`finished`](Self::finished) reports the actual completion.
    pub fn close(&self) {
        self.shutdown.notify_one();
        let (released, condvar) = &*self.listener_released;
        let released = released.lock().unwrap_or_else(|err| err.into_inner());
        let _ =
            condvar.wait_timeout_while(released, Duration::from_millis(500), |released| !*released);
    }

    /// Waits for the accept loop to finish after [`close`](Self::close).
    pub async fn finished(&mut self) {
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

/// Binds a TCP listener with the given listen backlog.
///
/// `TcpListener::bind` listens with the standard library's fixed backlog of
/// 128, so a burst of concurrent connections overflows the accept queue and
/// the kernel drops the clients' SYNs, which they retry after one second.
/// The `backlog` option is applied here instead.
fn bind_with_backlog(addr: SocketAddr, backlog: u32) -> io::Result<TcpListener> {
    let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
    // Like Node.js's `net.Server`, so that a restart can rebind the port
    // while old connections to the previous process are still closing. Not on
    // Windows, where `SO_REUSEADDR` lets a second socket bind a port that is
    // already listening (Node.js does not set it there either).
    #[cfg(not(windows))]
    socket.set_reuse_address(true)?;
    socket.bind(&addr.into())?;
    socket.listen(backlog as i32)?;
    socket.set_nonblocking(true)?;
    TcpListener::from_std(StdTcpListener::from(socket))
}

async fn accept_loop(
    listener: TcpListener,
    options: ServerOptions,
    events: mpsc::Sender<ServerEvent>,
    shutdown: Arc<Notify>,
    released: Arc<(Mutex<bool>, Condvar)>,
) {
    accept_connections(listener, options, events, shutdown).await;
    // The listening socket is dropped; wake a `close()` waiting for it.
    *released.0.lock().unwrap_or_else(|err| err.into_inner()) = true;
    released.1.notify_all();
}

async fn accept_connections(
    listener: TcpListener,
    options: ServerOptions,
    events: mpsc::Sender<ServerEvent>,
    shutdown: Arc<Notify>,
) {
    let tls = match &options.tls {
        Some(tls) => match build_server_config(tls) {
            Ok(config) => Some(TlsAcceptor::from(Arc::new(config))),
            Err(err) => {
                let _ = events
                    .send(ServerEvent::Error {
                        message: format!("TLS configuration failed: {err}"),
                        source: ErrorSource::Listener,
                    })
                    .await;
                return;
            }
        },
        None => None,
    };
    let active = Arc::new(AtomicUsize::new(0));
    let pending = Arc::new(AtomicUsize::new(0));
    loop {
        tokio::select! {
            biased;
            _ = shutdown.notified() => break,
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    let count = active.fetch_add(1, Ordering::AcqRel) + 1;
                    let waiting = pending.fetch_add(1, Ordering::AcqRel) + 1;
                    let over_limit = (options.max_connections != 0 && count > options.max_connections)
                        || waiting > options.max_pending;
                    if over_limit {
                        active.fetch_sub(1, Ordering::AcqRel);
                        pending.fetch_sub(1, Ordering::AcqRel);
                        let status = if options.max_connections != 0 && count > options.max_connections { 503 } else { 429 };
                        tokio::spawn(reject_socket(stream, status));
                        continue;
                    }
                    let permit = ConnectionPermit { active: active.clone() };
                    let options = options.clone();
                    let events = events.clone();
                    let tls = tls.clone();
                    let pending = pending.clone();
                    tokio::spawn(async move {
                        let result = handshake(stream, tls, &options, &events, permit).await;
                        pending.fetch_sub(1, Ordering::AcqRel);
                        if let Err(err) = result {
                            let _ = events
                                .send(ServerEvent::Error {
                                    message: err.to_string(),
                                    source: ErrorSource::TlsHandshake,
                                })
                                .await;
                        }
                    });
                }
                Err(err) => {
                    // Back off so a persistent failure (EMFILE) cannot spin.
                    if events
                        .send(ServerEvent::Error {
                            message: format!("accept failed: {err}"),
                            source: ErrorSource::Listener,
                        })
                        .await
                        .is_err()
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    }
}

async fn reject_socket(stream: TcpStream, status: u16) {
    let (reason, body) = match status {
        503 => ("Service Unavailable", "Too many connections"),
        _ => ("Too Many Requests", "Too many pending connections"),
    };
    let response = build_error_response(status, reason, body, &[]);
    let mut stream = Stream::Tcp(stream);
    let _ = stream.write_all(&response).await;
    graceful_close(&mut stream).await;
}

#[derive(Debug, Error)]
enum HandshakeError {
    #[error("TLS handshake with {0} failed: {1}")]
    Tls(SocketAddr, std::io::Error),
    #[error("failed to configure TLS: {0}")]
    TlsConfig(#[from] TlsError),
}

/// Reads the HTTP request head, validates it, asks the embedder and finishes
/// the handshake. Sends [`ServerEvent::Connection`] on success.
async fn handshake(
    stream: TcpStream,
    tls: Option<TlsAcceptor>,
    options: &ServerOptions,
    events: &mpsc::Sender<ServerEvent>,
    permit: ConnectionPermit,
) -> Result<(), HandshakeError> {
    let remote = stream.peer_addr().ok();
    let _ = stream.set_nodelay(true);
    let (stream, _encrypted) = match tls {
        Some(acceptor) => {
            let addr = remote.unwrap_or_else(|| "0.0.0.0:0".parse().unwrap());
            let tls = tokio::time::timeout(options.handshake_timeout, acceptor.accept(stream))
                .await
                .map_err(|_| {
                    HandshakeError::Tls(
                        addr,
                        std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "TLS handshake timed out",
                        ),
                    )
                })?
                .map_err(|err| HandshakeError::Tls(addr, err))?;
            (Stream::TlsServer(Box::new(tls)), true)
        }
        None => (Stream::Tcp(stream), false),
    };
    let _ = upgrade(stream, None, Vec::new(), remote, 0, options, events, permit).await;
    Ok(())
}

/// Reads bytes from `stream` until a complete HTTP request head is
/// available. Returns the request and any bytes that followed the head.
async fn read_head(
    stream: &mut Stream,
    options: &ServerOptions,
) -> Result<(HttpRequest, Vec<u8>), Rejection> {
    let mut buf = Vec::with_capacity(1024);
    let mut chunk = [0u8; 4096];
    loop {
        match parse_request(&buf, options.max_header_size) {
            Ok(Some((request, len))) => {
                let leftover = buf.split_off(len);
                return Ok((request, leftover));
            }
            Ok(None) => {}
            Err(_) => {
                return Err(Rejection::new(
                    431,
                    "Request Header Fields Too Large",
                    "HTTP request is too large or malformed",
                ));
            }
        }
        match tokio::time::timeout(options.handshake_timeout, stream.read(&mut chunk)).await {
            Ok(Ok(0)) | Ok(Err(_)) | Err(_) => {
                return Err(Rejection::new(
                    400,
                    "Bad Request",
                    "Client did not send a complete HTTP request",
                ));
            }
            Ok(Ok(n)) => buf.extend_from_slice(&chunk[..n]),
        }
    }
}

// The upgrade entry point needs every piece of the accepted socket; a
// parameter object would only be unpacked again.
#[allow(clippy::too_many_arguments)]
/// Validates an upgrade request, obtains the embedder's decision and
/// completes the handshake. On success a [`ServerEvent::Connection`] is
/// sent. The returned rejection describes what was sent to the client.
pub async fn upgrade(
    mut stream: Stream,
    request: Option<HttpRequest>,
    leftover: Vec<u8>,
    remote: Option<SocketAddr>,
    tag: u64,
    options: &ServerOptions,
    events: &mpsc::Sender<ServerEvent>,
    permit: ConnectionPermit,
) -> Result<(), Rejection> {
    let encrypted = stream.is_tls();
    let (request, leftover) = match request {
        Some(request) => (request, leftover),
        None => match read_head(&mut stream, options).await {
            Ok(head) => head,
            Err(rejection) => {
                let status = rejection.status;
                let _ = events
                    .send(ServerEvent::Rejected {
                        request: None,
                        status,
                        tag,
                    })
                    .await;
                return send_rejection(&mut stream, rejection).await;
            }
        },
    };
    let mut info: RequestInfo = (&request).into();
    info.remote_address = remote;
    info.encrypted = encrypted;

    if let Some(path) = &options.path {
        if info.path() != path {
            let rejection = Rejection::new(400, "Bad Request", "Bad Request");
            let _ = events
                .send(ServerEvent::Rejected {
                    request: Some(info),
                    status: 400,
                    tag,
                })
                .await;
            return send_rejection(&mut stream, rejection).await;
        }
    }
    let accept_key = match validate_upgrade_request(&request) {
        Ok(accept_key) => accept_key,
        Err(rejection) => {
            let status = rejection.status;
            let _ = events
                .send(ServerEvent::Rejected {
                    request: Some(info),
                    status,
                    tag,
                })
                .await;
            return send_rejection(&mut stream, rejection).await;
        }
    };

    let extensions = request
        .headers
        .get("sec-websocket-extensions")
        .map(str::to_owned);
    let protocols: Vec<String> = request
        .headers
        .get_all("sec-websocket-protocol")
        .iter()
        .flat_map(|value| value.split(','))
        .map(|protocol| protocol.trim().to_owned())
        .filter(|protocol| !protocol.is_empty())
        .collect();
    let (respond, decision) = oneshot::channel();
    if events
        .send(ServerEvent::Upgrade {
            request: info.clone(),
            tag,
            extensions: extensions.clone(),
            protocols,
            respond,
        })
        .await
        .is_err()
    {
        return Ok(());
    }
    let decision = match tokio::time::timeout(options.decision_timeout, decision).await {
        Ok(Ok(decision)) => decision,
        _ => {
            let _ = events
                .send(ServerEvent::Rejected {
                    request: Some(info),
                    status: 500,
                    tag,
                })
                .await;
            return send_rejection(
                &mut stream,
                Rejection::new(500, "Internal Server Error", "Upgrade decision timed out"),
            )
            .await;
        }
    };
    match decision {
        Decision::Reject {
            status,
            body,
            headers,
        } => {
            let _ = events
                .send(ServerEvent::Rejected {
                    request: Some(info),
                    status,
                    tag,
                })
                .await;
            let response = build_error_response(status, reason_phrase(status), &body, &headers);
            let _ = stream.write_all(&response).await;
            graceful_close(&mut stream).await;
            Ok(())
        }
        Decision::Accept { protocol, headers } => {
            let (deflate, extensions_response): (Option<Box<DeflateContext>>, Option<String>) =
                match (&extensions, &options.per_message_deflate) {
                    (Some(offer), Some(deflate_options)) => {
                        match negotiate_server(offer, deflate_options) {
                            Some((context, header)) => (Some(Box::new(context)), Some(header)),
                            None => (None, None),
                        }
                    }
                    _ => (None, None),
                };
            let extra: Vec<(String, String)> =
                options.headers.iter().cloned().chain(headers).collect();
            let response = build_handshake_response(
                &accept_key,
                protocol.as_deref(),
                extensions_response.as_deref(),
                &extra,
            );
            if stream.write_all(&response).await.is_err() {
                return send_rejection(
                    &mut stream,
                    Rejection::new(500, "Internal Server Error", "write failed"),
                )
                .await;
            }
            let _ = events
                .send(ServerEvent::Connection(Accepted {
                    stream,
                    leftover,
                    tag,
                    request: info,
                    protocol,
                    extensions: extensions_response,
                    deflate,
                    permit,
                }))
                .await;
            Ok(())
        }
    }
}

/// Upgrades a connection that an external HTTP server already accepted.
///
/// `request` is the parsed upgrade request and `head` holds bytes the HTTP
/// server read beyond the request head. TLS termination must already have
/// happened: the stream carries plaintext WebSocket frames.
pub async fn upgrade_external(
    stream: Stream,
    request: HttpRequest,
    head: Vec<u8>,
    remote: Option<SocketAddr>,
    tag: u64,
    options: &ServerOptions,
    events: &mpsc::Sender<ServerEvent>,
) -> Result<(), Rejection> {
    let permit = ConnectionPermit {
        active: Arc::new(AtomicUsize::new(0)),
    };
    upgrade(
        stream,
        Some(request),
        head,
        remote,
        tag,
        options,
        events,
        permit,
    )
    .await
}

async fn send_rejection(stream: &mut Stream, rejection: Rejection) -> Result<(), Rejection> {
    let response = rejection.to_bytes();
    let _ = stream.write_all(&response).await;
    graceful_close(stream).await;
    Err(rejection)
}

/// Half-closes `stream` and waits briefly for the peer to finish sending so
/// the response is delivered instead of being lost to a TCP reset.
async fn graceful_close(stream: &mut Stream) {
    let _ = stream.shutdown().await;
    let mut discard = [0u8; 4096];
    let deadline = Duration::from_secs(1);
    let _ = tokio::time::timeout(deadline, async {
        while let Ok(n) = stream.read(&mut discard).await {
            if n == 0 {
                break;
            }
        }
    })
    .await;
}

fn reason_phrase(status: u16) -> &'static str {
    match status {
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        426 => "Upgrade Required",
        429 => "Too Many Requests",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "Response",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use sws_client::{ClientOptions, WebSocket};
    use sws_core::{Event, Role};
    use sws_transport::http::parse_request;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// Drives one accepted connection as an echo server and returns the
    /// completion of the connection.
    fn spawn_echo(
        accepted: Accepted,
        options: &ServerOptions,
        completions: mpsc::UnboundedSender<sws_core::Completion>,
    ) {
        let config = options.connection_config(accepted.deflate);
        let sws_client::Spawned {
            handle,
            mut events,
            completion,
            inbound,
        } = sws_client::spawn_connection(accepted.stream, accepted.leftover, Role::Server, config);
        tokio::spawn(async move {
            while let Some(event) = events.recv().await {
                let bytes = event.payload_len();
                if let Event::Message(sws_core::Message { data, binary }) = event {
                    if handle
                        .send(Bytes::from(data), binary, true, None, None)
                        .is_err()
                    {
                        break;
                    }
                }
                inbound.release(bytes);
            }
            let completion = completion.await.unwrap();
            let _ = completions.send(completion);
        });
    }

    async fn start(
        options: ServerOptions,
    ) -> (WebSocketServer, mpsc::Receiver<ServerEvent>, String) {
        let (tx, rx) = mpsc::channel(64);
        let server = WebSocketServer::bind(options.clone(), tx).await.unwrap();
        // The default host is the wildcard address, which Windows refuses as a
        // connect destination: address the loopback of the same family instead.
        let address = match server.local_addr() {
            SocketAddr::V4(address) if address.ip().is_unspecified() => {
                SocketAddr::from(([127, 0, 0, 1], address.port()))
            }
            SocketAddr::V6(address) if address.ip().is_unspecified() => {
                SocketAddr::from((std::net::Ipv6Addr::LOCALHOST, address.port()))
            }
            address => address,
        };
        (server, rx, format!("ws://{address}"))
    }

    fn client_options() -> ClientOptions {
        ClientOptions {
            handshake_timeout: Some(Duration::from_secs(5)),
            ..ClientOptions::default()
        }
    }

    #[tokio::test]
    async fn accepts_connections_and_echoes_messages() {
        let options = ServerOptions::default();
        let (mut server, mut events, url) = start(options.clone()).await;
        let (completions_tx, mut completions_rx) = mpsc::unbounded_channel();
        let ws_task = tokio::spawn(async move {
            WebSocket::connect(&format!("{url}/chat"), &client_options())
                .await
                .unwrap()
        });
        match tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .unwrap()
            .unwrap()
        {
            ServerEvent::Upgrade {
                request, respond, ..
            } => {
                assert_eq!(request.target, "/chat");
                assert_eq!(request.header("upgrade"), Some("websocket"));
                assert!(request.remote_address.is_some());
                respond
                    .send(Decision::Accept {
                        protocol: None,
                        headers: vec![("Set-Cookie".to_owned(), "a=1".to_owned())],
                    })
                    .unwrap();
            }
            other => panic!("unexpected event {other:?}"),
        }
        let ServerEvent::Connection(accepted) = events.recv().await.unwrap() else {
            panic!("expected a connection")
        };
        assert!(accepted.extensions.is_none());
        spawn_echo(accepted, &options, completions_tx);
        let mut ws = ws_task.await.unwrap();

        ws.handle
            .send(Bytes::from_static(b"hello"), false, true, None, None)
            .unwrap();
        let event = tokio::time::timeout(Duration::from_secs(5), ws.events.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(event, Event::Message(sws_core::Message { data, binary: false }) if data == b"hello")
        );
        ws.handle.close(Some(1000), "bye".to_owned());
        let completion = tokio::time::timeout(Duration::from_secs(5), ws.completion)
            .await
            .unwrap()
            .unwrap();
        // The server echoes code and reason, like `ws` does when it
        // receives a close frame.
        assert_eq!(
            (completion.code, completion.reason.as_slice()),
            (1000, b"bye".as_slice())
        );
        let server_completion = completions_rx.recv().await.unwrap();
        assert_eq!(
            (server_completion.code, server_completion.reason),
            (1000, b"bye".to_vec())
        );
        server.close();
        tokio::time::timeout(Duration::from_secs(5), server.finished())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn rejects_requests_that_are_not_websocket_upgrades() {
        let options = ServerOptions {
            handshake_timeout: Duration::from_millis(300),
            ..ServerOptions::default()
        };
        let (server, mut events, _url) = start(options).await;
        let port = server.local_addr().port();
        let cases = [
            ("GET / HTTP/1.1\r\nHost: h\r\n\r\n", 400),
            ("GET / HTTP/1.1\r\nHost: h\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: short\r\nSec-WebSocket-Version: 13\r\n\r\n", 400),
            ("GET / HTTP/1.1\r\nHost: h\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 8\r\n\r\n", 426),
            ("POST / HTTP/1.1\r\nHost: h\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n", 405),
        ];
        for (request, expected) in cases {
            let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
                .await
                .unwrap();
            stream.write_all(request.as_bytes()).await.unwrap();
            let mut response = vec![0u8; 512];
            let n = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut response))
                .await
                .unwrap()
                .unwrap();
            let response = String::from_utf8_lossy(&response[..n]).to_string();
            assert!(
                response.starts_with(&format!("HTTP/1.1 {expected} ")),
                "{request:?}: {response}"
            );
            let event = tokio::time::timeout(Duration::from_secs(5), events.recv())
                .await
                .unwrap()
                .unwrap();
            assert!(
                matches!(event, ServerEvent::Rejected { status, .. } if status == expected),
                "{event:?}"
            );
        }
        // Oversized heads and silent clients are dropped.
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        stream.write_all(&vec![b'x'; 20_000]).await.unwrap();
        // The server answers 431; depending on timing the client may see the
        // response or a reset caused by the unread remainder of its request.
        let mut response = vec![0u8; 512];
        if let Ok(Ok(n)) =
            tokio::time::timeout(Duration::from_secs(5), stream.read(&mut response)).await
        {
            assert!(
                String::from_utf8_lossy(&response[..n]).starts_with("HTTP/1.1 431 "),
                "{}",
                String::from_utf8_lossy(&response[..n])
            );
        }
        let event = events.recv().await.unwrap();
        assert!(matches!(event, ServerEvent::Rejected { status: 431, .. }));
        // A client that never completes its request is dropped after the handshake timeout.
        let mut silent = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        silent
            .write_all(b"GET / HTTP/1.1\r\nHost: h\r\n")
            .await
            .unwrap();
        let started = std::time::Instant::now();
        let event = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(
                event,
                ServerEvent::Rejected {
                    status: 400,
                    request: None,
                    ..
                }
            ),
            "{event:?}"
        );
        assert!(started.elapsed() >= Duration::from_millis(250));
        let mut response = vec![0u8; 256];
        let n = silent.read(&mut response).await.unwrap();
        assert!(String::from_utf8_lossy(&response[..n]).starts_with("HTTP/1.1 400 "));
        server.close();
    }

    #[tokio::test]
    async fn enforces_path_connection_and_decision_rules() {
        // Path mismatch.
        let (mut server, mut events, url) = start(ServerOptions {
            path: Some("/ws".to_owned()),
            ..ServerOptions::default()
        })
        .await;
        let result = WebSocket::connect(&format!("{url}/other"), &client_options()).await;
        assert!(matches!(
            result,
            Err(sws_client::ClientError::UnexpectedStatus { status: 400, .. })
        ));
        assert!(matches!(
            events.recv().await.unwrap(),
            ServerEvent::Rejected { status: 400, .. }
        ));
        // Matching path is upgraded and the subprotocol decision is honoured.
        let ws_task = tokio::spawn(async move {
            WebSocket::connect(&format!("{url}/ws?x=1"), &client_options())
                .await
                .unwrap()
        });
        match events.recv().await.unwrap() {
            ServerEvent::Upgrade {
                request,
                protocols,
                respond,
                ..
            } => {
                assert_eq!(request.path(), "/ws");
                assert!(protocols.is_empty());
                respond
                    .send(Decision::Accept {
                        protocol: None,
                        headers: vec![],
                    })
                    .unwrap();
            }
            other => panic!("{other:?}"),
        }
        assert!(matches!(
            events.recv().await.unwrap(),
            ServerEvent::Connection(_)
        ));
        let ws = ws_task.await.unwrap();
        ws.handle.terminate();
        ws.completion.await.unwrap();
        server.close();
        server.finished().await;

        // Rejected decisions produce the status the embedder chose.
        let (server, mut events, url) = start(ServerOptions::default()).await;
        let ws_task =
            tokio::spawn(async move { WebSocket::connect(&url, &client_options()).await });
        match events.recv().await.unwrap() {
            ServerEvent::Upgrade { respond, .. } => {
                respond
                    .send(Decision::Reject {
                        status: 401,
                        body: "no".to_owned(),
                        headers: vec![],
                    })
                    .unwrap();
            }
            other => panic!("{other:?}"),
        }
        assert!(matches!(
            events.recv().await.unwrap(),
            ServerEvent::Rejected { status: 401, .. }
        ));
        assert!(matches!(
            ws_task.await.unwrap(),
            Err(sws_client::ClientError::UnexpectedStatus { status: 401, .. })
        ));
        server.close();

        // Connection limit.
        let (server, mut events, url) = start(ServerOptions {
            max_connections: 1,
            ..ServerOptions::default()
        })
        .await;
        let first_url = url.clone();
        let first = tokio::spawn(async move {
            WebSocket::connect(&first_url, &client_options())
                .await
                .unwrap()
        });
        match events.recv().await.unwrap() {
            ServerEvent::Upgrade { respond, .. } => {
                respond
                    .send(Decision::Accept {
                        protocol: None,
                        headers: vec![],
                    })
                    .unwrap();
            }
            other => panic!("{other:?}"),
        }
        let ServerEvent::Connection(accepted) = events.recv().await.unwrap() else {
            panic!()
        };
        let Accepted { permit, stream, .. } = accepted;
        drop(stream);
        let second = WebSocket::connect(&url, &client_options()).await;
        assert!(
            matches!(
                second,
                Err(sws_client::ClientError::UnexpectedStatus { status: 503, .. })
            ),
            "{second:?}"
        );
        drop(permit);
        let third = tokio::spawn(async move { WebSocket::connect(&url, &client_options()).await });
        match events.recv().await.unwrap() {
            ServerEvent::Upgrade { respond, .. } => {
                respond
                    .send(Decision::Accept {
                        protocol: None,
                        headers: vec![],
                    })
                    .unwrap();
            }
            other => panic!("{other:?}"),
        }
        assert!(matches!(
            events.recv().await.unwrap(),
            ServerEvent::Connection(_)
        ));
        assert!(third.await.unwrap().is_ok());
        first.await.unwrap();
        server.close();
    }

    #[tokio::test]
    async fn negotiates_subprotocols_and_deflate() {
        let options = ServerOptions {
            per_message_deflate: Some(DeflateOptions::default()),
            ..ServerOptions::default()
        };
        let (server, mut events, url) = start(options.clone()).await;
        let (completions_tx, _completions_rx) = mpsc::unbounded_channel();
        let client = ClientOptions {
            protocols: vec!["chat".to_owned(), "other".to_owned()],
            per_message_deflate: Some(DeflateOptions::default()),
            ..client_options()
        };
        let ws_task = tokio::spawn(async move { WebSocket::connect(&url, &client).await.unwrap() });
        match tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .unwrap()
            .unwrap()
        {
            ServerEvent::Upgrade {
                extensions,
                protocols,
                respond,
                ..
            } => {
                assert_eq!(
                    extensions.as_deref(),
                    Some("permessage-deflate; client_max_window_bits")
                );
                assert_eq!(protocols, vec!["chat", "other"]);
                respond
                    .send(Decision::Accept {
                        protocol: Some("other".to_owned()),
                        headers: vec![],
                    })
                    .unwrap();
            }
            other => panic!("{other:?}"),
        }
        let ServerEvent::Connection(accepted) = events.recv().await.unwrap() else {
            panic!()
        };
        assert_eq!(accepted.extensions.as_deref(), Some("permessage-deflate"));
        assert!(accepted.deflate.is_some());
        assert_eq!(accepted.protocol.as_deref(), Some("other"));
        spawn_echo(accepted, &options, completions_tx);
        let mut ws = ws_task.await.unwrap();
        assert_eq!(ws.protocol.as_deref(), Some("other"));
        assert_eq!(ws.extensions.as_deref(), Some("permessage-deflate"));
        let text = Bytes::from(vec![b'a'; 5000]);
        ws.handle
            .send(text.clone(), false, true, None, None)
            .unwrap();
        let event = ws.events.recv().await.unwrap();
        assert!(
            matches!(event, Event::Message(sws_core::Message { data, binary: false }) if data == text)
        );
        ws.handle.terminate();
        ws.completion.await.unwrap();
        server.close();
    }

    #[tokio::test]
    async fn serves_tls_with_configured_certificate() {
        let cert = rcgen::generate_simple_self_signed(vec![
            "localhost".to_owned(),
            "127.0.0.1".to_owned(),
        ])
        .unwrap();
        let options = ServerOptions {
            tls: Some(TlsServerOptions {
                certificate: cert.cert.pem(),
                private_key: cert.signing_key.serialize_pem(),
            }),
            ..ServerOptions::default()
        };
        let (server, mut events, _) = start(options.clone()).await;
        let url = format!("wss://127.0.0.1:{}", server.local_addr().port());
        let (completions_tx, _rx) = mpsc::unbounded_channel();
        // Without the CA the certificate is rejected.
        let rejected = WebSocket::connect(&url, &client_options()).await;
        assert!(
            matches!(rejected, Err(sws_client::ClientError::Tls(_))),
            "{rejected:?}"
        );
        assert!(matches!(
            events.recv().await.unwrap(),
            ServerEvent::Error { .. }
        ));
        // With the CA (or validation disabled) the handshake succeeds.
        for tls in [
            sws_transport::TlsClientOptions {
                ca_certificates: vec![cert.cert.pem()],
                reject_unauthorized: true,
            },
            sws_transport::TlsClientOptions {
                ca_certificates: vec![],
                reject_unauthorized: false,
            },
        ] {
            let client = ClientOptions {
                tls,
                ..client_options()
            };
            let client_url = url.clone();
            let ws_task =
                tokio::spawn(
                    async move { WebSocket::connect(&client_url, &client).await.unwrap() },
                );
            match events.recv().await.unwrap() {
                ServerEvent::Upgrade {
                    request, respond, ..
                } => {
                    assert!(request.encrypted);
                    respond
                        .send(Decision::Accept {
                            protocol: None,
                            headers: vec![],
                        })
                        .unwrap();
                }
                other => panic!("{other:?}"),
            }
            let ServerEvent::Connection(accepted) = events.recv().await.unwrap() else {
                panic!()
            };
            spawn_echo(accepted, &options, completions_tx.clone());
            let mut ws = ws_task.await.unwrap();
            ws.handle
                .send(Bytes::from_static(b"secure"), false, true, None, None)
                .unwrap();
            let event = ws.events.recv().await.unwrap();
            assert!(
                matches!(event, Event::Message(sws_core::Message { data, .. }) if data == b"secure")
            );
            ws.handle.terminate();
            ws.completion.await.unwrap();
        }
        server.close();
    }

    #[tokio::test]
    async fn shutdown_stops_accepting() {
        let (mut server, mut events, url) = start(ServerOptions::default()).await;
        let first_url = url.clone();
        let ws_task = tokio::spawn(async move {
            WebSocket::connect(&first_url, &client_options())
                .await
                .unwrap()
        });
        match tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .unwrap()
            .unwrap()
        {
            ServerEvent::Upgrade { respond, .. } => respond
                .send(Decision::Accept {
                    protocol: None,
                    headers: vec![],
                })
                .unwrap(),
            other => panic!("{other:?}"),
        }
        let ServerEvent::Connection(connection) = events.recv().await.unwrap() else {
            panic!()
        };
        drop(connection);
        let ws = ws_task.await.unwrap();
        server.close();
        tokio::time::timeout(Duration::from_secs(5), server.finished())
            .await
            .unwrap();
        let result = WebSocket::connect(&url, &client_options()).await;
        assert!(matches!(result, Err(sws_client::ClientError::Connect(_))));
        ws.handle.terminate();
        ws.completion.await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn close_releases_the_port_before_returning() {
        let bind = |port| {
            let (tx, _rx) = mpsc::channel(16);
            let options = ServerOptions {
                host: "127.0.0.1".to_owned(),
                port,
                ..ServerOptions::default()
            };
            WebSocketServer::bind(options, tx)
        };
        let first = Arc::new(bind(0).await.unwrap());
        let port = first.local_addr().port();
        // `close()` called from outside the runtime (as the Node.js binding
        // does) returns only once the listening socket is closed.
        let closer = {
            let first = Arc::clone(&first);
            std::thread::spawn(move || first.close())
        };
        closer.join().unwrap();
        // So the same port can be bound again at once, without retries.
        let second = bind(port)
            .await
            .expect("the port must be free after close() returned");
        second.close();
    }

    #[tokio::test]
    async fn external_upgrades_use_the_same_rules() {
        let options = ServerOptions::default();
        let (tx, mut events) = mpsc::channel(8);
        // A raw TCP pair standing in for the socket an HTTP server hands over.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (accepted, remote) = listener.accept().await.unwrap();
        let request = b"GET /ext HTTP/1.1\r\nHost: h\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
        let (parsed, len) = parse_request(request, DEFAULT_MAX_HEADER_SIZE)
            .unwrap()
            .unwrap();
        let head = request[len..].to_vec();
        let upgrade = tokio::spawn(async move {
            upgrade_external(
                Stream::Tcp(accepted),
                parsed,
                head,
                Some(remote),
                42,
                &options,
                &tx,
            )
            .await
        });
        match events.recv().await.unwrap() {
            ServerEvent::Upgrade {
                request,
                respond,
                tag,
                ..
            } => {
                assert_eq!(request.target, "/ext");
                assert_eq!(request.remote_address, Some(remote));
                assert_eq!(tag, 42);
                respond
                    .send(Decision::Accept {
                        protocol: Some("ext".to_owned()),
                        headers: vec![],
                    })
                    .unwrap();
            }
            other => panic!("{other:?}"),
        }
        let ServerEvent::Connection(connection) = events.recv().await.unwrap() else {
            panic!()
        };
        assert_eq!(connection.protocol.as_deref(), Some("ext"));
        drop(connection);
        upgrade.await.unwrap().unwrap();
        let mut response = vec![0u8; 1024];
        let n = client.read(&mut response).await.unwrap();
        let response = String::from_utf8_lossy(&response[..n]).to_string();
        assert!(
            response.starts_with("HTTP/1.1 101 Switching Protocols\r\n"),
            "{response}"
        );
        assert!(
            response.contains("Sec-WebSocket-Protocol: ext\r\n"),
            "{response}"
        );
    }
}
