//! `NativeWebSocketServer`: standalone listener or upgrade handler for an
//! external HTTP server.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use napi::bindgen_prelude::*;
use napi::threadsafe_function::{ErrorStrategy, ThreadsafeFunction, ThreadsafeFunctionCallMode};
use napi::{JsObject, JsUnknown};
use napi_derive::napi;
use sws_core::{ConnectionConfig, ConnectionHandle, Outbound, ReadyState};
use sws_server::{
    Accepted, ConnectionPermit, Decision, RequestInfo, ServerEvent, ServerOptions, WebSocketServer,
};
use sws_transport::http::{HttpHeaders, HttpRequest};
use sws_transport::Stream;
use tokio::sync::{mpsc, oneshot};

use crate::bridge::ClosedHook;
use crate::{guarded, header_pairs, spawn, JsHeader, JsServerOptions};

/// Connections that completed the handshake and wait for JavaScript to
/// adopt them through `NativeWebSocket.adopt`.
pub struct PendingConnection {
    pub id: u64,
    pub server: Arc<ServerInner>,
    pub stream: Stream,
    pub leftover: Vec<u8>,
    pub config: ConnectionConfig,
    pub url: String,
    pub protocol: Option<String>,
    pub extensions: Option<String>,
    pub on_closed: Option<ClosedHook>,
}

static PENDING: OnceLock<Mutex<HashMap<u64, PendingConnection>>> = OnceLock::new();
/// Connection ids are unique across every server instance because pending
/// connections live in one process-wide map.
static NEXT_CONNECTION_ID: AtomicU64 = AtomicU64::new(1);

pub(crate) fn take_pending(id: u64) -> Option<PendingConnection> {
    PENDING
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .ok()
        .and_then(|mut pending| pending.remove(&id))
}

/// How long an accepted connection waits to be adopted before it is dropped.
const ADOPT_TIMEOUT: Duration = Duration::from_secs(30);

#[napi(object)]
pub struct JsServerEvent {
    /// `listening`, `connection`, `upgrade`, `rejected`, `error` or `close`.
    pub kind: String,
    /// Connection or upgrade identifier used by `decide` and `adopt`.
    pub id: Option<f64>,
    /// Tag passed to `handleUpgrade` (0 for the standalone listener).
    pub tag: Option<f64>,
    pub address: Option<String>,
    pub port: Option<f64>,
    pub method: Option<String>,
    pub url: Option<String>,
    pub headers: Option<Vec<JsHeader>>,
    pub remote_address: Option<String>,
    pub encrypted: Option<bool>,
    pub extensions: Option<String>,
    pub protocols: Option<Vec<String>>,
    pub protocol: Option<String>,
    pub status: Option<f64>,
    pub message: Option<String>,
    /// True when the error concerns a client's TLS handshake.
    pub tls: Option<bool>,
}

impl JsServerEvent {
    fn base(kind: &str) -> Self {
        JsServerEvent {
            kind: kind.to_owned(),
            id: None,
            tag: None,
            address: None,
            port: None,
            method: None,
            url: None,
            headers: None,
            remote_address: None,
            encrypted: None,
            extensions: None,
            protocols: None,
            protocol: None,
            status: None,
            message: None,
            tls: None,
        }
    }

    fn from_request(kind: &str, id: u64, tag: u64, request: &RequestInfo) -> Self {
        JsServerEvent {
            id: Some(id as f64),
            tag: Some(tag as f64),
            method: Some(request.method.clone()),
            url: Some(request.target.clone()),
            headers: Some(
                request
                    .headers
                    .iter()
                    .map(|(name, value)| JsHeader {
                        name: name.clone(),
                        value: value.clone(),
                    })
                    .collect(),
            ),
            remote_address: request.remote_address.map(|addr| addr.ip().to_string()),
            encrypted: Some(request.encrypted),
            ..JsServerEvent::base(kind)
        }
    }
}

pub struct ServerInner {
    options: ServerOptions,
    /// Dropped once the server has closed so its libuv handle no longer
    /// keeps the event loop alive.
    callback: Mutex<Option<Arc<ThreadsafeFunction<JsServerEvent, ErrorStrategy::CalleeHandled>>>>,
    decisions: Mutex<HashMap<u64, oneshot::Sender<Decision>>>,
    connections: Mutex<HashMap<u64, ConnectionHandle>>,
    next_id: AtomicU64,
    standalone: Mutex<Option<WebSocketServer>>,
    events_tx: Mutex<Option<mpsc::Sender<ServerEvent>>>,
    closing: AtomicBool,
    closed_event_sent: AtomicBool,
}

impl ServerInner {
    fn emit(&self, event: JsServerEvent) {
        if let Ok(callback) = self.callback.lock() {
            if let Some(callback) = callback.as_ref() {
                let _ = callback.call(Ok(event), ThreadsafeFunctionCallMode::NonBlocking);
            }
        }
    }

    /// Releases the callback after the final `close` event was queued.
    fn release_callback(&self) {
        if let Ok(mut callback) = self.callback.lock() {
            *callback = None;
        }
    }

    fn next_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    fn on_connection_closed(&self, id: u64) {
        if let Ok(mut connections) = self.connections.lock() {
            connections.remove(&id);
            if self.closing.load(Ordering::Acquire) && connections.is_empty() {
                self.emit_close_once();
            }
        }
    }

    fn emit_close_once(&self) {
        if !self.closed_event_sent.swap(true, Ordering::AcqRel) {
            self.emit(JsServerEvent::base("close"));
        }
    }
}

#[napi]
pub struct NativeWebSocketServer {
    inner: Arc<ServerInner>,
}

#[napi]
impl NativeWebSocketServer {
    /// Creates a server. With `port` set it listens on its own socket and
    /// emits `listening`; otherwise upgrades arrive through `handleUpgrade`.
    #[napi(constructor)]
    pub fn new(options: JsServerOptions, callback: JsFunction) -> Result<Self> {
        guarded(|| {
            let standalone = options.port.is_some();
            let server_options = options.to_server_options()?;
            let callback = Arc::new(callback.create_threadsafe_function::<
                JsServerEvent,
                JsServerEvent,
                _,
                ErrorStrategy::CalleeHandled,
            >(0, |ctx| Ok(vec![ctx.value]))?);
            let (tx, rx) = mpsc::channel::<ServerEvent>(1024);
            let inner = Arc::new(ServerInner {
                options: server_options,
                callback: Mutex::new(Some(callback)),
                decisions: Mutex::new(HashMap::new()),
                connections: Mutex::new(HashMap::new()),
                next_id: AtomicU64::new(1),
                standalone: Mutex::new(None),
                events_tx: Mutex::new(if standalone { None } else { Some(tx.clone()) }),
                closing: AtomicBool::new(false),
                closed_event_sent: AtomicBool::new(false),
            });
            if standalone {
                let task_inner = inner.clone();
                spawn(async move {
                    match WebSocketServer::bind(task_inner.options.clone(), tx).await {
                        Ok(server) => {
                            let addr = server.local_addr();
                            // `close()` can run before the bind completes; the
                            // listener must then be released at once instead of
                            // announcing `listening` for a server that is closed.
                            if task_inner.closing.load(Ordering::Acquire) {
                                server.close();
                                pump(task_inner, rx).await;
                                return;
                            }
                            *task_inner.standalone.lock().unwrap() = Some(server);
                            task_inner.emit(JsServerEvent {
                                address: Some(addr.ip().to_string()),
                                port: Some(addr.port() as f64),
                                ..JsServerEvent::base("listening")
                            });
                        }
                        Err(err) => task_inner.emit(JsServerEvent {
                            message: Some(err.to_string()),
                            ..JsServerEvent::base("error")
                        }),
                    }
                    pump(task_inner, rx).await;
                });
            } else {
                spawn(pump(inner.clone(), rx));
            }
            Ok(NativeWebSocketServer { inner })
        })
    }

    /// Answers an `upgrade` event.
    #[napi]
    pub fn decide(
        &self,
        id: f64,
        accept: bool,
        protocol: Option<String>,
        status: Option<f64>,
        body: Option<String>,
        headers: Vec<JsHeader>,
    ) -> Result<()> {
        guarded(|| {
            let sender = self
                .inner
                .decisions
                .lock()
                .map_err(|_| poisoned())?
                .remove(&(id as u64))
                .ok_or_else(|| {
                    Error::new(Status::InvalidArg, format!("unknown upgrade id {id}"))
                })?;
            let headers: Vec<(String, String)> = headers
                .into_iter()
                .map(|header| {
                    if header.name.contains(['\r', '\n']) || header.value.contains(['\r', '\n']) {
                        return Err(Error::new(
                            Status::InvalidArg,
                            "headers must not contain CR or LF",
                        ));
                    }
                    Ok((header.name, header.value))
                })
                .collect::<Result<_>>()?;
            let decision = if accept {
                Decision::Accept {
                    protocol: protocol.filter(|protocol| !protocol.is_empty()),
                    headers,
                }
            } else {
                Decision::Reject {
                    status: status.map(|status| status as u16).unwrap_or(401),
                    body: body.unwrap_or_default(),
                    headers,
                }
            };
            let _ = sender.send(decision);
            Ok(())
        })
    }

    /// Upgrades a socket handed over by an external Node.js HTTP server.
    ///
    /// `req` must provide `method`, `url` and `headers`; `fd` is the
    /// descriptor of the client socket; `head` holds bytes read past the
    /// request head and `tag` identifies the upgrade in later events.
    #[napi]
    pub fn handle_upgrade(
        &self,
        req: JsObject,
        fd: f64,
        head: Buffer,
        tag: f64,
        remote_address: Option<String>,
    ) -> Result<()> {
        guarded(|| {
            let method: String = req.get_named_property("method")?;
            let target: String = req.get_named_property("url")?;
            let headers: JsObject = req.get_named_property("headers")?;
            let mut parsed_headers = HttpHeaders::with_capacity(16);
            for (name, value) in header_pairs(&headers)? {
                parsed_headers.insert(name, value);
            }
            let request = HttpRequest {
                method,
                target,
                minor_version: 1,
                headers: parsed_headers,
            };
            let stream = takeover_socket(fd as i32)?;
            let remote = remote_address.and_then(|address| address.parse::<SocketAddr>().ok());
            let tx = self
                .inner
                .events_tx
                .lock()
                .map_err(|_| poisoned())?
                .clone()
                .ok_or_else(|| Error::new(Status::GenericFailure, "the server is closed"))?;
            let options = self.inner.options.clone();
            spawn(async move {
                if let Err(rejection) = sws_server::upgrade_external(
                    stream,
                    request,
                    head.to_vec(),
                    remote,
                    tag as u64,
                    &options,
                    &tx,
                )
                .await
                {
                    let _ = rejection;
                }
            });
            Ok(())
        })
    }

    /// Stops accepting connections and closes every client with code 1001.
    /// A `close` event follows once all connections have finished.
    #[napi]
    pub fn close(&self) -> Result<()> {
        guarded(|| {
            self.inner.closing.store(true, Ordering::Release);
            if let Ok(mut standalone) = self.inner.standalone.lock() {
                if let Some(server) = standalone.take() {
                    server.close();
                }
            }
            if let Ok(mut events_tx) = self.inner.events_tx.lock() {
                events_tx.take();
            }
            let empty = match self.inner.connections.lock() {
                Ok(connections) => {
                    let handles: Vec<ConnectionHandle> = connections.values().cloned().collect();
                    for handle in &handles {
                        if handle.ready_state() == ReadyState::Open {
                            handle.close(Some(1001), String::new());
                        }
                    }
                    handles.is_empty()
                }
                Err(_) => true,
            };
            if empty {
                self.inner.emit_close_once();
            }
            Ok(())
        })
    }

    #[napi(getter)]
    pub fn address(&self) -> Result<Option<JsAddress>> {
        guarded(|| {
            let standalone = self.inner.standalone.lock().map_err(|_| poisoned())?;
            Ok(standalone.as_ref().map(|server| {
                let addr = server.local_addr();
                JsAddress {
                    address: addr.ip().to_string(),
                    port: addr.port() as f64,
                    family: if addr.is_ipv4() {
                        "IPv4".to_owned()
                    } else {
                        "IPv6".to_owned()
                    },
                }
            }))
        })
    }

    /// Sends `data` to every open connection. Returns the number of recipients.
    #[napi]
    pub fn broadcast(
        &self,
        data: JsUnknown,
        binary: Option<bool>,
        compress: Option<bool>,
    ) -> Result<f64> {
        guarded(|| {
            let is_string = data.get_type()? == ValueType::String;
            let payload: Bytes = crate::bytes_from_unknown(data)?;
            let binary = binary.unwrap_or(!is_string);
            let handles: Vec<ConnectionHandle> = match self.inner.connections.lock() {
                Ok(connections) => connections
                    .values()
                    .filter(|handle| handle.ready_state() == ReadyState::Open)
                    .cloned()
                    .collect(),
                Err(_) => Vec::new(),
            };
            let mut delivered = 0u32;
            for handle in handles {
                // Written from this thread where the connection is idle
                // (one system call per recipient, no engine wake-up);
                // queued otherwise.
                let Ok(fragment) = handle.data_fragment(binary, true) else {
                    continue;
                };
                let item = Outbound::Data {
                    payload: payload.clone(),
                    binary,
                    fragment,
                    compress,
                    done: None,
                };
                if matches!(
                    handle.try_send_direct(item),
                    sws_core::DirectSend::Written | sws_core::DirectSend::Queued
                ) {
                    delivered += 1;
                }
            }
            Ok(delivered as f64)
        })
    }

    #[napi(getter)]
    pub fn client_count(&self) -> u32 {
        self.inner
            .connections
            .lock()
            .map(|connections| connections.len() as u32)
            .unwrap_or(0)
    }
}

#[napi(object)]
pub struct JsAddress {
    pub address: String,
    pub port: f64,
    pub family: String,
}

impl Drop for NativeWebSocketServer {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

/// Registers an adopted connection so the server can close or broadcast to it.
pub(crate) fn register_connection(
    server: Option<&Arc<ServerInner>>,
    id: u64,
    handle: &ConnectionHandle,
) {
    if let Some(server) = server {
        let closing = server.closing.load(Ordering::Acquire);
        if let Ok(mut connections) = server.connections.lock() {
            connections.insert(id, handle.clone());
        }
        if closing && handle.ready_state() == ReadyState::Open {
            // The connection finished its handshake after `close()` ran, so
            // the shutdown loop did not see it.
            handle.close(Some(1001), String::new());
        }
    }
}

#[cfg(unix)]
fn takeover_socket(fd: i32) -> Result<Stream> {
    use std::os::fd::FromRawFd;
    if fd < 0 {
        return Err(Error::new(
            Status::InvalidArg,
            "could not access the socket descriptor (socket._handle.fd is unavailable)",
        ));
    }
    // SAFETY: `fd` is a live descriptor owned by Node.js for the duration of
    // this synchronous call. `dup` returns an independent descriptor that this
    // process owns exclusively, so closing it later cannot affect Node.js.
    let copy = unsafe { libc::dup(fd) };
    if copy < 0 {
        return Err(Error::new(
            Status::GenericFailure,
            format!("dup failed: {}", std::io::Error::last_os_error()),
        ));
    }
    // SAFETY: `copy` is a fresh, valid descriptor returned by `dup` above and
    // is transferred into `std::net::TcpStream` exactly once.
    let socket = unsafe { std::net::TcpStream::from_raw_fd(copy) };
    socket.set_nonblocking(true).map_err(io_error)?;
    let stream = tokio::net::TcpStream::from_std(socket).map_err(io_error)?;
    let _ = stream.set_nodelay(true);
    Ok(Stream::Tcp(stream))
}

#[cfg(not(unix))]
fn takeover_socket(_fd: i32) -> Result<Stream> {
    Err(Error::new(
        Status::GenericFailure,
        "handleUpgrade with an existing Node.js socket is only supported on Unix; use the standalone server (port option) instead",
    ))
}

#[cfg(unix)]
fn io_error(err: std::io::Error) -> Error {
    Error::new(Status::GenericFailure, err.to_string())
}

fn poisoned() -> Error {
    Error::new(Status::GenericFailure, "SWS internal state poisoned")
}

/// Forwards server events to JavaScript until the server is closed.
async fn pump(inner: Arc<ServerInner>, mut rx: mpsc::Receiver<ServerEvent>) {
    while let Some(event) = rx.recv().await {
        match event {
            ServerEvent::Upgrade {
                request,
                tag,
                extensions,
                protocols,
                respond,
            } => {
                let id = inner.next_id();
                if let Ok(mut decisions) = inner.decisions.lock() {
                    decisions.insert(id, respond);
                }
                inner.emit(JsServerEvent {
                    extensions,
                    protocols: Some(protocols),
                    ..JsServerEvent::from_request("upgrade", id, tag, &request)
                });
            }
            ServerEvent::Connection(accepted) => {
                register_pending(&inner, accepted);
            }
            ServerEvent::Rejected {
                request,
                status,
                tag,
            } => {
                let event = match &request {
                    Some(request) => JsServerEvent {
                        status: Some(status as f64),
                        ..JsServerEvent::from_request("rejected", 0, tag, request)
                    },
                    None => JsServerEvent {
                        tag: Some(tag as f64),
                        status: Some(status as f64),
                        ..JsServerEvent::base("rejected")
                    },
                };
                inner.emit(event);
            }
            ServerEvent::Error { message, source } => inner.emit(JsServerEvent {
                message: Some(message),
                tls: Some(source == sws_server::ErrorSource::TlsHandshake),
                ..JsServerEvent::base("error")
            }),
        }
    }
    let no_connections = inner
        .connections
        .lock()
        .map(|connections| connections.is_empty())
        .unwrap_or(true);
    if inner.closing.load(Ordering::Acquire) && no_connections {
        inner.emit_close_once();
    }
    // `call` only queues the event; give the JavaScript thread a moment to
    // drain the queue before the handle is released.
    tokio::time::sleep(Duration::from_millis(50)).await;
    inner.release_callback();
}

fn register_pending(inner: &Arc<ServerInner>, accepted: Accepted) {
    let Accepted {
        stream,
        leftover,
        tag,
        request,
        protocol,
        extensions,
        deflate,
        permit,
    } = accepted;
    // Keep the connection counted until JavaScript adopts (or abandons) it.
    let permit: ConnectionPermit = permit;
    let id = NEXT_CONNECTION_ID.fetch_add(1, Ordering::Relaxed);
    let host = request
        .header("host")
        .map(str::to_owned)
        .unwrap_or_else(|| {
            request
                .remote_address
                .map(|addr| addr.to_string())
                .unwrap_or_default()
        });
    let url = format!(
        "{}://{}{}",
        if request.encrypted { "wss" } else { "ws" },
        host,
        if request.target.starts_with('/') {
            request.target.clone()
        } else {
            format!("/{}", request.target)
        }
    );
    let config = inner.options.connection_config(deflate);
    let server = inner.clone();
    let on_closed: ClosedHook = Box::new(move |connection_id| {
        drop(permit);
        server.on_connection_closed(connection_id);
    });
    let pending = PendingConnection {
        id,
        server: inner.clone(),
        stream,
        leftover,
        config,
        url: url.clone(),
        protocol: protocol.clone(),
        extensions: extensions.clone(),
        on_closed: Some(on_closed),
    };
    let inserted = PENDING
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .map(|mut pending_map| {
            pending_map.insert(id, pending);
            true
        })
        .unwrap_or(false);
    if !inserted {
        return;
    }
    inner.emit(JsServerEvent {
        protocol,
        extensions,
        ..JsServerEvent::from_request("connection", id, tag, &request)
    });
    // Abandoned connections must not leak.
    let id_copy = id;
    spawn(async move {
        tokio::time::sleep(ADOPT_TIMEOUT).await;
        if let Some(pending) = take_pending(id_copy) {
            drop(pending.stream);
        }
    });
}
