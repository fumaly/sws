//! `NativeWebSocket`: one WebSocket connection (client or server side).

use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use napi::bindgen_prelude::*;
use napi::threadsafe_function::ThreadsafeFunctionCallMode;
use napi::JsUnknown;
use napi_derive::napi;
use sws_client::ClientError;
use sws_codec::MAX_CONTROL_PAYLOAD;
use sws_core::{ConnectionHandle, Outbound, ReadyState, Role, SendError};
use tokio::sync::oneshot;

use crate::bridge::{event_callback, run_connection, Delivery, EventCallback, Hooks};
use crate::{bytes_from_unknown, guarded, spawn, JsClientOptions};

/// `flags` bit of `send_batch`: `binary` was specified.
const FLAG_BINARY_SET: u8 = 1;
/// `flags` bit of `send_batch`: the frame is binary (with `FLAG_BINARY_SET`).
const FLAG_BINARY: u8 = 16;
/// `flags` bit of `send_batch`: the frame is the last of its message.
const FLAG_FIN: u8 = 2;
/// `flags` bit of `send_batch`: `compress` was specified.
const FLAG_COMPRESS_SET: u8 = 4;
/// `flags` bit of `send_batch`: value of `compress` when specified.
const FLAG_COMPRESS_TRUE: u8 = 8;

#[napi(object)]
pub struct JsSendOptions {
    pub binary: Option<bool>,
    pub compress: Option<bool>,
    pub fin: Option<bool>,
    pub mask: Option<bool>,
}

struct Inner {
    /// Present once the socket exists (`None` while connecting).
    handle: Mutex<Option<ConnectionHandle>>,
    ready_state: AtomicU8,
    url: String,
    protocol: Mutex<Option<String>>,
    extensions: Mutex<Option<String>>,
    /// The thread-safe callback. Dropped when the connection ends so the
    /// underlying libuv handle stops keeping the event loop alive.
    callback: Mutex<Option<EventCallback>>,
    cancel: AtomicBool,
    cancel_notify: tokio::sync::Notify,
    /// Server-side connections are adopted already open and never emit `open`.
    server_side: bool,
    /// Role decides the masking default and whether `close` before `open` is
    /// an abort.
    role: Role,
    /// Inbound budget and delivery credits of the running connection; the
    /// JavaScript thread reports consumed events through it.
    delivery: Mutex<Option<Delivery>>,
}

impl Inner {
    fn emit(&self, event: crate::bridge::JsEvent) {
        let is_close = event.kind == "close";
        if let Ok(callback) = self.callback.lock() {
            if let Some(callback) = callback.as_ref() {
                let _ = callback.call(Ok(event), ThreadsafeFunctionCallMode::Blocking);
            }
        }
        // Nothing follows the close event, so let the handle go now.
        if is_close {
            self.release_callback();
        }
    }

    /// Releases the callback once no further events can be delivered.
    fn release_callback(&self) {
        if let Ok(mut callback) = self.callback.lock() {
            *callback = None;
        }
    }

    fn event_callback(&self) -> Option<EventCallback> {
        self.callback
            .lock()
            .ok()
            .and_then(|callback| callback.clone())
    }

    fn fail_before_open(&self, message: String, code: &str) {
        let event = crate::bridge::JsEvent {
            kind: "error".to_owned(),
            error: Some(crate::bridge::JsError {
                message,
                code: code.to_owned(),
            }),
            ..crate::bridge::JsEvent::open()
        };
        self.emit(event);
        self.finish(1006, Vec::new(), None);
        self.release_callback();
    }

    fn finish(&self, code: u16, reason: Vec<u8>, error: Option<crate::bridge::JsError>) {
        self.ready_state
            .store(ReadyState::Closed as u8, Ordering::Release);
        let event = crate::bridge::JsEvent {
            kind: "close".to_owned(),
            code: Some(code as f64),
            reason: Some(Buffer::from(reason)),
            was_clean: Some(error.is_none()),
            error,
            ..crate::bridge::JsEvent::open()
        };
        self.emit(event);
    }
}

#[napi]
pub struct NativeWebSocket {
    inner: Arc<Inner>,
}

#[napi]
impl NativeWebSocket {
    /// Starts a client connection. Events are delivered to `callback`.
    #[napi(constructor)]
    pub fn new(url: String, options: JsClientOptions, callback: JsFunction) -> Result<Self> {
        guarded(|| {
            let client_options = options.to_client_options()?;
            sws_client::parse_url(&url)
                .map_err(|err| Error::new(Status::InvalidArg, err.to_string()))?;
            let callback = event_callback(callback)?;
            let inner = Arc::new(Inner {
                handle: Mutex::new(None),
                ready_state: AtomicU8::new(ReadyState::Connecting as u8),
                url: url.clone(),
                protocol: Mutex::new(None),
                extensions: Mutex::new(None),
                callback: Mutex::new(Some(callback)),
                cancel: AtomicBool::new(false),
                cancel_notify: tokio::sync::Notify::new(),
                server_side: false,
                role: Role::Client,
                delivery: Mutex::new(None),
            });
            spawn(connect_task(
                inner.clone(),
                url,
                client_options,
                options.clone(),
            ));
            Ok(NativeWebSocket { inner })
        })
    }

    /// Takes ownership of a connection accepted by a
    /// [`super::NativeWebSocketServer`]. The connection is already open.
    #[napi(factory)]
    pub fn adopt(id: f64, callback: JsFunction) -> Result<Self> {
        guarded(|| {
            let callback = event_callback(callback)?;
            let finished: Arc<Mutex<Option<Arc<Inner>>>> = Arc::new(Mutex::new(None));
            let finished_slot = finished.clone();
            let pending = super::server::take_pending(id as u64).ok_or_else(|| {
                Error::new(
                    Status::InvalidArg,
                    format!("no pending server connection with id {id}"),
                )
            })?;
            let PendingParts {
                server,
                connection_id,
                stream,
                leftover,
                config,
                url,
                protocol,
                extensions,
                on_closed,
            } = PendingParts::from(pending);
            let hooks = Hooks {
                connection_id,
                on_closed,
                on_finished: Some(Box::new(move || {
                    if let Ok(slot) = finished_slot.lock() {
                        if let Some(inner) = slot.as_ref() {
                            inner.release_callback();
                        }
                    }
                })),
            };
            let (handle, delivery) = run_connection(
                stream,
                leftover,
                Role::Server,
                config,
                callback.clone(),
                hooks,
            );
            super::server::register_connection(Some(&server), connection_id, &handle);
            let inner = Arc::new(Inner {
                handle: Mutex::new(Some(handle)),
                ready_state: AtomicU8::new(ReadyState::Open as u8),
                url,
                protocol: Mutex::new(protocol),
                extensions: Mutex::new(extensions),
                callback: Mutex::new(Some(callback)),
                cancel: AtomicBool::new(false),
                cancel_notify: tokio::sync::Notify::new(),
                server_side: true,
                role: Role::Server,
                delivery: Mutex::new(Some(delivery)),
            });
            *finished.lock().map_err(|_| poisoned())? = Some(inner.clone());
            Ok(NativeWebSocket { inner })
        })
    }

    #[napi(getter)]
    pub fn ready_state(&self) -> u32 {
        self.inner.ready_state.load(Ordering::Acquire) as u32
    }

    /// Bytes accepted from `send` but not yet written to the socket.
    #[napi(getter)]
    pub fn buffered_amount(&self) -> Result<f64> {
        guarded(|| {
            let handle = self.inner.handle.lock().map_err(|_| poisoned())?;
            Ok(handle.as_ref().map(|h| h.buffered_amount()).unwrap_or(0) as f64)
        })
    }

    #[napi(getter)]
    pub fn url(&self) -> String {
        self.inner.url.clone()
    }

    #[napi(getter)]
    pub fn protocol(&self) -> Result<Option<String>> {
        guarded(|| {
            let protocol = self.inner.protocol.lock().map_err(|_| poisoned())?;
            Ok(protocol.clone())
        })
    }

    #[napi(getter)]
    pub fn extensions(&self) -> Result<Option<String>> {
        guarded(|| {
            let extensions = self.inner.extensions.lock().map_err(|_| poisoned())?;
            Ok(extensions.clone())
        })
    }

    /// Queues a data frame, writing it to the socket from the calling
    /// thread when possible. Returns whether it reached the socket now
    /// (`false`: it was queued and `callback_id` is reported in a `sent`
    /// event once the engine wrote it).
    #[napi]
    pub fn send(
        &self,
        data: JsUnknown,
        options: Option<JsSendOptions>,
        callback_id: Option<f64>,
    ) -> Result<bool> {
        guarded(|| {
            let options = options.unwrap_or(JsSendOptions {
                binary: None,
                compress: None,
                fin: None,
                mask: None,
            });
            let is_string = data.get_type()? == ValueType::String;
            let binary = options.binary.unwrap_or(!is_string);
            check_mask_option(&options, self.inner.role)?;
            let payload = bytes_from_unknown(data)?;
            let handle = self.handle(ReadyState::Open)?;
            let item = Outbound::Data {
                payload,
                binary,
                fragment: handle
                    .data_fragment(binary, options.fin.unwrap_or(true))
                    .map_err(send_error)?,
                compress: options.compress,
                done: None,
            };
            let written = self.submit(&handle, vec![item], vec![callback_id.unwrap_or(0.0)])?;
            Ok(!written.is_empty())
        })
    }

    /// Sends the data frames the JavaScript layer collected during the
    /// current turn: written to the socket from this thread when nothing
    /// else is queued for the connection and the stream accepts them, or
    /// queued for the engine as one batch.
    ///
    /// `flags` holds one byte per payload (`FLAG_BINARY`, `FLAG_FIN`,
    /// `FLAG_COMPRESS_SET`, `FLAG_COMPRESS_TRUE`) and `ids` the callback
    /// identifier of each payload (0 for none). Returns the identifiers
    /// whose frames reached the socket from this thread; the others are
    /// reported through `sent` events once the engine wrote them. Nothing
    /// is queued if a payload is invalid.
    #[napi]
    pub fn send_batch(
        &self,
        payloads: Vec<JsUnknown>,
        flags: Uint8Array,
        ids: Float64Array,
    ) -> Result<Vec<f64>> {
        guarded(|| {
            let flags = flags.to_vec();
            let ids = ids.to_vec();
            if payloads.len() != flags.len() || payloads.len() != ids.len() {
                return Err(Error::new(
                    Status::InvalidArg,
                    "send_batch: payloads, flags and ids must have the same length",
                ));
            }
            let handle = self.handle(ReadyState::Open)?;
            let mut items = Vec::with_capacity(payloads.len());
            for ((payload, flag), _) in payloads.into_iter().zip(flags).zip(&ids) {
                let is_string = payload.get_type()? == ValueType::String;
                let binary = if flag & FLAG_BINARY_SET != 0 {
                    flag & FLAG_BINARY != 0
                } else {
                    !is_string
                };
                let compress = if flag & FLAG_COMPRESS_SET != 0 {
                    Some(flag & FLAG_COMPRESS_TRUE != 0)
                } else {
                    None
                };
                let item = Outbound::Data {
                    payload: bytes_from_unknown(payload)?,
                    binary,
                    fragment: handle
                        .data_fragment(binary, flag & FLAG_FIN != 0)
                        .map_err(send_error)?,
                    compress,
                    done: None,
                };
                items.push(item);
            }
            self.submit(&handle, items, ids)
        })
    }

    /// Reports that JavaScript handled `count` events carrying `bytes` of
    /// payload of a `messages`, `ping` or `pong` event: releases their
    /// inbound budget and lets the bridge deliver the next batch.
    #[napi]
    pub fn consumed(&self, count: f64, bytes: f64) -> Result<()> {
        guarded(|| {
            if let Ok(delivery) = self.inner.delivery.lock() {
                if let Some(delivery) = delivery.as_ref() {
                    delivery.consumed(count.max(0.0) as usize, bytes.max(0.0) as usize);
                }
            }
            Ok(())
        })
    }

    /// Sends a ping; see [`NativeWebSocket::send`] for the return value.
    #[napi]
    pub fn ping(&self, data: Option<JsUnknown>, callback_id: Option<f64>) -> Result<bool> {
        guarded(|| {
            let payload = match data {
                Some(data) => bytes_from_unknown(data)?,
                None => Bytes::new(),
            };
            check_control_size(&payload)?;
            let handle = self.handle(ReadyState::Open)?;
            let item = Outbound::Ping {
                payload,
                done: None,
            };
            let written = self.submit(&handle, vec![item], vec![callback_id.unwrap_or(0.0)])?;
            Ok(!written.is_empty())
        })
    }

    /// Sends a pong; see [`NativeWebSocket::send`] for the return value.
    #[napi]
    pub fn pong(&self, data: Option<JsUnknown>, callback_id: Option<f64>) -> Result<bool> {
        guarded(|| {
            let payload = match data {
                Some(data) => bytes_from_unknown(data)?,
                None => Bytes::new(),
            };
            check_control_size(&payload)?;
            let handle = self.handle(ReadyState::Open)?;
            let item = Outbound::Pong {
                payload,
                done: None,
            };
            let written = self.submit(&handle, vec![item], vec![callback_id.unwrap_or(0.0)])?;
            Ok(!written.is_empty())
        })
    }

    /// Reserves the write buffer for `items` and writes them from this
    /// thread if the connection allows it. Items that could not be written
    /// are queued with a completion channel each, and one task reports
    /// their callbacks together. Returns the identifiers written now.
    fn submit(
        &self,
        handle: &ConnectionHandle,
        items: Vec<Outbound>,
        ids: Vec<f64>,
    ) -> Result<Vec<f64>> {
        let reserved = items.iter().map(|item| item.accounted()).sum();
        handle.reserve(reserved).map_err(send_error)?;
        match handle.try_direct_write(items) {
            Ok(_callbacks) => Ok(ids),
            Err(items) => {
                let mut tracked = Vec::new();
                let mut queued = Vec::with_capacity(items.len());
                for (mut item, id) in items.into_iter().zip(ids) {
                    if id != 0.0 {
                        let (tx, rx) = oneshot::channel();
                        item.set_done(tx);
                        tracked.push((id, rx));
                    }
                    queued.push(item);
                }
                handle.queue_reserved(queued).map_err(send_error)?;
                self.report_when_written(tracked);
                Ok(Vec::new())
            }
        }
    }

    /// Emits one `sent` event per distinct outcome once the engine wrote
    /// the frames of the tracked callbacks.
    fn report_when_written(&self, tracked: Vec<(f64, oneshot::Receiver<sws_core::SendResult>)>) {
        if tracked.is_empty() {
            return;
        }
        let inner = self.inner.clone();
        spawn(async move {
            let mut groups: Vec<(sws_core::SendResult, Vec<f64>)> = Vec::new();
            for (id, receiver) in tracked {
                let result = receiver.await.unwrap_or(Err(SendError::Closed));
                let outcome = match &result {
                    Ok(()) => (true, None),
                    Err(err) => (false, Some(err.to_string())),
                };
                match groups.iter_mut().find(|group| {
                    matches!(&group.0, Ok(()) if outcome.0)
                        || matches!(&group.0, Err(err) if !outcome.0 && Some(err.to_string()) == outcome.1)
                }) {
                    Some(group) => group.1.push(id),
                    None => groups.push((result, vec![id])),
                }
            }
            for (result, ids) in groups {
                let (ok, message) = match result {
                    Ok(()) => (true, None),
                    Err(err) => (false, Some(err.to_string())),
                };
                inner.emit(crate::bridge::JsEvent::sent(ids, ok, message));
            }
        });
    }

    /// Starts the closing handshake (or aborts a pending connection).
    #[napi]
    pub fn close(&self, code: Option<f64>, reason: Option<String>) -> Result<()> {
        guarded(|| {
            let state = ReadyState::from(self.inner.ready_state.load(Ordering::Acquire));
            match state {
                ReadyState::Closed | ReadyState::Closing => Ok(()),
                ReadyState::Connecting => {
                    if self.inner.server_side {
                        return Ok(());
                    }
                    self.inner.cancel.store(true, Ordering::Release);
                    self.inner.cancel_notify.notify_one();
                    Ok(())
                }
                ReadyState::Open => {
                    let code = match code {
                        Some(code) => {
                            let code = code as u16;
                            if !sws_codec::is_valid_close_code(code) || code == 1005 || code == 1006
                            {
                                return Err(Error::new(
                                    Status::InvalidArg,
                                    format!("Invalid close code {code}"),
                                ));
                            }
                            Some(code)
                        }
                        None => None,
                    };
                    let reason = reason.unwrap_or_default();
                    self.inner
                        .ready_state
                        .store(ReadyState::Closing as u8, Ordering::Release);
                    let handle = self.inner.handle.lock().map_err(|_| poisoned())?;
                    if let Some(handle) = handle.as_ref() {
                        handle.close(code, reason);
                    }
                    Ok(())
                }
            }
        })
    }

    /// Drops the socket immediately; a `close` event with code 1006 follows.
    #[napi]
    pub fn terminate(&self) -> Result<()> {
        guarded(|| {
            if self.inner.ready_state.load(Ordering::Acquire) == ReadyState::Closed as u8 {
                return Ok(());
            }
            self.inner.cancel.store(true, Ordering::Release);
            self.inner.cancel_notify.notify_one();
            let handle = self.inner.handle.lock().map_err(|_| poisoned())?;
            if let Some(handle) = handle.as_ref() {
                handle.terminate();
            }
            Ok(())
        })
    }

    fn handle(&self, expected: ReadyState) -> Result<ConnectionHandle> {
        let state = ReadyState::from(self.inner.ready_state.load(Ordering::Acquire));
        if state != expected {
            return Err(Error::new(
                Status::GenericFailure,
                format!(
                    "WebSocket is not open: readyState {} ({:?})",
                    state as u8, state
                ),
            ));
        }
        let handle = self.inner.handle.lock().map_err(|_| poisoned())?;
        handle
            .clone()
            .ok_or_else(|| Error::new(Status::GenericFailure, "WebSocket is not connected"))
    }
}

impl Drop for NativeWebSocket {
    fn drop(&mut self) {
        // Letting the JavaScript object go closes the socket instead of
        // leaking the connection until the peer times out.
        if self.inner.ready_state.load(Ordering::Acquire) != ReadyState::Closed as u8 {
            self.inner.cancel.store(true, Ordering::Release);
            self.inner.cancel_notify.notify_one();
            if let Ok(handle) = self.inner.handle.lock() {
                if let Some(handle) = handle.as_ref() {
                    handle.terminate();
                }
            }
        }
    }
}

struct PendingParts {
    server: Arc<super::server::ServerInner>,
    connection_id: u64,
    stream: sws_transport::Stream,
    leftover: Vec<u8>,
    config: sws_core::ConnectionConfig,
    url: String,
    protocol: Option<String>,
    extensions: Option<String>,
    on_closed: Option<crate::bridge::ClosedHook>,
}

impl From<super::server::PendingConnection> for PendingParts {
    fn from(pending: super::server::PendingConnection) -> Self {
        PendingParts {
            server: pending.server,
            connection_id: pending.id,
            stream: pending.stream,
            leftover: pending.leftover,
            config: pending.config,
            url: pending.url,
            protocol: pending.protocol,
            extensions: pending.extensions,
            on_closed: pending.on_closed,
        }
    }
}

fn poisoned() -> Error {
    Error::new(Status::GenericFailure, "SWS internal state poisoned")
}

fn check_mask_option(options: &JsSendOptions, role: Role) -> Result<()> {
    if let Some(mask) = options.mask {
        let default = role == Role::Client;
        if mask != default {
            return Err(Error::new(
                Status::InvalidArg,
                "the mask option is not supported: clients always mask and servers never mask",
            ));
        }
    }
    Ok(())
}

fn check_control_size(payload: &[u8]) -> Result<()> {
    if payload.len() > MAX_CONTROL_PAYLOAD as usize {
        return Err(Error::new(
            Status::InvalidArg,
            "The data size must not be greater than 125 bytes",
        ));
    }
    Ok(())
}

fn send_error(err: SendError) -> Error {
    let status = match err {
        SendError::NotOpen(_) => Status::GenericFailure,
        SendError::BufferOverflow { .. } | SendError::Closed => Status::GenericFailure,
    };
    Error::new(status, err.to_string())
}

fn client_error_code(err: &ClientError) -> &'static str {
    match err {
        ClientError::Timeout => "WS_ERR_HANDSHAKE_TIMEOUT",
        ClientError::UnexpectedStatus { .. } => "WS_ERR_UNEXPECTED_RESPONSE",
        ClientError::InvalidAcceptKey | ClientError::InvalidHeader(_) => {
            "WS_ERR_INVALID_RESPONSE_HEADERS"
        }
        ClientError::Tls(_) => "WS_ERR_TLS",
        _ => "WS_ERR_CONNECTION_ERROR",
    }
}

async fn connect_task(
    inner: Arc<Inner>,
    url: String,
    client_options: sws_client::ClientOptions,
    js_options: JsClientOptions,
) {
    let Some(callback) = inner.event_callback() else {
        return;
    };
    // Redirects are reported to JavaScript before they are followed; a
    // `terminate()` from a listener aborts the handshake through the cancel
    // flag below.
    let on_redirect = |next: String| {
        let inner = inner.clone();
        async move {
            let callback = inner.event_callback().ok_or(ClientError::Closed)?;
            callback
                .call_async::<()>(Ok(crate::bridge::JsEvent::redirect(next)))
                .await
                .map_err(|_| ClientError::Closed)?;
            // `terminate()` from a listener of the `redirect` event stops
            // the handshake before the next request is made.
            if inner.cancel.load(Ordering::Acquire) {
                return Err(ClientError::Closed);
            }
            Ok(())
        }
    };
    let handshake = sws_client::handshake_notifying(&url, &client_options, &on_redirect);
    tokio::select! {
        biased;
        _ = inner.cancel_notify.notified() => {
            inner.fail_before_open(
                "WebSocket was closed before the connection was established".to_owned(),
                "WS_ERR_CLOSED_ABNORMALLY",
            );
        }
        result = handshake => match result {
            Ok(connected) => {
                // `close()` can land after the last poll of the handshake but
                // before this arm runs: `select!` only prefers the cancel
                // branch when both are ready in the same poll. Abort instead of
                // opening a socket the caller already asked to close.
                if inner.cancel.load(Ordering::Acquire) {
                    inner.fail_before_open(
                        "WebSocket was closed before the connection was established".to_owned(),
                        "WS_ERR_CLOSED_ABNORMALLY",
                    );
                    return;
                }
                *inner.protocol.lock().unwrap() = connected.protocol.clone();
                *inner.extensions.lock().unwrap() = connected.extensions.clone();
                let config = js_options.connection_config(connected.deflate);
                let sws_client::Spawned { handle, events, completion, inbound } = sws_client::spawn_connection(
                    connected.stream,
                    connected.leftover,
                    Role::Client,
                    config,
                );
                let connection_id = handle.id();
                let delivery = Delivery::new(inbound);
                *inner.delivery.lock().unwrap() = Some(delivery.clone());
                *inner.handle.lock().unwrap() = Some(handle);
                inner.ready_state.store(ReadyState::Open as u8, Ordering::Release);
                inner.emit(crate::bridge::JsEvent::open());
                let hooks = Hooks {
                    connection_id,
                    on_closed: None,
                    on_finished: None,
                };
                crate::bridge::run_bridge(events, completion, delivery, callback, hooks).await;
                inner.release_callback();
            }
            Err(err) => {
                // `ws` emits `unexpected-response` with the response and
                // only reports an error when nobody listens for it.
                if let ClientError::UnexpectedStatus { status, headers } = &err {
                    inner.emit(crate::bridge::JsEvent::unexpected_response(
                        *status,
                        headers.clone(),
                    ));
                }
                inner.fail_before_open(err.to_string(), client_error_code(&err));
            }
        }
    }
}
