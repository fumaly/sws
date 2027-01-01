//! Delivers protocol events to JavaScript with batching and backpressure.

use std::sync::Arc;

use napi::bindgen_prelude::*;
use napi::threadsafe_function::{ErrorStrategy, ThreadsafeFunction, ThreadsafeFunctionCallMode};
use napi_derive::napi;
use sws_core::{Completion, ConnectionConfig, ConnectionHandle, Event, InboundBudget, Role};
use sws_transport::Stream;
use tokio::sync::{mpsc, Semaphore};

use crate::{create_callback, spawn};

/// Maximum number of messages coalesced into one JavaScript call.
pub const MAX_BATCH: usize = 256;
/// Batches a bridge may have handed to JavaScript before JavaScript reports
/// having consumed the oldest one. Together with the inbound byte budget
/// this bounds what may wait for the JavaScript thread.
pub const MAX_BATCHES_IN_FLIGHT: usize = 8;

/// State shared between the bridge and the JavaScript thread for one
/// connection: the inbound byte budget and the delivery credits.
#[derive(Clone)]
pub struct Delivery {
    inbound: InboundBudget,
    credits: Arc<Semaphore>,
}

impl Delivery {
    pub fn new(inbound: InboundBudget) -> Self {
        Delivery {
            inbound,
            credits: Arc::new(Semaphore::new(MAX_BATCHES_IN_FLIGHT)),
        }
    }

    /// JavaScript handled a batch of `count` events carrying `bytes` of
    /// payload: its budget is released and the bridge may hand over another
    /// batch.
    pub fn consumed(&self, count: usize, bytes: usize) {
        self.inbound.release_many(count, bytes);
        self.credits.add_permits(1);
    }

    async fn acquire(&self) -> Option<tokio::sync::OwnedSemaphorePermit> {
        self.credits.clone().acquire_owned().await.ok()
    }
}

/// Messages of one delivery: all payloads concatenated in `data`, with
/// `offsets[i]..offsets[i + 1]` bounding message `i` and `binary` telling
/// whether it is a binary message. One buffer per batch avoids creating a
/// native buffer object for every message.
#[napi(object)]
pub struct JsMessages {
    pub data: Buffer,
    pub offsets: Uint32Array,
    pub binary: Uint8Array,
}

#[napi(object)]
pub struct JsError {
    pub message: String,
    pub code: String,
}

#[napi(object)]
pub struct JsEvent {
    /// `open`, `messages`, `ping`, `pong`, `sent` or `close`.
    pub kind: String,
    pub messages: Option<JsMessages>,
    pub data: Option<Buffer>,
    pub code: Option<f64>,
    pub reason: Option<Buffer>,
    pub was_clean: Option<bool>,
    pub error: Option<JsError>,
    /// Callback identifiers of `sent` events, which report a whole batch
    /// of writes with one outcome.
    pub ids: Option<Vec<f64>>,
    pub ok: Option<bool>,
    /// `redirect`: the URL the client is about to connect to.
    pub url: Option<String>,
    /// `unexpected-response`: the response headers.
    pub headers: Option<Vec<crate::JsHeader>>,
}

impl JsEvent {
    pub fn open() -> Self {
        JsEvent {
            kind: "open".to_owned(),
            messages: None,
            data: None,
            code: None,
            reason: None,
            was_clean: None,
            error: None,
            ids: None,
            ok: None,
            url: None,
            headers: None,
        }
    }

    pub fn redirect(url: String) -> Self {
        JsEvent {
            kind: "redirect".to_owned(),
            url: Some(url),
            ..JsEvent::open()
        }
    }

    /// A non-101 handshake response; `code` is the status.
    pub fn unexpected_response(status: u16, headers: Vec<(String, String)>) -> Self {
        JsEvent {
            kind: "unexpected-response".to_owned(),
            code: Some(status as f64),
            headers: Some(
                headers
                    .into_iter()
                    .map(|(name, value)| crate::JsHeader { name, value })
                    .collect(),
            ),
            ..JsEvent::open()
        }
    }

    pub fn close(completion: &Completion) -> Self {
        JsEvent {
            kind: "close".to_owned(),
            messages: None,
            data: None,
            code: Some(completion.code as f64),
            reason: Some(Buffer::from(completion.reason.clone())),
            was_clean: Some(
                completion.error.is_none() && (completion.code == 1000 || completion.code == 1005),
            ),
            error: completion.error.as_ref().map(|err| JsError {
                message: err.to_string(),
                code: err.kind.code().to_owned(),
            }),
            ids: None,
            ok: None,
            url: None,
            headers: None,
        }
    }

    fn control(kind: &str, data: &[u8]) -> Self {
        JsEvent {
            kind: kind.to_owned(),
            messages: None,
            data: Some(Buffer::from(data.to_vec())),
            code: None,
            reason: None,
            was_clean: None,
            error: None,
            ids: None,
            ok: None,
            url: None,
            headers: None,
        }
    }

    pub fn sent(ids: Vec<f64>, ok: bool, message: Option<String>) -> Self {
        JsEvent {
            kind: "sent".to_owned(),
            messages: None,
            data: None,
            code: None,
            reason: None,
            was_clean: None,
            error: message.map(|message| JsError {
                message,
                code: "WS_ERR_SEND_ABORTED".to_owned(),
            }),
            ids: Some(ids),
            ok: Some(ok),
            url: None,
            headers: None,
        }
    }
}

pub type EventCallback = Arc<ThreadsafeFunction<JsEvent, ErrorStrategy::CalleeHandled>>;

/// Notified on the runtime thread when a connection has finished.
pub type ClosedHook = Box<dyn FnOnce(u64) + Send + 'static>;

#[derive(Default)]
pub struct Hooks {
    pub connection_id: u64,
    pub on_closed: Option<ClosedHook>,
    /// Invoked after the final event was delivered (used to release the
    /// JavaScript callback handle).
    pub on_finished: Option<Box<dyn FnOnce() + Send>>,
}

/// Starts the protocol engine for `stream` and the bridge that forwards its
/// events to `callback`. Returns the handle used to drive the connection
/// and the delivery state the embedder reports consumption through.
pub fn run_connection(
    stream: Stream,
    leftover: Vec<u8>,
    role: Role,
    config: ConnectionConfig,
    callback: EventCallback,
    hooks: Hooks,
) -> (ConnectionHandle, Delivery) {
    // `adopt` runs inside a N-API method, where napi-rs has entered its own
    // tokio runtime; the engine must live on the SWS runtime together with
    // its bridge, or every event would cross between two schedulers and two
    // I/O drivers.
    let _guard = crate::runtime().enter();
    let sws_client::Spawned {
        handle,
        events,
        completion,
        inbound,
    } = sws_client::spawn_connection(stream, leftover, role, config);
    drop(_guard);
    let delivery = Delivery {
        inbound,
        credits: Arc::new(Semaphore::new(MAX_BATCHES_IN_FLIGHT)),
    };
    spawn(run_bridge(
        events,
        completion,
        delivery.clone(),
        callback,
        hooks,
    ));
    (handle, delivery)
}

/// Hands the messages collected so far to JavaScript as one batch.
async fn flush(
    delivery: &Delivery,
    callback: &EventCallback,
    batch: &mut Vec<sws_core::Message>,
    bytes: &mut usize,
) -> bool {
    if batch.is_empty() {
        return true;
    }
    let messages = std::mem::take(batch);
    let _sent = std::mem::take(bytes);
    let mut data = Vec::with_capacity(messages.iter().map(|message| message.data.len()).sum());
    let mut offsets = Vec::with_capacity(messages.len() + 1);
    let mut binary = Vec::with_capacity(messages.len());
    offsets.push(0u32);
    for message in &messages {
        data.extend_from_slice(&message.data);
        offsets.push(data.len() as u32);
        binary.push(u8::from(message.binary));
    }
    let event = JsEvent {
        kind: "messages".to_owned(),
        messages: Some(JsMessages {
            data: Buffer::from(data),
            offsets: Uint32Array::new(offsets),
            binary: Uint8Array::new(binary),
        }),
        ..JsEvent::open()
    };
    deliver(delivery, callback, event).await
}

async fn deliver_control(
    delivery: &Delivery,
    callback: &EventCallback,
    kind: &'static str,
    data: Vec<u8>,
) -> bool {
    deliver(delivery, callback, JsEvent::control(kind, &data)).await
}

/// Hands `event` to JavaScript without waiting for it to be handled. The
/// credit it consumes is returned when JavaScript calls
/// [`Delivery::consumed`]; false means the callback is gone.
async fn deliver(delivery: &Delivery, callback: &EventCallback, event: JsEvent) -> bool {
    let Some(permit) = delivery.acquire().await else {
        return false;
    };
    if callback.call(Ok(event), ThreadsafeFunctionCallMode::NonBlocking) == Status::Ok {
        // Held until JavaScript reports the batch consumed.
        permit.forget();
        true
    } else {
        false
    }
}

pub async fn run_bridge(
    mut events: mpsc::Receiver<Event>,
    completion: tokio::task::JoinHandle<Completion>,
    delivery: Delivery,
    callback: EventCallback,
    hooks: Hooks,
) {
    let mut batch: Vec<sws_core::Message> = Vec::with_capacity(MAX_BATCH);
    let mut batch_bytes = 0usize;

    // Backpressure: the bridge keeps at most `MAX_BATCHES_IN_FLIGHT`
    // batches outstanding, and the engine keeps reading only while the
    // inbound budget (released by JavaScript) has room. A JavaScript
    // thread that stops draining therefore stalls the peer instead of
    // growing this process's memory.

    let mut javascript_alive = true;
    'receive: while javascript_alive {
        let event = match events.recv().await {
            Some(event) => event,
            None => break,
        };
        let mut queue = std::collections::VecDeque::new();
        queue.push_back(event);
        // Keep filling the batch while more messages are immediately ready.
        while queue.len() + batch.len() < MAX_BATCH {
            match events.try_recv() {
                Ok(event) => queue.push_back(event),
                Err(_) => break,
            }
        }
        for event in queue {
            match event {
                Event::Message(sws_core::Message { data, binary }) => {
                    batch_bytes += data.len();
                    batch.push(sws_core::Message { data, binary });
                }
                Event::Ping(data) => {
                    // Control frames are delivered individually, in order.
                    if !flush(&delivery, &callback, &mut batch, &mut batch_bytes).await {
                        javascript_alive = false;
                        break 'receive;
                    }
                    if !deliver_control(&delivery, &callback, "ping", data.to_vec()).await {
                        javascript_alive = false;
                        break 'receive;
                    }
                }
                Event::Pong(data) => {
                    if !flush(&delivery, &callback, &mut batch, &mut batch_bytes).await {
                        javascript_alive = false;
                        break 'receive;
                    }
                    if !deliver_control(&delivery, &callback, "pong", data.to_vec()).await {
                        javascript_alive = false;
                        break 'receive;
                    }
                }
            }
        }
        if !javascript_alive {
            break;
        }
        // Flush when nothing else is waiting so a single message is never
        // delayed behind a batch that is still filling.
        if !batch.is_empty()
            && (batch.len() >= MAX_BATCH || events.is_empty())
            && !flush(&delivery, &callback, &mut batch, &mut batch_bytes).await
        {
            javascript_alive = false;
            break;
        }
    }
    if !javascript_alive {
        // JavaScript is gone (environment shutting down). Drop the event
        // receiver and the inbound budget so the engine notices and stops,
        // even while it waits for budget.
        events.close();
        delivery.inbound.close();
    }
    let completion = match completion.await {
        Ok(completion) => completion,
        Err(_) => Completion {
            code: 1006,
            reason: Vec::new(),
            error: Some(sws_core::ConnectionError {
                kind: sws_core::ErrorKind::Io,
                message: "connection task panicked".to_owned(),
                source: None,
            }),
        },
    };
    if javascript_alive {
        // Awaited, so the hooks below run after JavaScript handled the
        // close event (the server emits its own `close` after that).
        let _ = callback
            .call_async::<()>(Ok(JsEvent::close(&completion)))
            .await;
    }
    if let Some(on_closed) = hooks.on_closed {
        on_closed(hooks.connection_id);
    }
    if let Some(on_finished) = hooks.on_finished {
        on_finished();
    }
}

/// Creates the callback used by both native classes.
pub fn event_callback(callback: JsFunction) -> Result<EventCallback> {
    Ok(Arc::new(create_callback::<JsEvent>(&callback)?))
}
