//! WebSocket protocol engine and connection lifecycle for SWS.
//!
//! `sws-core` implements RFC 6455 on top of any `AsyncRead`/`AsyncWrite`
//! pair: frame decoding, masking, fragmentation, control frames, UTF-8
//! validation, the close handshake, permessage-deflate, and the resource
//! limits that protect a process from misbehaving peers. It is independent
//! of Node.js and of how the handshake was performed.
//!
//! # Threading model
//!
//! Each connection is driven by a single [`Connection::run`] future. The
//! owner interacts with it through a [`ConnectionHandle`] (queued writes,
//! close, terminate) and receives data through a bounded event channel,
//! which provides backpressure: if the consumer stops reading events, the
//! engine stops reading from the socket. The events buffered for the
//! consumer are bounded by count *and* by bytes ([`InboundBudget`]), so a
//! slow consumer cannot make a connection hold more than a few MiB.

#![forbid(unsafe_code)]

use std::collections::VecDeque;
use std::fmt;
use std::future::Future;
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use tokio::time::Instant;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use sws_codec::{
    apply_mask, build_close_payload, parse_close_payload, FrameHeader, Opcode, Utf8Validator,
    CLOSE_ABNORMAL, CLOSE_GOING_AWAY, CLOSE_INVALID_PAYLOAD, CLOSE_NO_STATUS, CLOSE_PROTOCOL_ERROR,
    CLOSE_TOO_BIG, MAX_CLOSE_REASON, MAX_CONTROL_PAYLOAD,
};
use sws_compression::{DecompressError, DeflateContext};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot, Notify, Semaphore};

/// Default maximum message payload: 100 MiB, matching `ws`.
pub const DEFAULT_MAX_PAYLOAD: usize = 100 * 1024 * 1024;
/// Default limit for bytes accepted from the API but not yet written.
pub const DEFAULT_WRITE_BUFFER_LIMIT: usize = 64 * 1024 * 1024;
/// Time a close handshake may take after we sent our close frame.
pub const DEFAULT_CLOSE_TIMEOUT: Duration = Duration::from_secs(30);
/// Maximum time a write batch may stay pending before the peer is
/// considered stuck and the connection is dropped.
pub const DEFAULT_WRITE_TIMEOUT: Duration = Duration::from_secs(30);
/// Maximum number of fragments in a single message. `ws` defaults to
/// 16,384, which rejects the Autobahn|Testsuite 9.x cases (they send
/// 16,385 fragments); the bound here only guards against pathological
/// framing, since the payload itself is bounded by `max_payload`.
pub const DEFAULT_MAX_FRAGMENTS: u32 = 1_000_000;
/// Maximum number of automatic pongs waiting to be written before further
/// pings are left unanswered (the `ws` default); protects a connection whose
/// peer floods pings faster than they can be answered.
pub const DEFAULT_MAX_PENDING_AUTO_PONGS: usize = 60;
/// Default byte budget for messages received but not yet handed to the
/// consumer. A single larger message is still delivered on its own.
pub const DEFAULT_INBOUND_BUFFER_LIMIT: usize = 4 * 1024 * 1024;
/// How long we wait for the peer's FIN after a completed close handshake.
pub const LINGER_AFTER_CLOSE: Duration = Duration::from_secs(3);
/// Longest time the close frame waits for the consumer to handle the events
/// that preceded a protocol error or the peer's close frame.
pub const CLOSE_HOLD_MAX: Duration = Duration::from_millis(100);

const MAX_HEADER_LEN: usize = 14;
const MAX_FRAME_HEADER_ACCOUNT: usize = MAX_HEADER_LEN + MAX_CONTROL_PAYLOAD as usize;
const READ_BUFFER_INITIAL: usize = 64 * 1024;
const READ_BUFFER_KEEP_MAX: usize = 1024 * 1024;
/// Bytes read from the socket per call while the buffer has room for them.
const READ_CHUNK: usize = 64 * 1024;
const MAX_BATCH_ITEMS: usize = 1024;
/// Largest payload total a direct write encodes on the embedder's thread.
const DIRECT_WRITE_MAX_BYTES: usize = 64 * 1024;
static NEXT_CONNECTION_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Client,
    Server,
}

/// Heartbeat configuration: send a ping every `interval` and drop the
/// connection when nothing has been received since the previous ping.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Heartbeat {
    pub interval: Duration,
    /// Minimum silence required before a connection is dropped; must be at
    /// least `interval` to give the peer a chance to answer.
    pub timeout: Duration,
}

/// Limits and behaviour of a single connection.
#[derive(Debug)]
pub struct ConnectionConfig {
    pub max_payload: usize,
    pub max_fragments: u32,
    pub skip_utf8_validation: bool,
    /// Answer pings with pongs automatically. With `false` the application
    /// receives the [`Event::Ping`] events and replies itself.
    pub auto_pong: bool,
    /// Automatic pongs that may wait to be written; further pings are not
    /// answered until they are written.
    pub max_pending_auto_pongs: usize,
    pub close_timeout: Duration,
    /// Maximum number of bytes accepted from the API but not yet written to
    /// the socket. `send` fails with [`SendError::BufferOverflow`] beyond it.
    pub write_buffer_limit: usize,
    pub write_timeout: Duration,
    /// Send a close frame (1001) and drop the connection when no frame has
    /// arrived for this long.
    pub idle_timeout: Option<Duration>,
    pub heartbeat: Option<Heartbeat>,
    /// Negotiated permessage-deflate context, when both peers agreed. Boxed
    /// because the deflate state (LZ77 window bookkeeping) is tens of KiB.
    pub deflate: Option<Box<DeflateContext>>,
    /// Capacity of the channel carrying messages to the consumer.
    pub event_queue_capacity: usize,
    /// Maximum payload bytes buffered for the consumer before the engine
    /// stops reading from the socket.
    pub inbound_buffer_limit: usize,
}

impl Default for ConnectionConfig {
    fn default() -> Self {
        ConnectionConfig {
            max_payload: DEFAULT_MAX_PAYLOAD,
            max_fragments: DEFAULT_MAX_FRAGMENTS,
            skip_utf8_validation: false,
            auto_pong: true,
            max_pending_auto_pongs: DEFAULT_MAX_PENDING_AUTO_PONGS,
            close_timeout: DEFAULT_CLOSE_TIMEOUT,
            write_buffer_limit: DEFAULT_WRITE_BUFFER_LIMIT,
            write_timeout: DEFAULT_WRITE_TIMEOUT,
            idle_timeout: None,
            heartbeat: None,
            deflate: None,
            event_queue_capacity: 256,
            inbound_buffer_limit: DEFAULT_INBOUND_BUFFER_LIMIT,
        }
    }
}

/// Ready state values, identical to the WHATWG and `ws` constants.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ReadyState {
    Connecting = 0,
    Open = 1,
    Closing = 2,
    Closed = 3,
}

impl From<u8> for ReadyState {
    fn from(value: u8) -> Self {
        match value {
            0 => ReadyState::Connecting,
            1 => ReadyState::Open,
            2 => ReadyState::Closing,
            _ => ReadyState::Closed,
        }
    }
}

// ---------------------------------------------------------------------------
// Public types shared with the embedder
// ---------------------------------------------------------------------------

/// A complete message received from the peer.
#[derive(Debug)]
pub struct Message {
    pub data: Vec<u8>,
    pub binary: bool,
}

/// Data delivered to the consumer. Messages own their buffer so it can be
/// handed to a foreign runtime without copying.
#[derive(Debug)]
pub enum Event {
    Message(Message),
    Ping(Bytes),
    Pong(Bytes),
}

impl Event {
    /// Payload size of the event, which is what it charges to the
    /// [`InboundBudget`].
    pub fn payload_len(&self) -> usize {
        match self {
            Event::Message(message) => message.data.len(),
            Event::Ping(data) | Event::Pong(data) => data.len(),
        }
    }
}

/// Error categories exposed on the JavaScript `error` event. Names mirror
/// the `ws` error codes where an equivalent exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    InvalidOpcode,
    ControlTooLarge,
    InvalidMask,
    InvalidRsvBits,
    InvalidUtf8,
    MessageTooBig,
    Protocol,
    Decompress,
    Io,
    WriteTimeout,
    Aborted,
}

impl ErrorKind {
    pub fn code(self) -> &'static str {
        match self {
            ErrorKind::InvalidOpcode => "WS_ERR_INVALID_OPCODE",
            ErrorKind::ControlTooLarge => "WS_ERR_INVALID_CONTROL_TOO_LARGE",
            ErrorKind::InvalidMask => "WS_ERR_INVALID_MASK",
            ErrorKind::InvalidRsvBits => "WS_ERR_INVALID_RSV_BITS",
            ErrorKind::InvalidUtf8 => "WS_ERR_INVALID_UTF8",
            ErrorKind::MessageTooBig => "WS_ERR_UNSUPPORTED_MESSAGE_LENGTH",
            ErrorKind::Protocol => "WS_ERR_INVALID_CLOSE_CODE",
            ErrorKind::Decompress => "WS_ERR_INVALID_PAYLOAD_DATA",
            ErrorKind::Io => "WS_ERR_SOCKET",
            ErrorKind::WriteTimeout => "SWS_ERR_WRITE_TIMEOUT",
            ErrorKind::Aborted => "WS_ERR_SOCKET_CLOSED",
        }
    }

    fn close_code(self) -> u16 {
        match self {
            ErrorKind::InvalidUtf8 | ErrorKind::Decompress => CLOSE_INVALID_PAYLOAD,
            ErrorKind::MessageTooBig => CLOSE_TOO_BIG,
            _ => CLOSE_PROTOCOL_ERROR,
        }
    }
}

/// Told to an engine whose consumer stopped accepting events.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("the event consumer is gone")]
pub struct ConsumerGone;

/// Byte budget for the events queued for the consumer of a connection.
///
/// The engine reserves the payload size of every event it queues and the
/// consumer calls [`InboundBudget::release`] once the data reached its user.
/// While the budget is exhausted the engine stops reading from the socket,
/// so a consumer that falls behind slows its peer down instead of growing
/// this process's memory. The budget bounds what is *queued*: one message
/// may be larger than the budget (up to `max_payload`) and is still
/// delivered.
#[derive(Clone, Debug)]
pub struct InboundBudget {
    shared: Arc<BudgetState>,
}

#[derive(Debug)]
struct BudgetState {
    permits: Arc<Semaphore>,
    limit: usize,
    closed: AtomicBool,
    closed_notify: Notify,
    consumed: AtomicU64,
    consumed_notify: Notify,
}

impl InboundBudget {
    fn new(limit: usize) -> Self {
        let limit = limit.max(1);
        InboundBudget {
            shared: Arc::new(BudgetState {
                permits: Arc::new(Semaphore::new(limit)),
                limit,
                closed: AtomicBool::new(false),
                closed_notify: Notify::new(),
                consumed: AtomicU64::new(0),
                consumed_notify: Notify::new(),
            }),
        }
    }

    /// Bytes an event with `bytes` of payload charges. A payload larger than
    /// the whole budget is charged the full budget.
    fn charge(&self, bytes: usize) -> u32 {
        bytes.clamp(1, self.shared.limit) as u32
    }

    /// Waits until an event carrying `bytes` of payload fits in the budget.
    pub async fn reserve(&self, bytes: usize) -> Result<(), ConsumerGone> {
        let charge = self.charge(bytes);
        let permits = self.shared.permits.clone();
        loop {
            // Register for the close notification before checking the flag
            // so a [`InboundBudget::close`] during the wait is never missed.
            let notified = self.shared.closed_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.shared.closed.load(Ordering::Acquire) {
                return Err(ConsumerGone);
            }
            tokio::select! {
                biased;
                _ = &mut notified => {}
                permit = permits.clone().acquire_many_owned(charge) => {
                    match permit {
                        Ok(permit) => permit.forget(),
                        Err(_) => return Err(ConsumerGone),
                    }
                    return Ok(());
                }
            }
        }
    }

    fn try_reserve(&self, bytes: usize) -> bool {
        match self.shared.permits.try_acquire_many(self.charge(bytes)) {
            Ok(permit) => {
                permit.forget();
                true
            }
            Err(_) => false,
        }
    }

    /// Gives back the budget of an event of `bytes` of payload after its
    /// data was handed to the user.
    pub fn release(&self, bytes: usize) {
        self.release_many(1, bytes);
    }

    /// [`InboundBudget::release`] for `count` events carrying `bytes` of
    /// payload in total.
    pub fn release_many(&self, count: usize, bytes: usize) {
        let shared = &self.shared;
        let charge = bytes.clamp(count, count.saturating_mul(shared.limit));
        shared.permits.add_permits(charge);
        shared.consumed.fetch_add(count as u64, Ordering::AcqRel);
        shared.consumed_notify.notify_waiters();
    }

    /// Number of events the consumer released so far.
    pub fn consumed(&self) -> u64 {
        self.shared.consumed.load(Ordering::Acquire)
    }

    /// Resolves when the consumer released at least one more event.
    pub async fn consumed_notified(&self) {
        self.shared.consumed_notify.notified().await;
    }

    /// Unblocks an engine that waits for budget although no consumer will
    /// ever release any; the connection then ends with an error.
    pub fn close(&self) {
        self.shared.closed.store(true, Ordering::Release);
        self.shared.closed_notify.notify_waiters();
    }
}

/// Why a connection ended. `error` is `None` for clean and peer-initiated
/// closes (including an abrupt EOF, which reports 1006 like `ws`).
#[derive(Debug)]
pub struct Completion {
    pub code: u16,
    pub reason: Vec<u8>,
    pub error: Option<ConnectionError>,
}

#[derive(Debug, Error)]
#[error("{message}")]
pub struct ConnectionError {
    pub kind: ErrorKind,
    pub message: String,
    #[source]
    pub source: Option<io::Error>,
}

impl ConnectionError {
    fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        ConnectionError {
            kind,
            message: message.into(),
            source: None,
        }
    }

    fn io(message: impl Into<String>, source: io::Error) -> Self {
        ConnectionError {
            kind: ErrorKind::Io,
            message: message.into(),
            source: Some(source),
        }
    }
}

/// Reason a request made through [`ConnectionHandle`] was refused.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SendError {
    #[error("WebSocket is not open: readyState {0}")]
    NotOpen(u8),
    #[error("send buffer overflow: {queued} bytes are queued and the limit is {limit}")]
    BufferOverflow { queued: usize, limit: usize },
    #[error("WebSocket was closed before the data could be sent")]
    Closed,
}

/// Result delivered to a send callback once the frame reached the socket.
pub type SendResult = Result<(), SendError>;
pub type SendCallback = oneshot::Sender<SendResult>;

/// Position of a data frame inside a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fragment {
    /// The frame is a complete message.
    Whole,
    /// First frame of a fragmented message.
    First,
    /// Middle frame.
    Continuation,
    /// Final frame.
    Last,
}

/// Work submitted to the connection's writer.
#[derive(Debug)]
pub enum Outbound {
    Data {
        payload: Bytes,
        binary: bool,
        fragment: Fragment,
        compress: Option<bool>,
        done: Option<SendCallback>,
    },
    Ping {
        payload: Bytes,
        done: Option<SendCallback>,
    },
    Pong {
        payload: Bytes,
        done: Option<SendCallback>,
    },
    Close {
        code: Option<u16>,
        reason: String,
    },
    /// What is left of frames that the embedder wrote partly through
    /// [`ConnectionHandle::try_direct_write`]. The bytes are on the wire
    /// format already and go ahead of everything else; `accounted` is what
    /// the API writes they encode reserved against the write buffer limit.
    Raw {
        data: Bytes,
        callbacks: Vec<SendCallback>,
        accounted: usize,
    },
}

impl Outbound {
    /// Attaches the completion callback of a data, ping or pong frame.
    pub fn set_done(&mut self, done: SendCallback) {
        match self {
            Outbound::Data { done: slot, .. }
            | Outbound::Ping { done: slot, .. }
            | Outbound::Pong { done: slot, .. } => *slot = Some(done),
            Outbound::Close { .. } | Outbound::Raw { .. } => {}
        }
    }

    /// Takes every callback that must run once this item reached the socket.
    fn callbacks(&mut self) -> Vec<SendCallback> {
        match self {
            Outbound::Data { done, .. }
            | Outbound::Ping { done, .. }
            | Outbound::Pong { done, .. } => done.take().into_iter().collect(),
            Outbound::Raw { callbacks, .. } => std::mem::take(callbacks),
            Outbound::Close { .. } => Vec::new(),
        }
    }

    /// Bytes reserved against the write buffer limit for this item.
    pub fn accounted(&self) -> usize {
        match self {
            Outbound::Data { payload, .. } => payload.len() + MAX_HEADER_LEN + 125,
            Outbound::Ping { payload, .. } | Outbound::Pong { payload, .. } => {
                payload.len() + MAX_HEADER_LEN
            }
            Outbound::Close { .. } => MAX_FRAME_HEADER_ACCOUNT,
            Outbound::Raw { accounted, .. } => *accounted,
        }
    }

    /// Payload bytes of the frame.
    fn payload_len(&self) -> usize {
        match self {
            Outbound::Data { payload, .. }
            | Outbound::Ping { payload, .. }
            | Outbound::Pong { payload, .. } => payload.len(),
            Outbound::Close { reason, .. } => reason.len() + 2,
            Outbound::Raw { data, .. } => data.len(),
        }
    }

    /// Whether a frame can be encoded without the engine's state: it is
    /// not a close frame (closing is sequenced by the engine) and it will
    /// not be compressed, which needs the connection's deflate context.
    fn direct_eligible(&self, shared: &Shared) -> bool {
        match self {
            Outbound::Data {
                payload,
                fragment,
                compress,
                ..
            } => {
                *fragment != Fragment::Whole
                    || *compress == Some(false)
                    || !shared.deflate_active
                    || payload.len() < shared.compress_threshold
            }
            Outbound::Ping { .. } | Outbound::Pong { .. } => true,
            Outbound::Close { .. } | Outbound::Raw { .. } => false,
        }
    }
}

struct Shared {
    id: u64,
    state: AtomicU8,
    /// Outgoing fragment state: 0 none, 1 text, 2 binary.
    fragment: AtomicU8,
    queued_bytes: AtomicU64,
    write_buffer_limit: usize,
    terminate: AtomicBool,
    terminate_notify: Notify,
    /// Set before the engine queues a close frame. Checked under the stream
    /// lock by direct writes, which refuse once it is set.
    closing: AtomicBool,
    /// Frames the engine queued itself (pongs, heartbeat pings, close
    /// frames) that are not on the socket yet. Direct writes wait for them
    /// so that frames keep leaving in the order they were produced.
    internal_pending: AtomicU64,
    /// Messages of at least this many bytes are compressed when the
    /// connection negotiated `permessage-deflate`.
    compress_threshold: usize,
    deflate_active: bool,
    /// 0 client, 1 server; decides whether direct writes mask.
    role: AtomicU8,
    /// The stream for writes from the embedder's thread, while the
    /// connection runs. Cleared when the engine ends so the stream is
    /// released with it.
    direct: Mutex<Option<Arc<dyn DirectWriter>>>,
}

/// A stream that accepts one write attempt from the embedder's thread
/// without waiting: it either writes or reports that it is busy.
pub trait TryWriter {
    fn try_write(&mut self, buf: &[u8]) -> io::Result<usize>;
}

impl<W: AsyncWrite + Unpin> TryWriter for W {
    fn try_write(&mut self, buf: &[u8]) -> io::Result<usize> {
        // One poll with a waker that does nothing. A plain TCP stream either
        // writes or reports that it is not ready; a stream that buffers data
        // and returns `Pending` (TLS) must not be used for direct writes,
        // which is the embedder's choice when it shares the stream.
        match Pin::new(self).poll_write(&mut Context::from_waker(Waker::noop()), buf) {
            Poll::Ready(result) => result,
            Poll::Pending => Err(io::ErrorKind::WouldBlock.into()),
        }
    }
}

/// Outcome of an attempt to write through a [`DirectWriter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DirectAttempt {
    /// Everything reached the socket.
    Complete,
    /// Part of the data reached the socket; the rest was queued.
    Remainder,
    /// Nothing was written; the items must be queued instead.
    Busy,
}

/// Exclusive access to a connection's stream for writes from the
/// embedder's thread, used by [`ConnectionHandle::try_direct_write`].
pub trait DirectWriter: Send + Sync {
    /// Runs `write` with exclusive access to the stream, or returns `None`
    /// when the engine holds the stream at this moment.
    fn try_write(
        &self,
        write: &mut dyn FnMut(&mut dyn TryWriter) -> DirectAttempt,
    ) -> Option<DirectAttempt>;
}

impl<W: AsyncWrite + Unpin + Send + 'static> DirectWriter for tokio::sync::Mutex<W> {
    fn try_write(
        &self,
        write: &mut dyn FnMut(&mut dyn TryWriter) -> DirectAttempt,
    ) -> Option<DirectAttempt> {
        let mut guard = self.try_lock().ok()?;
        let mut stream: &mut W = &mut guard;
        Some(write(&mut stream))
    }
}

/// Wraps the write half of a stream so that both the engine and the
/// embedder's thread can write to it; see [`connect_shared`].
pub fn share_writer<W>(writer: W) -> (Arc<tokio::sync::Mutex<W>>, Arc<dyn DirectWriter>)
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    let shared = Arc::new(tokio::sync::Mutex::new(writer));
    let direct: Arc<dyn DirectWriter> = shared.clone();
    (shared, direct)
}

/// Cloneable handle used by the embedder to drive a connection.
///
/// All methods are non-blocking and safe to call from any thread.
#[derive(Clone)]
pub struct ConnectionHandle {
    /// Queue of API writes. Unbounded in the number of items because the
    /// byte limit checked by `reserve` is what bounds it.
    tx: mpsc::UnboundedSender<Outbound>,
    shared: Arc<Shared>,
}

impl fmt::Debug for ConnectionHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectionHandle")
            .field("id", &self.shared.id)
            .field("state", &self.ready_state())
            .field("queued_bytes", &self.buffered_amount())
            .finish()
    }
}

impl ConnectionHandle {
    fn new(
        config: &ConnectionConfig,
        direct: Option<Arc<dyn DirectWriter>>,
    ) -> (Self, mpsc::UnboundedReceiver<Outbound>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let handle = ConnectionHandle {
            tx,
            shared: Arc::new(Shared {
                id: NEXT_CONNECTION_ID.fetch_add(1, Ordering::Relaxed),
                state: AtomicU8::new(ReadyState::Open as u8),
                fragment: AtomicU8::new(0),
                queued_bytes: AtomicU64::new(0),
                write_buffer_limit: config.write_buffer_limit,
                terminate: AtomicBool::new(false),
                terminate_notify: Notify::new(),
                closing: AtomicBool::new(false),
                internal_pending: AtomicU64::new(0),
                compress_threshold: config
                    .deflate
                    .as_deref()
                    .map(|deflate| deflate.threshold())
                    .unwrap_or(usize::MAX),
                deflate_active: config.deflate.is_some(),
                role: AtomicU8::new(0),
                direct: Mutex::new(direct),
            }),
        };
        (handle, rx)
    }

    pub fn id(&self) -> u64 {
        self.shared.id
    }

    pub fn ready_state(&self) -> ReadyState {
        ReadyState::from(self.shared.state.load(Ordering::Acquire))
    }

    fn role(&self) -> Role {
        if self.shared.role.load(Ordering::Acquire) == 1 {
            Role::Server
        } else {
            Role::Client
        }
    }

    /// Bytes accepted from the API but not yet written to the socket.
    pub fn buffered_amount(&self) -> usize {
        self.shared.queued_bytes.load(Ordering::Acquire) as usize
    }

    /// Position a data frame with these flags takes in the outgoing message.
    /// With `fin = false` the frame starts or continues a fragmented
    /// message; the first frame decides text vs binary.
    pub fn data_fragment(&self, binary: bool, fin: bool) -> Result<Fragment, SendError> {
        let fragment = match (self.shared.fragment.load(Ordering::Acquire), fin) {
            (0, true) => Fragment::Whole,
            (0, false) => {
                self.shared
                    .fragment
                    .store(if binary { 2 } else { 1 }, Ordering::Release);
                Fragment::First
            }
            (current, false) => {
                if (current == 2) != binary {
                    return Err(SendError::Closed);
                }
                Fragment::Continuation
            }
            (_, true) => {
                self.shared.fragment.store(0, Ordering::Release);
                Fragment::Last
            }
        };
        Ok(fragment)
    }

    /// Queues a data frame. With `fin = false` the frame starts or continues
    /// a fragmented message; the first frame decides text vs binary.
    pub fn send(
        &self,
        payload: Bytes,
        binary: bool,
        fin: bool,
        compress: Option<bool>,
        done: Option<SendCallback>,
    ) -> Result<(), SendError> {
        let fragment = self.data_fragment(binary, fin)?;
        let item = Outbound::Data {
            payload,
            binary,
            fragment,
            compress,
            done,
        };
        self.submit(item)
    }

    pub fn ping(&self, payload: Bytes, done: Option<SendCallback>) -> Result<(), SendError> {
        self.submit(Outbound::Ping { payload, done })
    }

    pub fn pong(&self, payload: Bytes, done: Option<SendCallback>) -> Result<(), SendError> {
        self.submit(Outbound::Pong { payload, done })
    }

    /// Like [`ConnectionHandle::send`], but writes the frame to the socket
    /// from the calling thread when nothing else is queued for the
    /// connection and the stream is free, which avoids waking the engine.
    /// Frames that cannot take that path are queued exactly like `send`.
    pub fn send_direct(
        &self,
        payload: Bytes,
        binary: bool,
        fin: bool,
        compress: Option<bool>,
        done: Option<SendCallback>,
    ) -> DirectSend {
        match self.data_fragment(binary, fin) {
            Ok(fragment) => {
                let item = Outbound::Data {
                    payload,
                    binary,
                    fragment,
                    compress,
                    done,
                };
                self.try_send_direct(item)
            }
            Err(err) => DirectSend::Refused(err),
        }
    }

    /// [`ConnectionHandle::ping`] with the direct write of [`Self::try_send_direct`].
    pub fn ping_direct(&self, payload: Bytes, done: Option<SendCallback>) -> DirectSend {
        self.try_send_direct(Outbound::Ping { payload, done })
    }

    /// [`ConnectionHandle::pong`] with the direct write of [`Self::try_send_direct`].
    pub fn pong_direct(&self, payload: Bytes, done: Option<SendCallback>) -> DirectSend {
        self.try_send_direct(Outbound::Pong { payload, done })
    }

    /// Reserves the write buffer for `item` and writes it from the calling
    /// thread if possible. Nothing is queued when the result is `Written`
    /// or `Refused`.
    pub fn try_send_direct(&self, item: Outbound) -> DirectSend {
        if let Err(err) = self.check_open() {
            return DirectSend::Refused(err);
        }
        if let Err(err) = self.reserve(item.accounted()) {
            return DirectSend::Refused(err);
        }
        match self.try_direct_write(vec![item]) {
            Ok(callbacks) => {
                for callback in callbacks {
                    let _ = callback.send(Ok(()));
                }
                DirectSend::Written
            }
            Err(items) => match self.queue_reserved(items) {
                Ok(()) => DirectSend::Queued,
                Err(err) => DirectSend::Refused(err),
            },
        }
    }

    /// Writes frames whose bytes were reserved with [`ConnectionHandle::reserve`]
    /// from the calling thread. Every frame must be eligible (see
    /// [`Outbound::direct_eligible`]) and together not larger than
    /// [`DIRECT_WRITE_MAX_BYTES`]; otherwise, or when the engine is writing,
    /// has frames of its own pending, or the stream does not accept
    /// everything, the items are returned untouched for the caller to queue.
    /// The callbacks of frames that reached the socket are returned as `Ok`.
    ///
    /// When only part of the data could be written the rest is queued ahead
    /// of everything else, together with the callbacks, and `Ok` is empty.
    pub fn try_direct_write(
        &self,
        mut items: Vec<Outbound>,
    ) -> Result<Vec<SendCallback>, Vec<Outbound>> {
        let Some(direct) = self.shared.direct.lock().ok().and_then(|d| d.clone()) else {
            return Err(items);
        };
        let mut accounted = 0usize;
        let mut payload_bytes = 0usize;
        for item in &items {
            accounted += item.accounted();
            payload_bytes += item.payload_len();
            if !item.direct_eligible(&self.shared) {
                return Err(items);
            }
        }
        if payload_bytes > DIRECT_WRITE_MAX_BYTES {
            return Err(items);
        }
        let mut callbacks = Vec::new();
        let attempt = direct.try_write(&mut |stream| {
            // Checked while holding the stream: the engine sets `closing`
            // before it queues a close frame and needs the same lock to
            // write it, so a direct write either precedes that frame or is
            // refused here.
            if self.shared.closing.load(Ordering::Acquire)
                || self.ready_state() != ReadyState::Open
                || self.shared.internal_pending.load(Ordering::Acquire) != 0
                || self.shared.queued_bytes.load(Ordering::Acquire) as usize != accounted
            {
                return DirectAttempt::Busy;
            }
            let mut wire = BytesMut::with_capacity(payload_bytes + items.len() * MAX_HEADER_LEN);
            for item in &mut items {
                callbacks.extend(item.callbacks());
                encode_frame(self.role(), item, false, &mut wire);
            }
            let total = wire.len();
            match stream.try_write(&wire) {
                Ok(n) if n >= total => DirectAttempt::Complete,
                Ok(n) => {
                    // The remainder keeps its place ahead of everything
                    // queued later; its callbacks complete with it.
                    let mut rest = Vec::with_capacity(total - n);
                    rest.extend_from_slice(&wire[n..]);
                    if self
                        .tx
                        .send(Outbound::Raw {
                            data: Bytes::from(rest),
                            callbacks: std::mem::take(&mut callbacks),
                            accounted,
                        })
                        .is_err()
                    {
                        for callback in callbacks.drain(..) {
                            let _ = callback.send(Err(SendError::Closed));
                        }
                    }
                    DirectAttempt::Remainder
                }
                Err(_) => DirectAttempt::Busy,
            }
        });
        match attempt {
            Some(DirectAttempt::Complete) => {
                self.refund(accounted);
                Ok(callbacks)
            }
            // The callbacks travel with the remainder.
            Some(DirectAttempt::Remainder) => Ok(Vec::new()),
            Some(DirectAttempt::Busy) | None => Err(items),
        }
    }

    fn check_open(&self) -> Result<(), SendError> {
        let state = self.shared.state.load(Ordering::Acquire);
        if state != ReadyState::Open as u8 {
            return Err(SendError::NotOpen(state));
        }
        Ok(())
    }

    fn submit(&self, item: Outbound) -> Result<(), SendError> {
        self.check_open()?;
        self.reserve(item.accounted())?;
        self.queue_reserved(vec![item])
    }

    /// Queues items whose bytes were already reserved with
    /// [`ConnectionHandle::reserve`], for example after
    /// [`ConnectionHandle::try_direct_write`] returned them. They keep
    /// their place behind everything queued earlier.
    pub fn queue_reserved(&self, items: Vec<Outbound>) -> Result<(), SendError> {
        for item in items {
            if let Err(err) = self.tx.send(item) {
                let mut item = err.0;
                self.refund(item.accounted());
                for callback in item.callbacks() {
                    let _ = callback.send(Err(SendError::Closed));
                }
                return Err(SendError::Closed);
            }
        }
        Ok(())
    }

    /// Reserves `bytes` against the write buffer limit for items that will
    /// be passed to [`ConnectionHandle::try_direct_write`]. Release them
    /// with [`ConnectionHandle::refund`] if the items are not queued after all.
    pub fn reserve(&self, bytes: usize) -> Result<(), SendError> {
        let limit = self.shared.write_buffer_limit;
        let mut queued = self.shared.queued_bytes.load(Ordering::Acquire);
        loop {
            if queued.saturating_add(bytes as u64) > limit as u64 {
                return Err(SendError::BufferOverflow {
                    queued: queued as usize,
                    limit,
                });
            }
            match self.shared.queued_bytes.compare_exchange_weak(
                queued,
                queued + bytes as u64,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(()),
                Err(current) => queued = current,
            }
        }
    }

    /// Gives back bytes reserved with [`ConnectionHandle::reserve`].
    pub fn refund(&self, bytes: usize) {
        self.shared
            .queued_bytes
            .fetch_sub(bytes as u64, Ordering::AcqRel);
    }

    /// Starts the closing handshake. Further `send` calls are refused.
    pub fn close(&self, code: Option<u16>, reason: String) {
        self.shared
            .state
            .store(ReadyState::Closing as u8, Ordering::Release);
        let _ = self.tx.send(Outbound::Close { code, reason });
    }

    /// Drops the socket immediately. The run loop ends with code 1006.
    pub fn terminate(&self) {
        self.shared.terminate.store(true, Ordering::Release);
        self.shared.terminate_notify.notify_one();
    }
}

/// Result of [`ConnectionHandle::try_send_direct`].
#[derive(Debug)]
pub enum DirectSend {
    /// The frame reached the socket from the calling thread.
    Written,
    /// The frame was queued for the engine: the stream was busy, another
    /// frame is ahead of it, or it needs the engine (close frame,
    /// compression, large payload).
    Queued,
    /// Nothing was queued: the connection is not open or the write buffer
    /// limit is exceeded.
    Refused(SendError),
}

/// Describes the frame an item encodes.
struct FrameDesc {
    opcode: Opcode,
    fin: bool,
    payload: Bytes,
}

fn frame_desc(item: &Outbound) -> Option<FrameDesc> {
    match item {
        Outbound::Data {
            payload,
            binary,
            fragment,
            ..
        } => {
            let opcode = match fragment {
                Fragment::First | Fragment::Whole => {
                    if *binary {
                        Opcode::Binary
                    } else {
                        Opcode::Text
                    }
                }
                Fragment::Continuation | Fragment::Last => Opcode::Continuation,
            };
            let fin = matches!(fragment, Fragment::Whole | Fragment::Last);
            Some(FrameDesc {
                opcode,
                fin,
                payload: payload.clone(),
            })
        }
        Outbound::Ping { payload, .. } => Some(FrameDesc {
            opcode: Opcode::Ping,
            fin: true,
            payload: payload.clone(),
        }),
        Outbound::Pong { payload, .. } => Some(FrameDesc {
            opcode: Opcode::Pong,
            fin: true,
            payload: payload.clone(),
        }),
        Outbound::Close { code, reason } => Some(FrameDesc {
            opcode: Opcode::Close,
            fin: true,
            payload: Bytes::from(build_close_payload(*code, reason)),
        }),
        Outbound::Raw { .. } => None,
    }
}

/// Appends a frame header for `len` payload bytes to `wire` and returns the
/// masking key, which clients generate for every frame.
fn push_header(
    wire: &mut BytesMut,
    role: Role,
    opcode: Opcode,
    fin: bool,
    rsv1: bool,
    len: usize,
) -> Option<[u8; 4]> {
    let key = (role == Role::Client).then(rand::random::<[u8; 4]>);
    sws_codec::write_header(wire, fin, rsv1, opcode, key, len);
    key
}

/// Appends the payload after a header written by [`push_header`]: copied
/// and masked for clients, shared for servers.
fn push_payload(wire: &mut BytesMut, payload: &Bytes, key: Option<[u8; 4]>) {
    let len = payload.len();
    if let Some(key) = key {
        // Client frames are masked: the payload is copied once, into the
        // frame, with the mask applied.
        let start = wire.len();
        wire.resize(start + len, 0);
        sws_codec::mask_copy(payload, &mut wire[start..], key, 0);
    } else {
        wire.extend_from_slice(payload);
    }
}

/// Encodes one queued frame at the end of `wire` (header and payload
/// contiguous). Used for direct writes and for compressed frames.
fn encode_frame(role: Role, item: &Outbound, rsv1: bool, wire: &mut BytesMut) {
    if let Outbound::Raw { data, .. } = item {
        wire.extend_from_slice(data);
        return;
    }
    let Some(frame) = frame_desc(item) else {
        return;
    };
    let key = push_header(
        wire,
        role,
        frame.opcode,
        frame.fin,
        rsv1,
        frame.payload.len(),
    );
    push_payload(wire, &frame.payload, key);
}

// ---------------------------------------------------------------------------
// Connection driver
// ---------------------------------------------------------------------------

/// A batch of frames being written to the socket. Writing proceeds in
/// steps driven by socket writability (see `Connection::write_batch`), so
/// the engine keeps reading while a large batch is in progress.
struct Writing {
    buffers: Vec<Bytes>,
    callbacks: Vec<SendCallback>,
    accounted: usize,
    /// Engine frames (pongs, close frames) in the batch.
    internal: u64,
    started: Instant,
}

/// Why we are closing, which decides what happens after the close frame is
/// on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Closing {
    /// We sent a close frame and wait for the peer's close frame.
    WaitingPeer,
    /// The peer closed first and we echoed (or are echoing) its frame.
    PeerClosed,
    /// A protocol fault occurred; a close frame with the error code is queued.
    Fault,
}

struct Assembler {
    fragments: BytesMut,
    opcode: Option<Opcode>,
    compressed: bool,
    count: u32,
    utf8: Utf8Validator,
}

impl Assembler {
    fn active(&self) -> bool {
        self.opcode.is_some()
    }

    fn new() -> Self {
        Assembler {
            fragments: BytesMut::new(),
            opcode: None,
            compressed: false,
            count: 0,
            utf8: Utf8Validator::new(),
        }
    }

    fn reset(&mut self) {
        self.fragments = BytesMut::new();
        self.opcode = None;
        self.compressed = false;
        self.count = 0;
        self.utf8.reset();
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Step {
    Continue,
    Finish,
}

/// Drives one WebSocket connection to completion.
pub struct Connection<R, W> {
    reader: R,
    /// Shared with direct writers (see [`DirectWriter`]); the engine holds
    /// the lock only while it writes a batch.
    writer: Arc<tokio::sync::Mutex<W>>,
    shared: Arc<Shared>,
    role: Role,
    config: ConnectionConfig,
    decoder: sws_codec::HeaderDecoder,
    read_buf: BytesMut,
    assembler: Assembler,
    /// Frames waiting to be written with a flag telling whether the write
    /// buffer limit was reserved for them (API writes) or not (control frames
    /// generated by the engine itself).
    pending: VecDeque<(Outbound, bool)>,
    /// Batch currently on its way to the socket, ahead of `pending`.
    writing: Option<Writing>,
    write_rx: mpsc::UnboundedReceiver<Outbound>,
    /// Event that neither the byte budget nor the channel had room for.
    pending_event: Option<(Event, usize)>,
    /// Events handed to the channel so far; compared with the consumer's
    /// count to see whether it is behind.
    emitted: u64,
    /// Set while the close frame waits for the consumer to handle the events
    /// that preceded it: the frame to send and the deadline.
    close_hold: Option<(Option<u16>, String, Instant)>,
    inbound: InboundBudget,
    closing: Option<Closing>,
    close_sent_at: Option<Instant>,
    /// Automatic pongs queued but not yet on the socket.
    pending_auto_pongs: usize,
    /// (code, reason) received from the peer, when its close frame arrived.
    peer_close: Option<(u16, Vec<u8>)>,
    fault: Option<ConnectionError>,
    last_received: Instant,
    last_ping_sent: Option<Instant>,
}

/// Creates a connection over an already-established stream together with its
/// handle. The stream halves may come from `tokio::io::split`.
pub fn connect<R, W>(
    reader: R,
    writer: W,
    role: Role,
    config: ConnectionConfig,
) -> (Connection<R, W>, ConnectionHandle)
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    connect_shared(
        reader,
        Arc::new(tokio::sync::Mutex::new(writer)),
        role,
        config,
        None,
    )
}

/// Like [`connect`], with the write half already shared through a
/// [`tokio::sync::Mutex`] (see [`share_writer`]). When `direct` wraps the
/// same stream, the handle can write frames from the embedder's thread with
/// [`ConnectionHandle::try_direct_write`]; pass `None` for streams that
/// buffer data instead of writing when asked to (TLS).
pub fn connect_shared<R, W>(
    reader: R,
    writer: Arc<tokio::sync::Mutex<W>>,
    role: Role,
    config: ConnectionConfig,
    direct: Option<Arc<dyn DirectWriter>>,
) -> (Connection<R, W>, ConnectionHandle)
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let (handle, write_rx) = ConnectionHandle::new(&config, direct);
    handle
        .shared
        .role
        .store(if role == Role::Server { 1 } else { 0 }, Ordering::Release);
    let decoder_limit = config.max_payload as u64 + (config.max_payload as u64 / 64) + 1024;
    let connection = Connection {
        reader,
        writer,
        shared: handle.shared.clone(),
        role,
        decoder: sws_codec::HeaderDecoder::new(decoder_limit),
        read_buf: BytesMut::with_capacity(READ_BUFFER_INITIAL),
        assembler: Assembler::new(),
        pending: VecDeque::new(),
        writing: None,
        write_rx,
        pending_event: None,
        emitted: 0,
        close_hold: None,
        inbound: InboundBudget::new(config.inbound_buffer_limit),
        closing: None,
        close_sent_at: None,
        pending_auto_pongs: 0,
        peer_close: None,
        fault: None,
        last_received: Instant::now(),
        last_ping_sent: None,
        config,
    };
    (connection, handle)
}

impl<R, W> Connection<R, W>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    /// Queues bytes that were already read from the stream together with
    /// the handshake so the engine processes them first.
    pub fn push_initial_data(&mut self, data: Vec<u8>) {
        self.read_buf.extend_from_slice(&data);
    }

    /// Capacity of the event channel the embedder should create for
    /// [`Connection::run`].
    pub fn event_queue_capacity(&self) -> usize {
        self.config.event_queue_capacity
    }

    /// Budget the consumer of [`Connection::run`] releases events with.
    pub fn inbound_budget(&self) -> InboundBudget {
        self.inbound.clone()
    }

    /// Runs the connection until it closes. Returns the final close code,
    /// reason and, for failures, the error that ended the connection.
    ///
    /// Panics inside the engine are contained and reported as an abnormal
    /// closure with an `Io` error instead of unwinding into the embedder.
    pub async fn run(self, events: mpsc::Sender<Event>) -> Completion {
        let shared = self.shared.clone();
        let completion = CatchUnwind::new(Box::pin(self.drive(&events)))
            .await
            .unwrap_or_else(|panic| {
                Completion::abnormal(ConnectionError::new(
                    ErrorKind::Io,
                    format!(
                        "internal error in the WebSocket engine: {}",
                        panic_message(&panic)
                    ),
                ))
            });
        shared
            .state
            .store(ReadyState::Closed as u8, Ordering::Release);
        shared.fragment.store(0, Ordering::Release);
        // Direct writers hold the stream open; release them with the
        // connection so the socket closes.
        if let Ok(mut direct) = shared.direct.lock() {
            *direct = None;
        }
        completion
    }
    async fn drive(mut self, events: &mpsc::Sender<Event>) -> Completion {
        let mut heartbeat = self.config.heartbeat.map(|heartbeat| {
            let mut interval = tokio::time::interval(heartbeat.interval);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            interval
        });
        loop {
            if self.shared.terminate.load(Ordering::Acquire) {
                return self.terminate_now();
            }
            // Replies the application queued while handling the last events
            // are written first; the close frame follows once the consumer
            // caught up or the hold expired.
            if self.close_hold.is_some() {
                let expired = self
                    .close_hold
                    .as_ref()
                    .is_some_and(|(_, _, deadline)| Instant::now() >= *deadline);
                if expired || !self.consumer_behind() {
                    self.release_close_hold();
                }
            }
            // The nested drivers are boxed so the per-connection state machine
            // stays small and the poll stack shallow.
            match Box::pin(self.process_buffer(events)).await {
                Step::Finish => return self.finish().await,
                Step::Continue => {}
            }
            self.refuse_after_close();
            if self.start_write() == Step::Finish {
                return self.finish().await;
            }
            match self.closing {
                Some(Closing::WaitingPeer)
                    if self
                        .close_sent_at
                        .is_some_and(|at| at + self.config.close_timeout <= Instant::now()) =>
                {
                    // The peer never completed the handshake.
                    return Completion {
                        code: CLOSE_ABNORMAL,
                        reason: Vec::new(),
                        error: None,
                    };
                }
                Some(Closing::PeerClosed | Closing::Fault)
                    if !self.has_writes() && self.close_hold.is_none() =>
                {
                    return self.finish().await;
                }
                _ => {}
            }

            let close_deadline = self.close_sent_at.map(|at| at + self.config.close_timeout);
            let write_deadline = self
                .writing
                .as_ref()
                .map(|writing| writing.started + self.config.write_timeout);
            // The idle timer only matters while the connection is open; an
            // expired deadline would otherwise fire on every poll and starve
            // the other branches.
            let idle_deadline = self
                .config
                .idle_timeout
                .filter(|_| self.closing.is_none())
                .map(|timeout| self.last_received + timeout);
            let held_bytes = self
                .pending_event
                .as_ref()
                .map(|(_, bytes)| *bytes)
                .unwrap_or(0);
            let hold_deadline = self.close_hold.as_ref().map(|(_, _, deadline)| *deadline);
            tokio::select! {
                biased;
                _ = self.shared.terminate_notify.notified() => {
                    return self.terminate_now();
                }
                _ = async {
                    match heartbeat.as_mut() {
                        Some(interval) => interval.tick().await,
                        None => std::future::pending().await,
                    }
                } => {
                    if self.on_heartbeat() {
                        return self.terminate_now();
                    }
                }
                _ = async {
                    match close_deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending().await,
                    }
                } => {
                    return Completion {
                        code: CLOSE_ABNORMAL,
                        reason: Vec::new(),
                        error: None,
                    };
                }
                _ = async {
                    match hold_deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending().await,
                    }
                } => {}
                _ = self.inbound.consumed_notified(), if self.close_hold.is_some() => {}
                _ = async {
                    match idle_deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending().await,
                    }
                } => {
                    if self.closing.is_none() {
                        self.start_closing(Closing::WaitingPeer, Some(CLOSE_GOING_AWAY), "idle timeout");
                    }
                }
                // Writes proceed only as fast as the socket accepts them,
                // which keeps the other branches (reads above all) live.
                progress = async {
                    match self.writing.as_mut() {
                        Some(writing) => {
                            let writer = self.writer.clone();
                            Self::write_batch(writer, writing).await
                        }
                        None => std::future::pending().await,
                    }
                }, if self.writing.is_some() => {
                    match progress {
                        Ok(()) => self.complete_write(),
                        Err(err) => {
                            self.fail_write(ConnectionError::io("socket error while writing", err));
                            return self.finish().await;
                        }
                    }
                }
                _ = async {
                    match write_deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending().await,
                    }
                } => {
                    self.fail_write(ConnectionError::new(
                        ErrorKind::WriteTimeout,
                        format!(
                            "write timed out after {} ms: the peer is not reading (slow client)",
                            self.config.write_timeout.as_millis()
                        ),
                    ));
                    return self.finish().await;
                }
                // A held event is retried here rather than inside the frame
                // loop, so writes and timers keep working while the
                // consumer is behind.
                permit = Self::deliver_held(self.inbound.clone(), events, held_bytes), if self.pending_event.is_some() => {
                    match permit {
                        Ok(permit) => {
                            let (event, _) = self.pending_event.take().expect("a held event");
                            permit.send(event);
                            self.emitted += 1;
                        }
                        Err(ConsumerGone) => {
                            // Nobody will ever take this event; drop it so
                            // this branch stops firing and the close frame
                            // queued by the fault can be written.
                            self.pending_event = None;
                            self.fault(ConnectionError::new(ErrorKind::Aborted, "event consumer is gone"));
                        }
                    }
                    continue;
                }
                result = Self::read_chunk(&mut self.reader, &mut self.read_buf), if self.pending_event.is_none() => {
                    match result {
                        Ok(0) => {
                            self.trim_read_buffer();
                            return self.finish().await;
                        }
                        Ok(_) => {}
                        Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                        Err(err) => {
                            return Completion::abnormal(ConnectionError::io("socket error while reading", err));
                        }
                    }
                }
                item = self.write_rx.recv(), if (self.closing != Some(Closing::PeerClosed) && self.closing != Some(Closing::Fault)) || self.close_hold.is_some() => {
                    match item {
                        Some(item) => self.enqueue(item),
                        None => {
                            // The embedder dropped the handle: what it
                            // queued is still written before the end.
                            self.start_write();
                            if let Some(writing) = self.writing.as_mut() {
                                let writer = self.writer.clone();
                                let _ = tokio::time::timeout(
                                    self.config.write_timeout,
                                    Self::write_batch(writer, writing),
                                )
                                .await;
                                self.complete_write();
                            }
                            return self.finish().await;
                        }
                    }
                }
            }
        }
    }

    fn terminate_now(&self) -> Completion {
        Completion {
            code: CLOSE_ABNORMAL,
            reason: Vec::new(),
            error: None,
        }
    }

    /// Reads the next chunk into `read_buf`, making room for a full chunk
    /// first. Consumed bytes only advance the buffer's start, so without
    /// this the writable tail would shrink after every chunk and later
    /// reads would return a few KiB at a time, which multiplies wake-ups
    /// along the whole pipeline.
    async fn read_chunk<Reader: AsyncRead + Unpin>(
        reader: &mut Reader,
        read_buf: &mut BytesMut,
    ) -> io::Result<usize> {
        if read_buf.chunk_mut().len() < READ_CHUNK {
            if read_buf.len() <= READ_CHUNK / 2 {
                // A small incomplete frame: move it to a fresh buffer of
                // the standard size instead of growing around it.
                let mut fresh = BytesMut::with_capacity(READ_CHUNK);
                let old = std::mem::take(read_buf);
                fresh.extend_from_slice(&old);
                *read_buf = fresh;
            } else {
                read_buf.reserve(READ_CHUNK);
            }
        }
        reader.read_buf(read_buf).await
    }

    /// Waits for budget and channel room for a held event.
    async fn deliver_held(
        inbound: InboundBudget,
        events: &mpsc::Sender<Event>,
        bytes: usize,
    ) -> Result<mpsc::OwnedPermit<Event>, ConsumerGone> {
        inbound.reserve(bytes).await?;
        events
            .clone()
            .reserve_owned()
            .await
            .map_err(|_| ConsumerGone)
    }

    /// Queues an event for the consumer. When neither the byte budget nor
    /// the channel has room the event is held and `drive` retries it later.
    fn emit(&mut self, event: Event, events: &mpsc::Sender<Event>) -> Result<(), ConsumerGone> {
        debug_assert!(self.pending_event.is_none(), "only one event can be held");
        let bytes = event.payload_len();
        if !self.inbound.try_reserve(bytes) {
            self.pending_event = Some((event, bytes));
            return Ok(());
        }
        match events.try_send(event) {
            Ok(()) => {
                self.emitted += 1;
                Ok(())
            }
            Err(mpsc::error::TrySendError::Full(event)) => {
                self.pending_event = Some((event, bytes));
                Ok(())
            }
            Err(mpsc::error::TrySendError::Closed(_)) => Err(ConsumerGone),
        }
    }

    /// Whether the consumer has not handled every event emitted so far.
    fn consumer_behind(&self) -> bool {
        self.inbound.consumed() < self.emitted
    }

    /// Starts closing because of a protocol error or the peer's close
    /// frame. The close frame waits until the consumer handled the events
    /// emitted so far, so that replies the application sends from those
    /// handlers are written before the close frame, as `ws` guarantees by
    /// processing frames on the JavaScript thread. The wait is capped.
    fn begin_close(&mut self, closing: Closing, code: Option<u16>, reason: &str) {
        if self.closing.is_some() {
            return;
        }
        // Replies the application queued before this moment go ahead of the
        // close frame. They are drained first, while writes are still
        // accepted, because the consumer may already have handled the
        // events that precede the error in the input.
        self.drain_write_rx();
        self.set_closing(closing);
        let reason: String = reason.chars().take(MAX_CLOSE_REASON).collect();
        if self.consumer_behind() {
            self.close_hold = Some((code, reason, Instant::now() + CLOSE_HOLD_MAX));
        } else {
            self.push_internal(Outbound::Close { code, reason });
        }
    }

    /// Ends a pending hold: the consumer caught up or the deadline passed.
    /// Replies already queued by the application are moved ahead of the
    /// close frame.
    fn release_close_hold(&mut self) {
        if self.close_hold.is_some() {
            // Drain while the hold is still active: `enqueue` accepts
            // application writes only during the hold.
            self.drain_write_rx();
            let (code, reason, _) = self.close_hold.take().expect("checked above");
            self.push_internal(Outbound::Close { code, reason });
        }
    }

    /// Moves queued API writes into the pending frames.
    fn drain_write_rx(&mut self) {
        while self.pending.len() < MAX_BATCH_ITEMS {
            match self.write_rx.try_recv() {
                Ok(item) => self.enqueue(item),
                Err(_) => break,
            }
        }
    }

    /// Handles an empty write channel: the embedder dropped the handle.
    fn has_writes(&self) -> bool {
        self.writing.is_some() || !self.pending.is_empty() || !self.write_rx.is_empty()
    }

    fn refuse_after_close(&mut self) {
        if matches!(
            self.closing,
            Some(Closing::PeerClosed) | Some(Closing::Fault)
        ) && self.close_hold.is_none()
        {
            while let Ok(item) = self.write_rx.try_recv() {
                self.shared
                    .queued_bytes
                    .fetch_sub(item.accounted() as u64, Ordering::AcqRel);
                let mut item = item;
                for callback in item.callbacks() {
                    let _ = callback.send(Err(SendError::Closed));
                }
            }
        }
    }

    /// Queues a frame generated by the engine. These frames are never
    /// accounted against the write buffer limit.
    fn push_internal(&mut self, item: Outbound) {
        self.shared.internal_pending.fetch_add(1, Ordering::AcqRel);
        self.pending.push_back((item, false));
    }

    /// Records why the connection is closing. Direct writes check the flag
    /// under the stream lock before they add data to the wire.
    fn set_closing(&mut self, closing: Closing) {
        self.closing = Some(closing);
        self.shared.closing.store(true, Ordering::Release);
    }

    /// Queues a frame submitted through the API, which reserved its size.
    fn enqueue(&mut self, mut item: Outbound) {
        if let Outbound::Close { code, reason } = item {
            if self.closing.is_none() {
                self.set_closing(Closing::WaitingPeer);
                self.pending
                    .push_back((Outbound::Close { code, reason }, false));
            }
            return;
        }
        if self.closing.is_some() && self.close_hold.is_none() {
            for callback in item.callbacks() {
                let _ = callback.send(Err(SendError::Closed));
            }
            return;
        }
        self.pending.push_back((item, true));
    }

    fn on_heartbeat(&mut self) -> bool {
        let now = Instant::now();
        if self.close_sent_at.is_some() {
            return false;
        }
        if let Some(last_ping) = self.last_ping_sent {
            if self.last_received < last_ping {
                return true;
            }
        }
        self.push_internal(Outbound::Ping {
            payload: Bytes::from_static(b"sws-hb"),
            done: None,
        });
        self.last_ping_sent = Some(now);
        false
    }

    fn start_closing(&mut self, closing: Closing, code: Option<u16>, reason: &str) {
        self.begin_close(closing, code, reason);
    }

    fn fault(&mut self, err: ConnectionError) -> Step {
        let code = err.kind.close_code();
        let message = err.message.clone();
        self.fault = Some(err);
        self.start_closing(Closing::Fault, Some(code), &message);
        Step::Continue
    }

    /// Moves the queued frames into the batch being written. The bytes go
    /// to the socket in steps from the `drive` loop (see [`Self::write_batch`]),
    /// so the engine never waits on a write and keeps reading.
    fn start_write(&mut self) -> Step {
        self.drain_write_rx();
        if self.writing.is_some() || self.pending.is_empty() {
            return Step::Continue;
        }
        let internal = self
            .pending
            .iter()
            .filter(|(_, reserved)| !reserved)
            .count() as u64;
        let auto_pongs = self
            .pending
            .iter()
            .filter(|(item, reserved)| !reserved && matches!(item, Outbound::Pong { .. }))
            .count();
        self.pending_auto_pongs = self.pending_auto_pongs.saturating_sub(auto_pongs);
        let batch: Vec<(Outbound, bool)> = std::mem::take(&mut self.pending).into();
        let mut buffers: Vec<Bytes> = Vec::with_capacity(batch.len() * 2);
        let mut callbacks: Vec<SendCallback> = Vec::new();
        let mut accounted = 0usize;
        if let Err(err) = self.build_batch(batch, &mut buffers, &mut callbacks, &mut accounted) {
            for callback in callbacks {
                let _ = callback.send(Err(SendError::Closed));
            }
            self.fault = Some(err);
            self.set_closing(Closing::Fault);
            self.pending.clear();
            self.shared
                .internal_pending
                .fetch_sub(internal, Ordering::AcqRel);
            return Step::Finish;
        }
        self.writing = Some(Writing {
            buffers,
            callbacks,
            accounted,
            internal,
            started: Instant::now(),
        });
        Step::Continue
    }

    /// The batch on its way to the socket reached it completely: its
    /// callbacks run and its reservations are released.
    fn complete_write(&mut self) {
        let Some(done) = self.writing.take() else {
            return;
        };
        self.shared
            .internal_pending
            .fetch_sub(done.internal, Ordering::AcqRel);
        self.shared
            .queued_bytes
            .fetch_sub(done.accounted as u64, Ordering::AcqRel);
        for callback in done.callbacks {
            let _ = callback.send(Ok(()));
        }
    }

    /// Ends the connection because the batch being written could not be
    /// written (socket error or write timeout).
    fn fail_write(&mut self, err: ConnectionError) {
        if let Some(failed) = self.writing.take() {
            self.shared
                .internal_pending
                .fetch_sub(failed.internal, Ordering::AcqRel);
            self.shared
                .queued_bytes
                .fetch_sub(failed.accounted as u64, Ordering::AcqRel);
            for callback in failed.callbacks {
                let _ = callback.send(Err(SendError::Closed));
            }
        }
        self.refuse_pending();
        self.fault = Some(err);
        self.set_closing(Closing::Fault);
    }

    /// Fails and drops everything still queued for the socket.
    fn refuse_pending(&mut self) {
        for (mut item, reserved) in std::mem::take(&mut self.pending) {
            if reserved {
                self.shared
                    .queued_bytes
                    .fetch_sub(item.accounted() as u64, Ordering::AcqRel);
            }
            for callback in item.callbacks() {
                let _ = callback.send(Err(SendError::Closed));
            }
        }
    }

    /// Writes as much of `writing` as the socket accepts right now and
    /// returns once all of it is on the socket. Pending means the socket
    /// is full; the caller's waker is registered with the socket.
    async fn write_batch<Stream: AsyncWrite + Unpin>(
        writer: Arc<tokio::sync::Mutex<Stream>>,
        writing: &mut Writing,
    ) -> io::Result<()> {
        let mut stream = writer.lock_owned().await;
        std::future::poll_fn(move |cx| loop {
            let slices: Vec<IoSlice<'_>> = writing
                .buffers
                .iter()
                .filter(|buffer| !buffer.is_empty())
                .map(|buffer| IoSlice::new(&buffer[..]))
                .collect();
            if slices.is_empty() {
                return Poll::Ready(Ok(()));
            }
            match Pin::new(&mut *stream).poll_write_vectored(cx, &slices) {
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "write_vectored returned zero",
                    )))
                }
                Poll::Ready(Ok(n)) => {
                    let mut remaining = n;
                    for buffer in writing.buffers.iter_mut() {
                        let take = remaining.min(buffer.len());
                        buffer.advance(take);
                        remaining -= take;
                        if remaining == 0 {
                            break;
                        }
                    }
                }
                Poll::Ready(Err(err)) if err.kind() == io::ErrorKind::Interrupted => {}
                Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                Poll::Pending => return Poll::Pending,
            }
        })
        .await
    }

    /// Encodes a batch of queued frames into the vectored write buffers.
    fn build_batch(
        &mut self,
        batch: Vec<(Outbound, bool)>,
        buffers: &mut Vec<Bytes>,
        callbacks: &mut Vec<SendCallback>,
        accounted: &mut usize,
    ) -> Result<(), ConnectionError> {
        for (mut item, reserved) in batch {
            if reserved {
                *accounted += item.accounted();
            }
            callbacks.extend(item.callbacks());
            if let Outbound::Raw { data, .. } = &item {
                buffers.push(data.clone());
                continue;
            }
            let Some(mut frame) = frame_desc(&item) else {
                continue;
            };
            if frame.opcode == Opcode::Close {
                self.close_sent_at = Some(Instant::now());
            }
            let mut rsv1 = false;
            let compress = matches!(
                &item,
                Outbound::Data {
                    compress: None | Some(true),
                    ..
                }
            ) && frame.opcode.is_data()
                && frame.fin;
            if compress {
                {
                    if let Some(deflate) = self.config.deflate.as_deref_mut() {
                        if deflate.should_compress(frame.payload.len()) {
                            // Compressing feeds the payload into the LZ77
                            // sliding window, so the result has to be sent
                            // even when it is not smaller: the peer's
                            // decompressor must see the same history.
                            // Messages below the threshold never reach the
                            // compressor and therefore may be sent
                            // uncompressed.
                            match deflate.compress(&frame.payload) {
                                Ok(compressed) => {
                                    frame.payload = Bytes::from(compressed);
                                    rsv1 = true;
                                }
                                Err(_) => {
                                    return Err(ConnectionError::new(
                                        ErrorKind::Io,
                                        "compressing a message failed",
                                    ));
                                }
                            }
                        }
                    }
                }
            }
            if self.role == Role::Server {
                // Server frames are written straight from the caller's
                // buffer: header and payload are separate vectored buffers.
                let mut header = BytesMut::with_capacity(MAX_HEADER_LEN);
                push_header(
                    &mut header,
                    self.role,
                    frame.opcode,
                    frame.fin,
                    rsv1,
                    frame.payload.len(),
                );
                buffers.push(header.freeze());
                if !frame.payload.is_empty() {
                    buffers.push(frame.payload);
                }
            } else {
                // Client frames are masked, so header and payload are
                // encoded into one buffer; the payload may be the compressed
                // one, hence `frame` rather than `item`.
                let mut wire = BytesMut::with_capacity(MAX_HEADER_LEN + frame.payload.len());
                let key = push_header(
                    &mut wire,
                    self.role,
                    frame.opcode,
                    frame.fin,
                    rsv1,
                    frame.payload.len(),
                );
                push_payload(&mut wire, &frame.payload, key);
                buffers.push(wire.freeze());
            }
        }
        Ok(())
    }

    async fn finish(mut self) -> Completion {
        let completion = self.completion();
        if completion.error.is_none() {
            // A clean end: let a batch still on its way to the socket finish
            // (bounded by the write timeout) before the shutdown.
            if let Some(writing) = self.writing.as_mut() {
                let writer = self.writer.clone();
                let _ = tokio::time::timeout(
                    self.config.write_timeout,
                    Self::write_batch(writer, writing),
                )
                .await;
                self.complete_write();
            }
        }
        let writer = self.writer.clone();
        let _ = writer.lock().await.shutdown().await;
        // Give the peer a moment to close its side so both ends observe a
        // clean shutdown, but never wait indefinitely.
        let deadline = Instant::now() + LINGER_AFTER_CLOSE;
        let mut discard = vec![0u8; 4096];
        loop {
            tokio::select! {
                _ = tokio::time::sleep_until(deadline) => break,
                result = self.reader.read(&mut discard) => match result {
                    Ok(0) | Err(_) => break,
                    Ok(_) => continue,
                }
            }
        }
        completion
    }

    fn completion(&self) -> Completion {
        match (&self.peer_close, &self.fault) {
            (Some((code, reason)), None) => Completion {
                code: *code,
                reason: reason.clone(),
                error: None,
            },
            (_, Some(err)) => Completion::abnormal(ConnectionError {
                kind: err.kind,
                message: err.message.clone(),
                source: None,
            }),
            (None, None) => Completion {
                code: CLOSE_ABNORMAL,
                reason: Vec::new(),
                error: None,
            },
        }
    }

    fn trim_read_buffer(&mut self) {
        if self.read_buf.is_empty() && self.read_buf.capacity() > READ_BUFFER_KEEP_MAX {
            self.read_buf = BytesMut::with_capacity(READ_BUFFER_INITIAL);
        }
    }

    // -----------------------------------------------------------------------
    // Receiving
    // -----------------------------------------------------------------------

    /// Decodes every complete frame in the read buffer.
    async fn process_buffer(&mut self, events: &mpsc::Sender<Event>) -> Step {
        loop {
            if self.pending_event.is_some() {
                // Events reach the consumer in order: nothing is decoded
                // until the held one is on its way.
                break;
            }
            let header = match self.decoder.decode(&self.read_buf) {
                Ok(Some((header, header_len))) => (header, header_len),
                Ok(None) => break,
                Err(sws_codec::FrameError::TooLarge(_, _)) => {
                    self.fault(ConnectionError::new(
                        ErrorKind::MessageTooBig,
                        "Max payload size exceeded",
                    ));
                    self.read_buf.clear();
                    break;
                }
                Err(sws_codec::FrameError::Protocol(reason)) => {
                    self.fault(ConnectionError::new(
                        ErrorKind::Protocol,
                        format!("Invalid WebSocket frame: {reason}"),
                    ));
                    self.read_buf.clear();
                    break;
                }
            };
            let (header, header_len) = header;
            let total = header_len.saturating_add(header.payload_len as usize);
            if self.read_buf.len() < total {
                break;
            }
            let mut frame = self.read_buf.split_to(total);
            frame.advance(header_len);
            if let Some(key) = header.mask {
                apply_mask(&mut frame, key);
            }
            self.last_received = Instant::now();
            let is_ping = header.opcode == Opcode::Ping;
            match self.handle_frame(header, &frame, events) {
                Step::Continue => {}
                Step::Finish => return Step::Finish,
            }
            if is_ping {
                // Answer pings right away instead of after the remaining
                // frames of this read have been processed (Autobahn strictness).
                if self.start_write() == Step::Finish {
                    return Step::Finish;
                }
            }
            if matches!(
                self.closing,
                Some(Closing::PeerClosed) | Some(Closing::Fault)
            ) {
                // Nothing that arrives after the handshake matters.
                self.read_buf.clear();
                break;
            }
        }
        self.trim_read_buffer();
        Step::Continue
    }

    fn handle_frame(
        &mut self,
        header: FrameHeader,
        payload: &[u8],
        events: &mpsc::Sender<Event>,
    ) -> Step {
        if matches!(
            self.closing,
            Some(Closing::PeerClosed) | Some(Closing::Fault)
        ) {
            return Step::Continue;
        }
        // Masking requirements (RFC 6455 section 5.1).
        let masked = header.mask.is_some();
        let mask_ok = match self.role {
            Role::Server => masked,
            Role::Client => !masked,
        };
        if !mask_ok {
            return self.fault(ConnectionError::new(
                ErrorKind::InvalidMask,
                if masked {
                    "Invalid WebSocket frame: a client must not send masked frames"
                } else {
                    "Invalid WebSocket frame: a server must mask its frames"
                },
            ));
        }
        if header.rsv2 || header.rsv3 {
            return self.fault(ConnectionError::new(
                ErrorKind::InvalidRsvBits,
                "Invalid WebSocket frame: RSV2 and RSV3 must be unset",
            ));
        }
        let compression_allowed = self.config.deflate.is_some() && header.opcode.is_data();
        if header.rsv1 && !compression_allowed {
            return self.fault(ConnectionError::new(
                ErrorKind::InvalidRsvBits,
                "Invalid WebSocket frame: RSV1 must be unset",
            ));
        }
        self.last_received = Instant::now();

        match header.opcode {
            Opcode::Ping => {
                // Writes the application queued before this ping arrived go
                // first, so frames leave in the order they were requested,
                // like `ws` (whose sender is a single FIFO queue).
                self.drain_write_rx();
                // Answer pings even while a fragmented message is in
                // progress, unless the application opted out or the peer
                // sends pings faster than they can be answered.
                if self.config.auto_pong
                    && self.pending_auto_pongs < self.config.max_pending_auto_pongs
                {
                    self.push_internal(Outbound::Pong {
                        payload: Bytes::copy_from_slice(payload),
                        done: None,
                    });
                    self.pending_auto_pongs += 1;
                }
                if self
                    .emit(Event::Ping(Bytes::copy_from_slice(payload)), events)
                    .is_err()
                {
                    return self.fault(ConnectionError::new(
                        ErrorKind::Aborted,
                        "event consumer is gone",
                    ));
                }
                return Step::Continue;
            }
            Opcode::Pong => {
                if self
                    .emit(Event::Pong(Bytes::copy_from_slice(payload)), events)
                    .is_err()
                {
                    return self.fault(ConnectionError::new(
                        ErrorKind::Aborted,
                        "event consumer is gone",
                    ));
                }
                return Step::Continue;
            }
            Opcode::Close => return self.handle_close(payload),
            Opcode::Text | Opcode::Binary => {
                if self.assembler.active() {
                    return self.fault(ConnectionError::new(
                        ErrorKind::Protocol,
                        "Invalid WebSocket frame: a new data frame arrived while a fragmented message was in progress",
                    ));
                }
                self.assembler.opcode = Some(header.opcode);
                self.assembler.compressed = header.rsv1;
                self.assembler.count = 0;
            }
            Opcode::Continuation => {
                if !self.assembler.active() {
                    return self.fault(ConnectionError::new(
                        ErrorKind::Protocol,
                        "Invalid WebSocket frame: continuation frame without a started message",
                    ));
                }
            }
        }
        self.assembler.count += 1;
        if self.assembler.count > self.config.max_fragments {
            return self.fault(ConnectionError::new(
                ErrorKind::MessageTooBig,
                format!(
                    "Too many fragments in a message (limit {})",
                    self.config.max_fragments
                ),
            ));
        }
        let limit = self.config.max_payload;
        if self.assembler.fragments.len().saturating_add(payload.len()) > limit {
            return self.fault(ConnectionError::new(
                ErrorKind::MessageTooBig,
                "Max payload size exceeded",
            ));
        }
        if self.assembler.compressed {
            self.assembler.fragments.extend_from_slice(payload);
        } else if self.assembler.opcode == Some(Opcode::Text) && !self.config.skip_utf8_validation {
            match self.assembler.utf8.feed(payload) {
                Ok(()) => self.assembler.fragments.extend_from_slice(payload),
                Err(_) => {
                    self.assembler.reset();
                    return self.fault(ConnectionError::new(
                        ErrorKind::InvalidUtf8,
                        "Invalid WebSocket frame: invalid UTF-8 sequence",
                    ));
                }
            }
        } else {
            self.assembler.fragments.extend_from_slice(payload);
        }

        if !header.fin {
            return Step::Continue;
        }
        // The message is complete.
        let opcode = self.assembler.opcode.take().unwrap_or(Opcode::Binary);
        let compressed = self.assembler.compressed;
        let mut data: Vec<u8> = std::mem::take(&mut self.assembler.fragments).into();
        if compressed {
            let result = self
                .config
                .deflate
                .as_deref_mut()
                .expect("compressed frame accepted without a deflate context")
                .decompress(&data, limit);
            match result {
                Ok(decompressed) => data = decompressed,
                Err(DecompressError::TooLarge { .. }) => {
                    self.assembler.reset();
                    return self.fault(ConnectionError::new(
                        ErrorKind::MessageTooBig,
                        "Max payload size exceeded after decompression",
                    ));
                }
                Err(DecompressError::Corrupt) => {
                    self.assembler.reset();
                    return self.fault(ConnectionError::new(
                        ErrorKind::Decompress,
                        "Invalid WebSocket frame: decompression failed",
                    ));
                }
            }
        }
        let binary = opcode == Opcode::Binary;
        if !binary && !self.config.skip_utf8_validation {
            let valid = if compressed {
                std::str::from_utf8(&data).is_ok()
            } else {
                self.assembler.utf8.finish().is_ok()
            };
            self.assembler.utf8.reset();
            if !valid {
                self.assembler.reset();
                return self.fault(ConnectionError::new(
                    ErrorKind::InvalidUtf8,
                    "Invalid WebSocket frame: invalid UTF-8 sequence",
                ));
            }
        }
        self.assembler.reset();
        if self
            .emit(Event::Message(Message { data, binary }), events)
            .is_err()
        {
            return self.fault(ConnectionError::new(
                ErrorKind::Aborted,
                "event consumer is gone",
            ));
        }
        Step::Continue
    }

    fn handle_close(&mut self, payload: &[u8]) -> Step {
        match parse_close_payload(payload) {
            Ok(parsed) => {
                let (code, reason) = match parsed {
                    Some((code, reason)) => (code, reason.to_vec()),
                    None => (CLOSE_NO_STATUS, Vec::new()),
                };
                self.peer_close = Some((code, reason.clone()));
                if self.closing.is_none() {
                    // Echo the close frame with the received code and reason,
                    // like `ws`.
                    let echo = parsed.map(|(code, _)| code);
                    let echo_reason = String::from_utf8_lossy(&reason).to_string();
                    self.begin_close(Closing::PeerClosed, echo, &echo_reason);
                } else {
                    self.set_closing(Closing::PeerClosed);
                }
            }
            Err(err) => {
                let message = match err {
                    sws_codec::ClosePayloadError::InvalidLength => {
                        "Invalid WebSocket frame: close frame payload of 1 byte".to_owned()
                    }
                    sws_codec::ClosePayloadError::InvalidCode(code) => {
                        format!("Invalid WebSocket frame: invalid close code {code}")
                    }
                    sws_codec::ClosePayloadError::InvalidReason => {
                        "Invalid WebSocket frame: close reason is not valid UTF-8".to_owned()
                    }
                };
                return self.fault(ConnectionError::new(ErrorKind::Protocol, message));
            }
        }
        Step::Continue
    }
}

impl Completion {
    fn abnormal(error: ConnectionError) -> Self {
        Completion {
            code: CLOSE_ABNORMAL,
            reason: Vec::new(),
            error: Some(error),
        }
    }
}

/// Future wrapper that converts a panic inside the engine into a normal
/// result so it can be reported as a connection failure.
struct CatchUnwind<F> {
    inner: Pin<Box<F>>,
}

impl<F> CatchUnwind<F> {
    fn new(future: F) -> Self {
        CatchUnwind {
            inner: Box::pin(future),
        }
    }
}

impl<F: Future> Future for CatchUnwind<F> {
    type Output = Result<F::Output, Box<dyn std::any::Any + Send>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // `Pin<Box<F>>` is `Unpin`, so the wrapper is too and can be
        // re-polled through a mutable reference.
        let inner = &mut self.get_mut().inner;
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| inner.as_mut().poll(cx))) {
            Ok(poll) => poll.map(Ok),
            Err(panic) => Poll::Ready(Err(panic)),
        }
    }
}

fn panic_message(panic: &Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = panic.downcast_ref::<&str>() {
        (*s).to_owned()
    } else if let Some(s) = panic.downcast_ref::<String>() {
        s.clone()
    } else {
        "panic".to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sws_codec::HeaderDecoder;
    use tokio::io::DuplexStream;
    use tokio::task::JoinHandle;

    fn frame(
        opcode: Opcode,
        fin: bool,
        payload: &[u8],
        mask: Option<[u8; 4]>,
        rsv1: bool,
    ) -> Vec<u8> {
        let mut out = Vec::new();
        let mut header = BytesMut::new();
        sws_codec::write_header(&mut header, fin, rsv1, opcode, mask, payload.len());
        out.extend_from_slice(&header);
        let mut body = payload.to_vec();
        if let Some(key) = mask {
            apply_mask(&mut body, key);
        }
        out.extend_from_slice(&body);
        out
    }

    struct Harness {
        peer: DuplexStream,
        peer_buf: BytesMut,
        events: mpsc::Receiver<Event>,
        budget: InboundBudget,
        handle: ConnectionHandle,
        done: JoinHandle<Completion>,
        role: Role,
    }

    async fn harness(role: Role, config: ConnectionConfig) -> Harness {
        let (ours, peer) = tokio::io::duplex(1 << 20);
        let (read, write) = tokio::io::split(ours);
        let (connection, handle) = connect(read, write, role, config);
        let budget = connection.inbound_budget();
        let (tx, rx) = mpsc::channel(64);
        let done = tokio::spawn(connection.run(tx));
        Harness {
            peer,
            peer_buf: BytesMut::new(),
            events: rx,
            budget,
            handle,
            done,
            role,
        }
    }

    impl Harness {
        /// Frames this harness's peer must send: clients mask, servers don't.
        fn send(&mut self, opcode: Opcode, fin: bool, payload: &[u8]) -> Option<[u8; 4]> {
            let _ = (opcode, fin, payload);
            match self.role {
                Role::Server => Some([1, 2, 3, 4]),
                Role::Client => None,
            }
        }

        async fn write(&mut self, bytes: &[u8]) {
            self.peer.write_all(bytes).await.unwrap();
        }

        /// Receives the next event and immediately releases its budget, as
        /// a consumer that does not keep the payload would.
        async fn next_event(&mut self) -> Event {
            let event = tokio::time::timeout(Duration::from_secs(5), self.events.recv())
                .await
                .expect("event timeout")
                .expect("event channel closed");
            self.budget.release(event.payload_len());
            event
        }

        async fn next_message(&mut self) -> (Vec<u8>, bool) {
            match self.next_event().await {
                Event::Message(Message { data, binary }) => (data, binary),
                other => panic!("expected message, got {other:?}"),
            }
        }

        /// Reads one frame from the connection under test.
        async fn read_frame(&mut self) -> (FrameHeader, Vec<u8>) {
            let decoder = HeaderDecoder::new(1 << 24);
            loop {
                if let Some((header, header_len)) = decoder.decode(&self.peer_buf).unwrap() {
                    let total = header_len + header.payload_len as usize;
                    if self.peer_buf.len() >= total {
                        let mut frame = self.peer_buf.split_to(total);
                        frame.advance(header_len);
                        let mut payload = frame.to_vec();
                        if let Some(key) = header.mask {
                            apply_mask(&mut payload, key);
                        }
                        return (header, payload);
                    }
                }
                let mut chunk = [0u8; 4096];
                let n = tokio::time::timeout(Duration::from_secs(5), self.peer.read(&mut chunk))
                    .await
                    .expect("frame timeout")
                    .unwrap();
                assert!(n > 0, "connection closed before a frame arrived");
                self.peer_buf.extend_from_slice(&chunk[..n]);
            }
        }

        async fn completion(self) -> Completion {
            let completion = tokio::time::timeout(Duration::from_secs(5), self.done)
                .await
                .expect("completion timeout")
                .unwrap();
            assert!(matches!(self.handle.ready_state(), ReadyState::Closed));
            completion
        }
    }

    #[tokio::test]
    async fn delivers_text_binary_and_fragmented_messages() {
        let mut h = harness(Role::Server, ConnectionConfig::default()).await;
        let key = h.send(Opcode::Text, true, b"hello").unwrap();
        h.write(&frame(Opcode::Text, true, b"hello", Some(key), false))
            .await;
        assert_eq!(h.next_message().await, (b"hello".to_vec(), false));

        h.write(&frame(
            Opcode::Binary,
            true,
            &[0, 1, 2, 255],
            Some(key),
            false,
        ))
        .await;
        assert_eq!(h.next_message().await, (vec![0, 1, 2, 255], true));

        // Fragmented text with a ping in the middle.
        h.write(&frame(Opcode::Text, false, b"h\xc3", Some(key), false))
            .await;
        h.write(&frame(Opcode::Ping, true, b"ping!", Some(key), false))
            .await;
        assert!(matches!(h.next_event().await, Event::Ping(data) if &data[..] == b"ping!"));
        let (pong, payload) = h.read_frame().await;
        assert_eq!(pong.opcode, Opcode::Pong);
        assert_eq!(payload, b"ping!");
        h.write(&frame(
            Opcode::Continuation,
            false,
            b"\xa9llo ",
            Some(key),
            false,
        ))
        .await;
        h.write(&frame(
            Opcode::Continuation,
            true,
            b"world",
            Some(key),
            false,
        ))
        .await;
        assert_eq!(
            h.next_message().await,
            ("héllo world".as_bytes().to_vec(), false)
        );

        // Fragmented binary.
        h.write(&frame(Opcode::Binary, false, b"ab", Some(key), false))
            .await;
        h.write(&frame(Opcode::Continuation, true, b"cd", Some(key), false))
            .await;
        assert_eq!(h.next_message().await, (b"abcd".to_vec(), true));

        // Pong frames are surfaced.
        h.write(&frame(Opcode::Pong, true, b"po", Some(key), false))
            .await;
        assert!(matches!(h.next_event().await, Event::Pong(_)));
        h.handle.terminate();
        let completion = h.completion().await;
        assert_eq!(completion.code, 1006);
        assert!(completion.error.is_none());
    }

    #[tokio::test]
    async fn sends_masked_frames_as_client_and_unmasked_as_server() {
        let mut h = harness(Role::Client, ConnectionConfig::default()).await;
        h.handle
            .send(Bytes::from_static(b"hi"), false, true, None, None)
            .unwrap();
        let (header, payload) = h.read_frame().await;
        assert_eq!(header.opcode, Opcode::Text);
        assert!(header.fin);
        assert!(header.mask.is_some(), "client frames must be masked");
        assert_eq!(payload, b"hi");

        h.handle.ping(Bytes::from_static(b"p"), None).unwrap();
        let (header, payload) = h.read_frame().await;
        assert_eq!(header.opcode, Opcode::Ping);
        assert_eq!(payload, b"p");

        // Fragmented send: first frame carries the type, the rest continue.
        h.handle
            .send(Bytes::from_static(b"a"), false, false, None, None)
            .unwrap();
        h.handle
            .send(Bytes::from_static(b"b"), false, false, None, None)
            .unwrap();
        h.handle
            .send(Bytes::from_static(b"c"), false, true, None, None)
            .unwrap();
        let (h1, p1) = h.read_frame().await;
        let (h2, p2) = h.read_frame().await;
        let (h3, p3) = h.read_frame().await;
        assert_eq!(
            (h1.opcode, h1.fin, p1),
            (Opcode::Text, false, b"a".to_vec())
        );
        assert_eq!(
            (h2.opcode, h2.fin, p2),
            (Opcode::Continuation, false, b"b".to_vec())
        );
        assert_eq!(
            (h3.opcode, h3.fin, p3),
            (Opcode::Continuation, true, b"c".to_vec())
        );
        // A fragmented text message cannot be continued with a binary frame,
        // and the type of the final frame is irrelevant (it continues the message).
        h.handle
            .send(Bytes::from_static(b"t"), false, false, None, None)
            .unwrap();
        assert_eq!(
            h.handle
                .send(Bytes::from_static(b"x"), true, false, None, None),
            Err(SendError::Closed)
        );
        h.handle
            .send(Bytes::from_static(b"x"), true, true, None, None)
            .unwrap();
        let (h4, p4) = h.read_frame().await;
        let (h5, p5) = h.read_frame().await;
        assert_eq!(
            (h4.opcode, h4.fin, p4),
            (Opcode::Text, false, b"t".to_vec())
        );
        assert_eq!(
            (h5.opcode, h5.fin, p5),
            (Opcode::Continuation, true, b"x".to_vec())
        );

        // The callback fires once the data has been written.
        let (tx, rx) = oneshot::channel();
        h.handle
            .send(Bytes::from_static(b"done"), true, true, None, Some(tx))
            .unwrap();
        assert_eq!(rx.await.unwrap(), Ok(()));
        let (_, payload) = h.read_frame().await;
        assert_eq!(payload, b"done");
        h.handle.terminate();
        h.completion().await;
    }

    #[tokio::test]
    async fn completes_close_handshake_when_peer_closes_first() {
        let mut h = harness(Role::Server, ConnectionConfig::default()).await;
        let key = h.send(Opcode::Close, true, b"").unwrap();
        h.write(&frame(
            Opcode::Close,
            true,
            &[0x03, 0xE8, b'b', b'y', b'e'],
            Some(key),
            false,
        ))
        .await;
        let (header, payload) = h.read_frame().await;
        assert_eq!(header.opcode, Opcode::Close);
        assert_eq!(
            payload,
            [0x03, 0xE8, b'b', b'y', b'e'],
            "the received code and reason are echoed like ws"
        );
        let completion = h.completion().await;
        assert_eq!(completion.code, 1000);
        assert_eq!(completion.reason, b"bye");
        assert!(completion.error.is_none());

        // A close frame without a payload is reported as 1005 and echoed empty.
        let mut h = harness(Role::Server, ConnectionConfig::default()).await;
        h.write(&frame(Opcode::Close, true, b"", Some([9; 4]), false))
            .await;
        let (_, payload) = h.read_frame().await;
        assert!(payload.is_empty());
        assert_eq!(h.completion().await.code, 1005);
    }

    #[tokio::test]
    async fn initiates_close_from_api_and_waits_for_peer() {
        let mut h = harness(Role::Client, ConnectionConfig::default()).await;
        h.handle.close(Some(1001), "going away".to_owned());
        assert_eq!(h.handle.ready_state(), ReadyState::Closing);
        assert!(h
            .handle
            .send(Bytes::new(), true, false, None, None)
            .is_err());
        let (header, payload) = h.read_frame().await;
        assert_eq!(header.opcode, Opcode::Close);
        assert_eq!(&payload[..2], &[0x03, 0xE9]);
        assert_eq!(&payload[2..], b"going away");
        // Messages arriving before the peer's close frame are still delivered.
        h.write(&frame(Opcode::Text, true, b"late", None, false))
            .await;
        assert_eq!(h.next_message().await, (b"late".to_vec(), false));
        h.write(&frame(Opcode::Close, true, &[0x03, 0xE8], None, false))
            .await;
        let completion = h.completion().await;
        assert_eq!(completion.code, 1000);
        assert!(completion.error.is_none());
    }

    #[tokio::test]
    async fn close_handshake_times_out() {
        let config = ConnectionConfig {
            close_timeout: Duration::from_millis(50),
            ..ConnectionConfig::default()
        };
        let mut h = harness(Role::Server, config).await;
        h.handle.close(Some(1000), String::new());
        let _ = h.read_frame().await;
        let completion = h.completion().await;
        assert_eq!(completion.code, 1006);
        assert!(completion.error.is_none());
    }

    #[tokio::test]
    async fn reports_protocol_faults_with_close_codes() {
        let key = [7; 4];
        let cases: Vec<(Vec<u8>, u16, ErrorKind)> = vec![
            (
                frame(Opcode::Text, true, b"\xff\xfe", Some(key), false),
                1007,
                ErrorKind::InvalidUtf8,
            ),
            (
                frame(Opcode::Continuation, true, b"x", Some(key), false),
                1002,
                ErrorKind::Protocol,
            ),
            (
                frame(Opcode::Close, true, &[0x03], Some(key), false),
                1002,
                ErrorKind::Protocol,
            ),
            (
                frame(Opcode::Close, true, &[0x03, 0xEC], Some(key), false),
                1002,
                ErrorKind::Protocol,
            ), // 1004 reserved
            (
                frame(Opcode::Text, true, b"x", Some(key), true),
                1002,
                ErrorKind::InvalidRsvBits,
            ), // rsv1 without extension
            (
                frame(Opcode::Text, true, b"x", None, false),
                1002,
                ErrorKind::InvalidMask,
            ), // unmasked client frame
        ];
        for (bytes, expected_code, kind) in cases {
            let mut h = harness(Role::Server, ConnectionConfig::default()).await;
            h.write(&bytes).await;
            let (header, payload) = h.read_frame().await;
            assert_eq!(header.opcode, Opcode::Close, "{bytes:02x?}");
            assert_eq!(&payload[..2], &expected_code.to_be_bytes(), "{bytes:02x?}");
            let completion = h.completion().await;
            assert_eq!(completion.code, 1006);
            let err = completion.error.unwrap();
            assert_eq!(err.kind, kind, "{bytes:02x?}");
        }
        // Reserved opcode.
        let mut h = harness(Role::Server, ConnectionConfig::default()).await;
        h.write(&[0x83, 0x00]).await;
        let (_, payload) = h.read_frame().await;
        assert_eq!(&payload[..2], &[0x03, 0xEA]);
        assert_eq!(
            h.completion().await.error.unwrap().kind,
            ErrorKind::Protocol
        );
    }

    #[tokio::test]
    async fn enforces_max_payload_and_fragment_limits() {
        let config = ConnectionConfig {
            max_payload: 10,
            ..ConnectionConfig::default()
        };
        let mut h = harness(Role::Server, config).await;
        h.write(&frame(
            Opcode::Binary,
            true,
            &[0u8; 11],
            Some([1; 4]),
            false,
        ))
        .await;
        let (_, payload) = h.read_frame().await;
        assert_eq!(&payload[..2], &[0x03, 0xF1], "1009");
        let completion = h.completion().await;
        assert_eq!(completion.error.unwrap().kind, ErrorKind::MessageTooBig);

        // A frame that is far too large is rejected before its body is read.
        let mut h = harness(
            Role::Server,
            ConnectionConfig {
                max_payload: 10,
                ..ConnectionConfig::default()
            },
        )
        .await;
        let mut huge = vec![0x82, 0x7F];
        huge.extend_from_slice(&(1u64 << 40).to_be_bytes());
        h.write(&huge).await;
        let (_, payload) = h.read_frame().await;
        assert_eq!(&payload[..2], &[0x03, 0xF1]);
        h.completion().await;

        // Fragmented messages count towards the same limit.
        let mut h = harness(
            Role::Server,
            ConnectionConfig {
                max_payload: 10,
                ..ConnectionConfig::default()
            },
        )
        .await;
        h.write(&frame(
            Opcode::Binary,
            false,
            &[0u8; 6],
            Some([1; 4]),
            false,
        ))
        .await;
        h.write(&frame(
            Opcode::Continuation,
            true,
            &[0u8; 6],
            Some([1; 4]),
            false,
        ))
        .await;
        let (_, payload) = h.read_frame().await;
        assert_eq!(&payload[..2], &[0x03, 0xF1]);
        h.completion().await;

        let mut h = harness(
            Role::Server,
            ConnectionConfig {
                max_fragments: 2,
                ..ConnectionConfig::default()
            },
        )
        .await;
        h.write(&frame(Opcode::Binary, false, b"a", Some([1; 4]), false))
            .await;
        h.write(&frame(
            Opcode::Continuation,
            false,
            b"b",
            Some([1; 4]),
            false,
        ))
        .await;
        h.write(&frame(
            Opcode::Continuation,
            true,
            b"c",
            Some([1; 4]),
            false,
        ))
        .await;
        let (_, payload) = h.read_frame().await;
        assert_eq!(&payload[..2], &[0x03, 0xF1]);
        assert_eq!(
            h.completion().await.error.unwrap().kind,
            ErrorKind::MessageTooBig
        );
    }

    #[tokio::test]
    async fn eof_reports_1006_without_error() {
        let mut h = harness(Role::Server, ConnectionConfig::default()).await;
        h.peer.shutdown().await.unwrap();
        let completion = h.completion().await;
        assert_eq!(completion.code, 1006);
        assert!(completion.error.is_none());
    }

    #[tokio::test]
    async fn write_buffer_limit_and_callbacks() {
        let config = ConnectionConfig {
            write_buffer_limit: 2048,
            ..ConnectionConfig::default()
        };
        let mut h = harness(Role::Server, config).await;
        // Each 900 byte frame reserves ~1039 bytes, so the second one exceeds the limit.
        let big = Bytes::from(vec![0u8; 900]);
        h.handle.send(big.clone(), true, true, None, None).unwrap();
        assert_eq!(h.handle.buffered_amount(), 1039);
        let (tx, rx) = oneshot::channel();
        assert!(matches!(
            h.handle.send(big, true, true, None, Some(tx)),
            Err(SendError::BufferOverflow { limit: 2048, .. })
        ));
        assert!(
            rx.await.is_err(),
            "the callback must fail when the frame was refused"
        );
        // Wait until the first frame drained, then there is room again.
        let _ = h.read_frame().await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(h.handle.buffered_amount(), 0);
        h.handle
            .send(Bytes::from_static(b"ok"), true, true, None, None)
            .unwrap();
        let _ = h.read_frame().await;
        h.handle.terminate();
        h.completion().await;
    }

    #[tokio::test]
    async fn write_timeout_terminates_slow_client() {
        let config = ConnectionConfig {
            write_timeout: Duration::from_millis(100),
            ..ConnectionConfig::default()
        };
        // A tiny pipe that nobody reads from: the write can never complete.
        let (ours, _peer) = tokio::io::duplex(16);
        let (read, write) = tokio::io::split(ours);
        let (connection, handle) = connect(read, write, Role::Server, config);
        let (tx, mut rx) = mpsc::channel(4);
        let done = tokio::spawn(connection.run(tx));
        handle
            .send(Bytes::from(vec![0u8; 4096]), true, true, None, None)
            .unwrap();
        let completion = tokio::time::timeout(Duration::from_secs(5), done)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(completion.code, 1006);
        assert_eq!(completion.error.unwrap().kind, ErrorKind::WriteTimeout);
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn compresses_and_decompresses_messages() {
        let params = sws_compression::DeflateParams {
            client_no_context_takeover: false,
            server_no_context_takeover: false,
            client_max_window_bits: None,
            server_max_window_bits: None,
        };
        let config = ConnectionConfig {
            deflate: Some(Box::new(DeflateContext::for_server(params, 16))),
            ..ConnectionConfig::default()
        };
        let mut peer_deflate = DeflateContext::for_client(params, 16);
        let mut h = harness(Role::Server, config).await;
        let text = b"compress me please, compress me please, compress me please".to_vec();
        let compressed = peer_deflate.compress(&text).unwrap();
        h.write(&frame(Opcode::Text, true, &compressed, Some([3; 4]), true))
            .await;
        assert_eq!(h.next_message().await, (text.clone(), false));

        // Outgoing: small payloads stay uncompressed, large repetitive ones are compressed.
        h.handle
            .send(Bytes::from_static(b"tiny"), false, true, None, None)
            .unwrap();
        let (header, payload) = h.read_frame().await;
        assert!(!header.rsv1);
        assert_eq!(payload, b"tiny");

        h.handle
            .send(Bytes::from(text.clone()), false, true, None, None)
            .unwrap();
        let (header, payload) = h.read_frame().await;
        assert!(header.rsv1);
        assert!(payload.len() < text.len(), "{}", payload.len());
        assert_eq!(peer_deflate.decompress(&payload, 1 << 20).unwrap(), text);

        // Explicitly disabling compression per message is honoured.
        h.handle
            .send(Bytes::from(text.clone()), false, true, Some(false), None)
            .unwrap();
        let (header, payload) = h.read_frame().await;
        assert!(!header.rsv1);
        assert_eq!(payload, text);

        // Corrupt compressed data fails with 1007.
        h.write(&frame(
            Opcode::Text,
            true,
            &[0xFF, 0xFF, 0xFF, 0xFF],
            Some([3; 4]),
            true,
        ))
        .await;
        let (header, payload) = h.read_frame().await;
        assert_eq!(
            (header.opcode, &payload[..2]),
            (Opcode::Close, &[0x03, 0xEF][..])
        );
        assert_eq!(
            h.completion().await.error.unwrap().kind,
            ErrorKind::Decompress
        );
    }

    #[tokio::test]
    async fn inbound_budget_bounds_buffered_bytes() {
        let config = ConnectionConfig {
            inbound_buffer_limit: 1024,
            ..ConnectionConfig::default()
        };
        let mut h = harness(Role::Server, config).await;
        let key = h.send(Opcode::Binary, true, &[]).unwrap();
        let payload = vec![7u8; 600];
        // Two of these messages never fit in the budget together, so the
        // engine has to stop and wait for the consumer between them.
        for _ in 0..3 {
            h.write(&frame(Opcode::Binary, true, &payload, Some(key), false))
                .await;
        }
        h.write(&frame(Opcode::Ping, true, b"p", Some(key), false))
            .await;
        let (first, _) = h.next_message().await;
        assert_eq!(first, payload);
        // The first message's budget was released: the second is delivered
        // and holds the budget again...
        let second = tokio::time::timeout(Duration::from_secs(2), h.events.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second.payload_len(), 600);
        // ...so the third message, and the ping queued behind it, wait.
        assert!(
            tokio::time::timeout(Duration::from_millis(200), h.events.recv())
                .await
                .is_err(),
            "the budget must hold back the third message"
        );
        h.budget.release(600);
        let third = h.next_event().await;
        assert_eq!(third.payload_len(), 600);
        assert!(matches!(h.next_event().await, Event::Ping(_)));
        let (header, pong) = h.read_frame().await;
        assert_eq!(
            (header.opcode, pong.as_slice()),
            (Opcode::Pong, b"p".as_slice())
        );
        h.handle.terminate();
        h.completion().await;
    }

    #[tokio::test]
    async fn consumer_leaving_unblocks_a_starved_engine() {
        // A consumer that stops receiving while the budget is exhausted must
        // not leave the engine waiting forever.
        let config = ConnectionConfig {
            inbound_buffer_limit: 1024,
            ..ConnectionConfig::default()
        };
        let mut h = harness(Role::Server, config).await;
        let key = h.send(Opcode::Binary, true, &[]).unwrap();
        let payload = vec![7u8; 600];
        h.write(&frame(Opcode::Binary, true, &payload, Some(key), false))
            .await;
        h.write(&frame(Opcode::Binary, true, &payload, Some(key), false))
            .await;
        // Received but not released: the budget is exhausted.
        let first = h.events.recv().await.unwrap();
        assert_eq!(first.payload_len(), 600);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!h.done.is_finished());
        h.budget.close();
        let completion = h.completion().await;
        assert_eq!(completion.code, 1006);
        assert_eq!(completion.error.unwrap().kind, ErrorKind::Aborted);
    }

    #[tokio::test]
    async fn reply_to_the_last_message_precedes_the_close_frame() {
        // A valid message followed by a protocol error arrives in one read.
        // The consumer answers the message from its handler; that reply
        // must reach the peer before the close frame, like with `ws`.
        let mut h = harness(Role::Server, ConnectionConfig::default()).await;
        let key = h.send(Opcode::Text, true, &[]).unwrap();
        let mut wire = frame(Opcode::Text, true, b"Hello, world!", Some(key), false);
        wire.extend_from_slice(&frame(Opcode::Ping, true, &[0u8; 126], Some(key), false));
        h.write(&wire).await;
        // Consume without releasing yet: the release is what tells the
        // engine that the handler finished.
        let event = h.events.recv().await.unwrap();
        let bytes = event.payload_len();
        assert!(
            matches!(event, Event::Message(Message { data, binary: false }) if data == b"Hello, world!")
        );
        h.handle
            .send(Bytes::from_static(b"reply"), false, true, None, None)
            .expect("the reply is accepted while the close frame is held");
        h.budget.release(bytes);
        let (header, payload) = h.read_frame().await;
        assert_eq!(
            (header.opcode, payload.as_slice()),
            (Opcode::Text, b"reply".as_slice())
        );
        let (header, payload) = h.read_frame().await;
        assert_eq!(
            (header.opcode, &payload[..2]),
            (Opcode::Close, &[0x03, 0xEA][..])
        );
        assert_eq!(
            h.completion().await.error.unwrap().kind,
            ErrorKind::Protocol
        );
    }

    #[tokio::test]
    async fn queued_reply_is_written_before_the_close_frame() {
        // The consumer answered the first message before the offending
        // frame arrived; its reply is already queued when the connection
        // fails and must still be written first.
        let mut h = harness(Role::Server, ConnectionConfig::default()).await;
        let key = h.send(Opcode::Text, true, &[]).unwrap();
        h.write(&frame(Opcode::Text, true, b"first", Some(key), false))
            .await;
        assert!(matches!(
            h.next_event().await,
            Event::Message(Message { .. })
        ));
        h.handle
            .send(Bytes::from_static(b"reply"), false, true, None, None)
            .unwrap();
        h.write(&frame(Opcode::Ping, true, &[0u8; 126], Some(key), false))
            .await;
        let (header, payload) = h.read_frame().await;
        assert_eq!(
            (header.opcode, payload.as_slice()),
            (Opcode::Text, b"reply".as_slice())
        );
        let (header, payload) = h.read_frame().await;
        assert_eq!(
            (header.opcode, &payload[..2]),
            (Opcode::Close, &[0x03, 0xEA][..])
        );
        assert_eq!(
            h.completion().await.error.unwrap().kind,
            ErrorKind::Protocol
        );
    }

    #[tokio::test]
    async fn close_frame_is_not_held_for_a_consumer_that_never_catches_up() {
        let mut h = harness(Role::Server, ConnectionConfig::default()).await;
        let key = h.send(Opcode::Text, true, &[]).unwrap();
        let mut wire = frame(Opcode::Text, true, b"Hello, world!", Some(key), false);
        wire.extend_from_slice(&frame(Opcode::Ping, true, &[0u8; 126], Some(key), false));
        h.write(&wire).await;
        // Nobody receives the message: the hold expires after its cap.
        let (header, payload) = tokio::time::timeout(Duration::from_secs(2), h.read_frame())
            .await
            .unwrap();
        assert_eq!(
            (header.opcode, &payload[..2]),
            (Opcode::Close, &[0x03, 0xEA][..])
        );
        h.completion().await;
    }

    #[tokio::test]
    async fn dropping_the_event_receiver_ends_the_connection() {
        let mut h = harness(Role::Server, ConnectionConfig::default()).await;
        let key = h.send(Opcode::Binary, true, &[]).unwrap();
        h.events.close();
        h.write(&frame(Opcode::Binary, true, b"ignored", Some(key), false))
            .await;
        let completion = h.completion().await;
        assert_eq!(completion.error.unwrap().kind, ErrorKind::Aborted);
    }

    #[tokio::test]
    async fn decompression_bomb_is_rejected() {
        let params = sws_compression::DeflateParams {
            client_no_context_takeover: false,
            server_no_context_takeover: false,
            client_max_window_bits: None,
            server_max_window_bits: None,
        };
        let config = ConnectionConfig {
            max_payload: 64 * 1024,
            deflate: Some(Box::new(DeflateContext::for_server(params, 0))),
            ..ConnectionConfig::default()
        };
        let mut attacker = DeflateContext::for_client(params, 0);
        let bomb = attacker.compress(&vec![0u8; 32 * 1024 * 1024]).unwrap();
        assert!(bomb.len() < 64 * 1024);
        let mut h = harness(Role::Server, config).await;
        h.write(&frame(Opcode::Binary, true, &bomb, Some([3; 4]), true))
            .await;
        let (header, payload) = h.read_frame().await;
        assert_eq!(
            (header.opcode, &payload[..2]),
            (Opcode::Close, &[0x03, 0xF1][..])
        );
        assert_eq!(
            h.completion().await.error.unwrap().kind,
            ErrorKind::MessageTooBig
        );
    }

    #[tokio::test]
    async fn heartbeat_drops_unresponsive_peers() {
        let config = ConnectionConfig {
            heartbeat: Some(Heartbeat {
                interval: Duration::from_millis(20),
                timeout: Duration::from_millis(20),
            }),
            ..ConnectionConfig::default()
        };
        let mut h = harness(Role::Server, config).await;
        let (header, _) = h.read_frame().await;
        assert_eq!(header.opcode, Opcode::Ping);
        let completion = h.completion().await;
        assert_eq!(completion.code, 1006);
        assert!(completion.error.is_none());
    }

    #[tokio::test]
    async fn idle_timeout_sends_close_1001() {
        let config = ConnectionConfig {
            idle_timeout: Some(Duration::from_millis(30)),
            close_timeout: Duration::from_millis(200),
            ..ConnectionConfig::default()
        };
        let mut h = harness(Role::Server, config).await;
        let (header, payload) = h.read_frame().await;
        assert_eq!(
            (header.opcode, &payload[..2]),
            (Opcode::Close, &[0x03, 0xE9][..])
        );
        let completion = h.completion().await;
        assert_eq!(completion.code, 1006);
        // An active connection is not dropped.
        let config = ConnectionConfig {
            idle_timeout: Some(Duration::from_millis(100)),
            ..ConnectionConfig::default()
        };
        let mut h = harness(Role::Server, config).await;
        for _ in 0..5 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            h.write(&frame(Opcode::Ping, true, b"", Some([1; 4]), false))
                .await;
            let _ = h.read_frame().await;
        }
        assert!(!h.done.is_finished());
        h.handle.terminate();
        h.completion().await;
    }

    #[tokio::test]
    async fn backpressure_stops_reading_when_consumer_is_slow() {
        // Event queue of 1 with a small pipe: once the queue is full the
        // engine must stop reading, which blocks the peer's writes.
        let config = ConnectionConfig {
            event_queue_capacity: 1,
            ..ConnectionConfig::default()
        };
        let (ours, mut peer) = tokio::io::duplex(8 * 1024);
        let (read, write) = tokio::io::split(ours);
        let (connection, _handle) = connect(read, write, Role::Server, config);
        let (tx, mut rx) = mpsc::channel(1);
        let done = tokio::spawn(connection.run(tx));
        let key = [1, 2, 3, 4];
        let message = frame(Opcode::Binary, true, &vec![7u8; 8 * 1024], Some(key), false);
        let writer = tokio::spawn(async move {
            for _ in 0..4 {
                peer.write_all(&message).await.unwrap();
            }
        });
        // The consumer reads nothing yet, so the writer cannot finish.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!writer.is_finished(), "engine must apply backpressure");
        // Drain: the remaining messages flow and the writer completes.
        let mut received = 0;
        while let Some(Event::Message(Message { .. })) = rx.recv().await {
            received += 1;
        }
        assert_eq!(received, 4);
        tokio::time::timeout(Duration::from_secs(5), writer)
            .await
            .unwrap()
            .unwrap();
        let completion = tokio::time::timeout(Duration::from_secs(5), done)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(completion.code, 1006);
    }

    #[tokio::test]
    async fn dropping_the_handle_closes_the_connection() {
        let (ours, _peer) = tokio::io::duplex(1024);
        let (read, write) = tokio::io::split(ours);
        let (connection, handle) = connect(read, write, Role::Server, ConnectionConfig::default());
        let (tx, _rx) = mpsc::channel(4);
        let done = tokio::spawn(connection.run(tx));
        drop(handle);
        let completion = tokio::time::timeout(Duration::from_secs(5), done)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(completion.code, 1006);
        assert!(completion.error.is_none());
    }

    #[test]
    fn catch_unwind_reports_panics() {
        let future = CatchUnwind::new(async { panic!("boom") });
        let result = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(future);
        let panic = result.unwrap_err();
        assert_eq!(panic_message(&panic), "boom");
    }

    type SharedWrite = Arc<tokio::sync::Mutex<tokio::io::WriteHalf<tokio::io::DuplexStream>>>;

    /// Harness whose write half is shared for direct writes, over a pipe
    /// with room for `capacity` bytes. Also returns the shared write half so
    /// a test can hold the stream the way the engine does.
    async fn direct_harness(
        role: Role,
        config: ConnectionConfig,
        capacity: usize,
    ) -> (Harness, SharedWrite) {
        let (ours, peer) = tokio::io::duplex(capacity);
        let (read, write) = tokio::io::split(ours);
        let (writer, direct) = share_writer(write);
        let (connection, handle) = connect_shared(read, writer.clone(), role, config, Some(direct));
        let budget = connection.inbound_budget();
        let (tx, rx) = mpsc::channel(64);
        let done = tokio::spawn(connection.run(tx));
        let harness = Harness {
            peer,
            peer_buf: BytesMut::new(),
            events: rx,
            budget,
            handle,
            done,
            role,
        };
        (harness, writer)
    }

    #[tokio::test]
    async fn direct_writes_reach_the_peer_in_order_and_free_the_buffer() {
        let (mut h, _shared) =
            direct_harness(Role::Client, ConnectionConfig::default(), 1 << 16).await;
        for _ in 0..3 {
            assert!(matches!(
                h.handle
                    .send_direct(Bytes::from_static(b"direct"), true, true, None, None),
                DirectSend::Written
            ));
            assert_eq!(h.handle.buffered_amount(), 0);
        }
        for _ in 0..3 {
            let (header, payload) = h.read_frame().await;
            assert_eq!(header.opcode, Opcode::Binary);
            assert!(header.fin);
            assert!(header.mask.is_some(), "clients mask direct frames");
            assert_eq!(payload, b"direct");
        }
        h.handle.terminate();
    }

    #[tokio::test]
    async fn direct_writes_wait_for_frames_the_engine_has_queued() {
        let (mut h, _shared) =
            direct_harness(Role::Server, ConnectionConfig::default(), 1 << 16).await;
        // A message over the direct size limit goes through the engine.
        let big = vec![7u8; DIRECT_WRITE_MAX_BYTES + 1];
        assert!(matches!(
            h.handle
                .send_direct(Bytes::from(big), true, true, None, None),
            DirectSend::Written | DirectSend::Queued
        ));
        assert!(matches!(
            h.handle
                .send_direct(Bytes::from_static(b"late"), true, true, None, None),
            DirectSend::Queued
        ));
        let (_, first) = h.read_frame().await;
        let (header, second) = h.read_frame().await;
        assert_eq!(first.len(), DIRECT_WRITE_MAX_BYTES + 1);
        assert_eq!(header.opcode, Opcode::Binary);
        assert_eq!(second, b"late");
        assert_eq!(h.handle.buffered_amount(), 0);
        h.handle.terminate();
    }

    #[tokio::test]
    async fn direct_writes_queue_while_the_engine_holds_the_stream() {
        let (mut h, shared) =
            direct_harness(Role::Server, ConnectionConfig::default(), 1 << 16).await;
        let guard = shared.clone().lock_owned().await;
        assert!(matches!(
            h.handle
                .send_direct(Bytes::from_static(b"queued"), true, true, None, None),
            DirectSend::Queued
        ));
        assert_eq!(h.handle.buffered_amount(), 6 + MAX_HEADER_LEN + 125);
        drop(guard);
        let (_, payload) = h.read_frame().await;
        assert_eq!(payload, b"queued");
        let _ = shared;
        h.handle.terminate();
    }

    #[tokio::test]
    async fn a_partly_written_direct_frame_is_completed_by_the_engine() {
        // Room for the first frame and half of the second.
        let (mut h, _shared) = direct_harness(Role::Server, ConnectionConfig::default(), 24).await;
        let first = Bytes::from_static(b"first-frame-16b");
        let second = Bytes::from_static(b"second-frame-16");
        let (one, two) = (
            Outbound::Data {
                payload: first.clone(),
                binary: true,
                fragment: Fragment::Whole,
                compress: None,
                done: None,
            },
            Outbound::Data {
                payload: second.clone(),
                binary: true,
                fragment: Fragment::Whole,
                compress: None,
                done: None,
            },
        );
        h.handle.reserve(one.accounted() + two.accounted()).unwrap();
        // The engine polls the read half of the split stream, which locks
        // it briefly; a direct write during that moment is simply refused.
        let mut items = vec![one, two];
        let result: Result<Vec<SendCallback>, Vec<Outbound>> = loop {
            match h.handle.try_direct_write(items) {
                Ok(callbacks) => break Ok(callbacks),
                Err(returned) => {
                    items = returned;
                    tokio::task::yield_now().await;
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
        };
        assert!(matches!(result, Ok(ref callbacks) if callbacks.is_empty()));
        let (_, a) = h.read_frame().await;
        let (_, b) = h.read_frame().await;
        assert_eq!(a, b"first-frame-16b");
        assert_eq!(b, b"second-frame-16");
        assert_eq!(h.handle.buffered_amount(), 0);
        h.handle.terminate();
    }

    #[tokio::test]
    async fn direct_writes_are_refused_once_closing_started() {
        let config = ConnectionConfig {
            close_timeout: Duration::from_millis(50),
            ..ConnectionConfig::default()
        };
        let (mut h, _shared) = direct_harness(Role::Server, config, 1 << 16).await;
        h.handle.close(Some(1000), "bye".to_owned());
        // The close frame may or may not have been written yet; either way no
        // data may follow it.
        let result = h
            .handle
            .send_direct(Bytes::from_static(b"late"), true, true, None, None);
        assert!(matches!(
            result,
            DirectSend::Queued | DirectSend::Refused(_)
        ));
        let (header, payload) = h.read_frame().await;
        assert_eq!(header.opcode, Opcode::Close);
        assert_eq!(&payload[..2], &1000u16.to_be_bytes());
        h.completion().await;
    }

    #[tokio::test]
    async fn direct_writes_leave_compression_to_the_engine() {
        let config = ConnectionConfig {
            deflate: Some(Box::new(sws_compression::DeflateContext::for_server(
                sws_compression::DeflateParams {
                    client_no_context_takeover: false,
                    server_no_context_takeover: false,
                    client_max_window_bits: None,
                    server_max_window_bits: None,
                },
                16,
            ))),
            ..ConnectionConfig::default()
        };
        let (mut h, _shared) = direct_harness(Role::Server, config, 1 << 20).await;
        // At or above the threshold: compressed by the engine.
        assert!(matches!(
            h.handle
                .send_direct(Bytes::from(vec![b'a'; 64]), false, true, None, None),
            DirectSend::Queued
        ));
        // Below the threshold: written directly, uncompressed.
        assert!(matches!(
            h.handle
                .send_direct(Bytes::from_static(b"tiny"), false, true, None, None),
            DirectSend::Queued
        ));
        let (header, compressed) = h.read_frame().await;
        assert!(header.rsv1);
        // 64 equal bytes compress to a few bytes (raw deflate, sync flush).
        assert!(compressed.len() < 16, "{compressed:?}");
        let (header, payload) = h.read_frame().await;
        assert!(!header.rsv1);
        assert_eq!(payload, b"tiny");
        h.handle.terminate();
    }

    #[tokio::test]
    async fn the_shared_stream_is_released_when_the_connection_ends() {
        let (h, shared) = direct_harness(Role::Server, ConnectionConfig::default(), 1024).await;
        let handle = h.handle.clone();
        assert!(Arc::strong_count(&shared) >= 2);
        handle.terminate();
        h.completion().await;
        // Only the test's reference is left: the engine and the handle let
        // the stream go, which closes the socket.
        assert_eq!(Arc::strong_count(&shared), 1);
        let result = handle.send_direct(Bytes::from_static(b"x"), true, true, None, None);
        assert!(matches!(result, DirectSend::Refused(_)));
    }
}
