//! N-API bindings for SWS (Speedy WebSockets).
//!
//! The addon exposes two native classes, [`NativeWebSocket`] and
//! [`NativeWebSocketServer`], that the JavaScript layer wraps. Networking runs
//! on a private Tokio runtime; events are delivered to JavaScript through
//! thread-safe functions, with message batches coalesced into a single call to
//! minimise crossings between the two runtimes. Every exported function
//! converts panics into JavaScript errors and the connection tasks are
//! panic-contained in `sws-core`.

#![deny(unsafe_op_in_unsafe_fn)]

mod bridge;
mod options;
mod server;
mod websocket;

use std::sync::OnceLock;

use napi::bindgen_prelude::*;
use napi::threadsafe_function::{ErrorStrategy, ThreadsafeFunction};
use napi::{JsBuffer, JsObject, JsString, JsUnknown};
use napi_derive::napi;

pub use bridge::JsEvent;
pub use options::*;
pub use server::{JsServerEvent, NativeWebSocketServer};
pub use websocket::NativeWebSocket;

/// Returns the process-wide Tokio runtime that drives every SWS connection.
pub fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        let workers = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(2)
            .clamp(2, 8);
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(workers)
            .thread_name("sws-runtime")
            // Async state machines are polled on these threads; the extra
            // headroom keeps deeply nested futures safe in debug builds.
            .thread_stack_size(4 * 1024 * 1024)
            .enable_all()
            .build()
            .expect("failed to start the SWS tokio runtime")
    })
}

/// Runs a closure, turning a panic inside it into a JavaScript error instead
/// of letting it unwind across the FFI boundary (which aborts the process).
pub(crate) fn guarded<T>(f: impl FnOnce() -> Result<T>) -> Result<T> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
        Ok(result) => result,
        Err(panic) => Err(Error::new(
            Status::GenericFailure,
            format!("SWS internal panic: {}", panic_message(&panic)),
        )),
    }
}

pub(crate) fn panic_message(panic: &Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = panic.downcast_ref::<&str>() {
        (*s).to_owned()
    } else if let Some(s) = panic.downcast_ref::<String>() {
        s.clone()
    } else {
        "panic".to_owned()
    }
}

/// Spawns a task on the SWS runtime.
pub(crate) fn spawn<F>(task: F) -> tokio::task::JoinHandle<F::Output>
where
    F: std::future::Future + Send + 'static,
    F::Output: Send + 'static,
{
    runtime().spawn(task)
}

/// Creates a thread-safe function that calls `callback(err, value)` on the
/// JavaScript thread.
pub(crate) fn create_callback<T: 'static + ToNapiValue>(
    callback: &JsFunction,
) -> Result<ThreadsafeFunction<T, ErrorStrategy::CalleeHandled>> {
    callback.create_threadsafe_function::<T, T, _, ErrorStrategy::CalleeHandled>(0, |ctx| {
        Ok(vec![ctx.value])
    })
}

/// Copies the payload of a JavaScript `Buffer` or typed array.
pub(crate) fn bytes_from_unknown(value: JsUnknown) -> Result<bytes::Bytes> {
    match value.get_type()? {
        ValueType::String => {
            let text = js_string(value)?;
            Ok(bytes::Bytes::from(text))
        }
        ValueType::Object => {
            let buffer = unsafe { value.cast::<JsBuffer>() }.into_value()?;
            Ok(bytes::Bytes::copy_from_slice(buffer.as_ref()))
        }
        _ => Err(Error::new(
            Status::InvalidArg,
            "data must be a string, Buffer, ArrayBuffer or typed array",
        )),
    }
}

/// Converts a JavaScript string value into a Rust string.
fn js_string(value: JsUnknown) -> Result<String> {
    // SAFETY: the caller checked `value.get_type() == ValueType::String`.
    let text = unsafe { value.cast::<JsString>() };
    let utf8 = text.into_utf8()?;
    Ok(utf8.as_str()?.to_owned())
}

/// Reads `(name, value)` pairs from a plain JavaScript object. Array values
/// (for example repeated `Set-Cookie` headers) become several pairs.
pub(crate) fn header_pairs(object: &JsObject) -> Result<Vec<(String, String)>> {
    let mut pairs = Vec::new();
    for key in Object::keys(object)? {
        let value: JsUnknown = object.get_named_property(&key)?;
        match value.get_type()? {
            ValueType::String => pairs.push((key, js_string(value)?)),
            ValueType::Object => {
                let array: JsObject = object.get_named_property(&key)?;
                for index in Object::keys(&array)? {
                    let item: JsUnknown = array.get_named_property(&index)?;
                    if item.get_type()? == ValueType::String {
                        pairs.push((key.clone(), js_string(item)?));
                    }
                }
            }
            _ => {}
        }
    }
    Ok(pairs)
}

#[napi]
pub fn version() -> String {
    env!("CARGO_PKG_VERSION").to_owned()
}

/// Number of worker threads of the internal runtime (diagnostics only).
#[napi]
pub fn runtime_workers() -> u32 {
    runtime().metrics().num_workers() as u32
}
