//! Minimal HTTP/1.1 support limited to what the WebSocket handshake needs.
//!
//! Both the request and response parsers are bounded: callers pass a maximum
//! header size and oversized input is rejected instead of being buffered
//! indefinitely.

use std::fmt;

use base64::Engine;
use sha1::{Digest, Sha1};
use thiserror::Error;

/// Matches Node.js `--max-http-header-size` (16 KiB) which `ws` inherits.
pub const DEFAULT_MAX_HEADER_SIZE: usize = 16 * 1024;
/// `Sec-WebSocket-Accept` is derived from the client key plus this GUID.
pub const WEBSOCKET_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

/// Case-insensitive, order-preserving header collection. Names are stored
/// lower-case, exactly like Node.js exposes them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HttpHeaders {
    entries: Vec<(String, String)>,
}

impl HttpHeaders {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_capacity(capacity: usize) -> Self {
        HttpHeaders {
            entries: Vec::with_capacity(capacity),
        }
    }

    pub fn insert(&mut self, name: impl Into<String>, value: impl Into<String>) {
        self.entries
            .push((name.into().to_ascii_lowercase(), value.into()));
    }

    pub fn get(&self, name: &str) -> Option<&str> {
        let name = name.to_ascii_lowercase();
        self.entries
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| value.as_str())
    }

    pub fn get_all(&self, name: &str) -> Vec<&str> {
        let name = name.to_ascii_lowercase();
        self.entries
            .iter()
            .filter(|(key, _)| *key == name)
            .map(|(_, value)| value.as_str())
            .collect()
    }

    pub fn contains(&self, name: &str) -> bool {
        self.get(name).is_some()
    }

    /// True when any `name` header contains `token` as a comma separated
    /// member, compared case-insensitively (RFC 9110 list syntax).
    pub fn contains_token(&self, name: &str, token: &str) -> bool {
        self.get_all(name).iter().any(|value| {
            value
                .split(',')
                .any(|member| member.trim().eq_ignore_ascii_case(token))
        })
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.entries
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn from_httparse<'a, I>(headers: I) -> HttpHeaders
    where
        I: IntoIterator<Item = &'a httparse::Header<'a>>,
    {
        let mut out = HttpHeaders::with_capacity(16);
        for header in headers {
            let value = String::from_utf8_lossy(header.value);
            out.insert(header.name, value);
        }
        out
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpRequest {
    pub method: String,
    /// Raw request target, e.g. `/chat?room=1`.
    pub target: String,
    /// 0 for HTTP/1.0, 1 for HTTP/1.1.
    pub minor_version: u8,
    pub headers: HttpHeaders,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpResponse {
    pub status: u16,
    pub reason: Option<String>,
    pub headers: HttpHeaders,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum HttpParseError {
    #[error("HTTP message is malformed")]
    Malformed,
    #[error("HTTP message exceeds the maximum size of {0} bytes")]
    TooLarge(usize),
}

/// Runs the httparse parser, growing the header slot array until the whole
/// head fits. Returns the length of the head, `None` when more bytes are
/// needed, or an error for malformed / oversized input.
macro_rules! parse_head {
    ($buf:expr, $max_len:expr, $message:ident) => {{
        let mut capacity = 32usize;
        loop {
            let mut slots = vec![httparse::EMPTY_HEADER; capacity];
            let mut message = httparse::$message::new(&mut slots);
            match message.parse($buf) {
                Ok(httparse::Status::Complete(len)) if len > $max_len => {
                    break Err(HttpParseError::TooLarge($max_len));
                }
                Ok(httparse::Status::Complete(len)) => break Ok(Some(len)),
                Ok(httparse::Status::Partial) => {
                    if $buf.len() >= $max_len {
                        break Err(HttpParseError::TooLarge($max_len));
                    }
                    break Ok(None);
                }
                Err(httparse::Error::TooManyHeaders) if capacity < 512 => capacity *= 2,
                Err(_) => break Err(HttpParseError::Malformed),
            }
        }
    }};
}

/// Parses an HTTP request from the start of `buf`.
///
/// Returns `Ok(None)` when more bytes are needed. On success the second
/// element of the tuple is the total length of the request head, so any
/// following bytes belong to the next layer.
pub fn parse_request(
    buf: &[u8],
    max_len: usize,
) -> Result<Option<(HttpRequest, usize)>, HttpParseError> {
    let Some(len) = parse_head!(buf, max_len, Request)? else {
        return Ok(None);
    };
    let mut slots = vec![httparse::EMPTY_HEADER; 512];
    let mut parsed = httparse::Request::new(&mut slots);
    let httparse::Status::Complete(_) = parsed
        .parse(&buf[..len])
        .map_err(|_| HttpParseError::Malformed)?
    else {
        return Err(HttpParseError::Malformed);
    };
    let method = parsed.method.ok_or(HttpParseError::Malformed)?.to_owned();
    let target = parsed.path.ok_or(HttpParseError::Malformed)?.to_owned();
    Ok(Some((
        HttpRequest {
            method,
            target,
            minor_version: parsed.version.unwrap_or(1),
            headers: HttpHeaders::from_httparse(parsed.headers.iter()),
        },
        len,
    )))
}

/// Parses an HTTP response from the start of `buf`. See [`parse_request`].
pub fn parse_response(
    buf: &[u8],
    max_len: usize,
) -> Result<Option<(HttpResponse, usize)>, HttpParseError> {
    let Some(len) = parse_head!(buf, max_len, Response)? else {
        return Ok(None);
    };
    let mut slots = vec![httparse::EMPTY_HEADER; 512];
    let mut parsed = httparse::Response::new(&mut slots);
    let httparse::Status::Complete(_) = parsed
        .parse(&buf[..len])
        .map_err(|_| HttpParseError::Malformed)?
    else {
        return Err(HttpParseError::Malformed);
    };
    Ok(Some((
        HttpResponse {
            status: parsed.code.ok_or(HttpParseError::Malformed)?,
            reason: parsed.reason.map(str::to_owned),
            headers: HttpHeaders::from_httparse(parsed.headers.iter()),
        },
        len,
    )))
}

/// Computes the `Sec-WebSocket-Accept` value for a client key.
pub fn compute_accept_key(client_key: &str) -> String {
    let mut hasher = Sha1::new();
    hasher.update(client_key.as_bytes());
    hasher.update(WEBSOCKET_GUID.as_bytes());
    base64::engine::general_purpose::STANDARD.encode(hasher.finalize())
}

/// Generates a random 16-byte `Sec-WebSocket-Key` (24 base64 characters).
pub fn generate_client_key() -> String {
    let mut bytes = [0u8; 16];
    rand::fill(&mut bytes);
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn push_header(out: &mut Vec<u8>, name: &str, value: &str) {
    out.extend_from_slice(name.as_bytes());
    out.extend_from_slice(b": ");
    // Header values cannot contain CR or LF: strip any to prevent injection.
    let value: String = value.chars().filter(|c| *c != '\r' && *c != '\n').collect();
    out.extend_from_slice(value.as_bytes());
    out.extend_from_slice(b"\r\n");
}

/// Builds the HTTP upgrade request for a client handshake.
#[allow(clippy::too_many_arguments)]
pub fn build_upgrade_request(
    target: &str,
    host_header: &str,
    key: &str,
    headers: &[(String, String)],
    protocols: &[String],
    extensions: Option<&str>,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(256 + headers.len() * 32);
    out.extend_from_slice(b"GET ");
    out.extend_from_slice(target.as_bytes());
    out.extend_from_slice(b" HTTP/1.1\r\n");
    push_header(&mut out, "Upgrade", "websocket");
    push_header(&mut out, "Connection", "Upgrade");
    push_header(&mut out, "Sec-WebSocket-Key", key);
    push_header(&mut out, "Sec-WebSocket-Version", "13");
    push_header(&mut out, "Host", host_header);
    if !protocols.is_empty() {
        push_header(&mut out, "Sec-WebSocket-Protocol", &protocols.join(", "));
    }
    if let Some(extensions) = extensions {
        push_header(&mut out, "Sec-WebSocket-Extensions", extensions);
    }
    for (name, value) in headers {
        push_header(&mut out, name, value);
    }
    out.extend_from_slice(b"\r\n");
    out
}

/// Builds a `101 Switching Protocols` response. `extra_headers` are emitted
/// after the WebSocket headers (used for cookies, custom headers, etc.).
pub fn build_handshake_response(
    accept: &str,
    protocol: Option<&str>,
    extensions: Option<&str>,
    extra_headers: &[(String, String)],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(128 + extra_headers.len() * 32);
    out.extend_from_slice(b"HTTP/1.1 101 Switching Protocols\r\n");
    push_header(&mut out, "Upgrade", "websocket");
    push_header(&mut out, "Connection", "Upgrade");
    push_header(&mut out, "Sec-WebSocket-Accept", accept);
    if let Some(protocol) = protocol {
        push_header(&mut out, "Sec-WebSocket-Protocol", protocol);
    }
    if let Some(extensions) = extensions {
        push_header(&mut out, "Sec-WebSocket-Extensions", extensions);
    }
    for (name, value) in extra_headers {
        push_header(&mut out, name, value);
    }
    out.extend_from_slice(b"\r\n");
    out
}

/// Builds a plain HTTP error response used to reject non-WebSocket requests.
pub fn build_error_response(
    status: u16,
    reason: &str,
    body: &str,
    extra_headers: &[(String, String)],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(128 + body.len());
    out.extend_from_slice(b"HTTP/1.1 ");
    out.extend_from_slice(status.to_string().as_bytes());
    out.push(b' ');
    out.extend_from_slice(reason.as_bytes());
    out.extend_from_slice(b"\r\n");
    push_header(&mut out, "Connection", "close");
    push_header(&mut out, "Content-Type", "text/plain");
    push_header(&mut out, "Content-Length", &body.len().to_string());
    for (name, value) in extra_headers {
        push_header(&mut out, name, value);
    }
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(body.as_bytes());
    out
}

/// Describes why an upgrade request was rejected, with the HTTP response to send.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rejection {
    pub status: u16,
    pub reason: &'static str,
    pub body: &'static str,
    pub headers: Vec<(String, String)>,
}

impl Rejection {
    pub fn new(status: u16, reason: &'static str, body: &'static str) -> Self {
        Rejection {
            status,
            reason,
            body,
            headers: Vec::new(),
        }
    }

    pub fn with_header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.to_owned(), value.to_owned()));
        self
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        build_error_response(self.status, self.reason, self.body, &self.headers)
    }
}

impl fmt::Display for Rejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "HTTP {} {}: {}", self.status, self.reason, self.body)
    }
}

/// Validates an upgrade request the same way `ws` does before accepting it.
///
/// The `Connection: Upgrade` check is performed here too because in
/// `noServer` mode the request may come from any HTTP implementation.
pub fn validate_upgrade_request(request: &HttpRequest) -> Result<String, Rejection> {
    if !request.method.eq_ignore_ascii_case("GET") {
        return Err(
            Rejection::new(405, "Method Not Allowed", "Invalid HTTP method")
                .with_header("Allow", "HTTP/1.1 GET only"),
        );
    }
    let key = request
        .headers
        .get("sec-websocket-key")
        .filter(|key| key.len() == 24)
        .ok_or_else(|| {
            Rejection::new(
                400,
                "Bad Request",
                "Missing or invalid Sec-WebSocket-Key header",
            )
        })?;
    let version = request
        .headers
        .get("sec-websocket-version")
        .and_then(|value| value.trim().parse::<u16>().ok());
    if version != Some(13) {
        return Err(
            Rejection::new(426, "Upgrade Required", "Unsupported WebSocket version")
                .with_header("Sec-WebSocket-Version", "13"),
        );
    }
    let upgrade_ok = request
        .headers
        .get("upgrade")
        .map(|value| value.trim().eq_ignore_ascii_case("websocket"))
        .unwrap_or(false);
    if !upgrade_ok {
        return Err(Rejection::new(400, "Bad Request", "Invalid Upgrade header"));
    }
    if !request.headers.contains_token("connection", "upgrade") {
        return Err(Rejection::new(
            400,
            "Bad Request",
            "Connection header must contain Upgrade",
        ));
    }
    Ok(compute_accept_key(key))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn computes_rfc_example_accept_key() {
        assert_eq!(
            compute_accept_key("dGhlIHNhbXBsZSBub25jZQ=="),
            "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
        );
        assert_eq!(generate_client_key().len(), 24);
    }

    #[test]
    fn parses_request_and_returns_head_length() {
        let mut bytes = b"GET /chat?x=1 HTTP/1.1\r\nHost: Example.com\r\nConnection: keep-alive, Upgrade\r\nUpgrade: WebSocket\r\n\r\n".to_vec();
        bytes.extend_from_slice(&[0x81, 0x02, b'h', b'i']);
        let (request, len) = parse_request(&bytes, DEFAULT_MAX_HEADER_SIZE)
            .unwrap()
            .unwrap();
        assert_eq!(len, bytes.len() - 4);
        assert_eq!(request.method, "GET");
        assert_eq!(request.target, "/chat?x=1");
        assert_eq!(request.minor_version, 1);
        assert_eq!(request.headers.get("HOST"), Some("Example.com"));
        assert!(request.headers.contains_token("connection", "upgrade"));
        assert!(!request.headers.contains_token("connection", "close"));
        assert!(parse_request(&bytes[..10], DEFAULT_MAX_HEADER_SIZE)
            .unwrap()
            .is_none());
        assert_eq!(
            parse_request(&bytes, 20).unwrap_err(),
            HttpParseError::TooLarge(20)
        );
        assert_eq!(
            parse_request(b"NOT A REQUEST\r\n\r\n", DEFAULT_MAX_HEADER_SIZE).unwrap_err(),
            HttpParseError::Malformed
        );
    }

    #[test]
    fn parses_many_headers_and_responses() {
        let mut bytes = String::from("HTTP/1.1 101 Switching Protocols\r\n");
        for i in 0..200 {
            bytes.push_str(&format!("x-header-{i}: {i}\r\n"));
        }
        bytes.push_str("\r\n");
        let (response, _) = parse_response(bytes.as_bytes(), DEFAULT_MAX_HEADER_SIZE)
            .unwrap()
            .unwrap();
        assert_eq!(response.status, 101);
        assert_eq!(response.headers.len(), 200);
        assert_eq!(response.reason.as_deref(), Some("Switching Protocols"));
    }

    #[test]
    fn validates_upgrade_requests_like_ws() {
        let base = "GET / HTTP/1.1\r\nHost: h\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
        let (request, _) = parse_request(base.as_bytes(), DEFAULT_MAX_HEADER_SIZE)
            .unwrap()
            .unwrap();
        assert_eq!(
            validate_upgrade_request(&request).unwrap(),
            "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
        );

        let (request, _) = parse_request(
            base.replace("GET", "POST").as_bytes(),
            DEFAULT_MAX_HEADER_SIZE,
        )
        .unwrap()
        .unwrap();
        assert_eq!(validate_upgrade_request(&request).unwrap_err().status, 405);

        let (request, _) = parse_request(
            base.replace("Version: 13", "Version: 8").as_bytes(),
            DEFAULT_MAX_HEADER_SIZE,
        )
        .unwrap()
        .unwrap();
        assert_eq!(validate_upgrade_request(&request).unwrap_err().status, 426);

        let (request, _) = parse_request(
            base.replace("websocket", "frob").as_bytes(),
            DEFAULT_MAX_HEADER_SIZE,
        )
        .unwrap()
        .unwrap();
        assert_eq!(validate_upgrade_request(&request).unwrap_err().status, 400);

        let (request, _) = parse_request(
            base.replace("Connection: Upgrade", "Connection: close")
                .as_bytes(),
            DEFAULT_MAX_HEADER_SIZE,
        )
        .unwrap()
        .unwrap();
        assert_eq!(validate_upgrade_request(&request).unwrap_err().status, 400);

        let (request, _) = parse_request(
            base.replace("dGhlIHNhbXBsZSBub25jZQ==", "short").as_bytes(),
            DEFAULT_MAX_HEADER_SIZE,
        )
        .unwrap()
        .unwrap();
        assert_eq!(validate_upgrade_request(&request).unwrap_err().status, 400);
    }

    #[test]
    fn builds_messages_without_header_injection() {
        let request = build_upgrade_request(
            "/x",
            "example.org",
            "k",
            &[
                ("X-Ok".to_owned(), "1".to_owned()),
                ("X-Bad".to_owned(), "a\r\nInjected: 1".to_owned()),
            ],
            &["a".to_owned(), "b".to_owned()],
            Some("permessage-deflate"),
        );
        let text = String::from_utf8(request).unwrap();
        assert!(text.starts_with("GET /x HTTP/1.1\r\n"));
        assert!(text.contains("Sec-WebSocket-Protocol: a, b\r\n"));
        assert!(text.contains("Sec-WebSocket-Extensions: permessage-deflate\r\n"));
        assert!(text.contains("X-Bad: aInjected: 1\r\n"), "{text}");

        let response = build_handshake_response(
            "acc",
            Some("proto"),
            None,
            &[("Set-Cookie".to_owned(), "a=1".to_owned())],
        );
        let text = String::from_utf8(response).unwrap();
        assert!(text.contains("HTTP/1.1 101 Switching Protocols\r\n"));
        assert!(text.contains("Sec-WebSocket-Protocol: proto\r\n"));
        assert!(text.contains("Set-Cookie: a=1\r\n"));
        assert!(text.ends_with("\r\n\r\n"));
        assert!(!text.contains("Sec-WebSocket-Extensions"));

        let err = Rejection::new(400, "Bad Request", "nope").with_header("X-Reason", "k");
        let text = String::from_utf8(err.to_bytes()).unwrap();
        assert!(text.contains("HTTP/1.1 400 Bad Request\r\n"));
        assert!(text.contains("Content-Length: 4\r\n"));
        assert!(text.ends_with("\r\n\r\nnope"));
        assert_eq!(err.to_string(), "HTTP 400 Bad Request: nope");
    }
}
