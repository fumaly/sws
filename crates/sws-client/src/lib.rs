//! Outgoing WebSocket connections for SWS.
//!
//! This crate performs the client side of the opening handshake: URL
//! parsing, TCP and TLS connection establishment (optionally through an
//! HTTP CONNECT proxy), the HTTP upgrade exchange, validation of the
//! server's response, `permessage-deflate` negotiation, subprotocol
//! selection and redirects. The resulting stream is handed to
//! [`sws_core`] which drives the WebSocket protocol.

#![forbid(unsafe_code)]

use std::fmt;
use std::future::Future;
use std::io;
use std::net::IpAddr;
use std::time::Duration;

use base64::Engine;
use sws_compression::{
    client_offer_header, negotiate_client, DeflateContext, DeflateOptions, NegotiationError,
};
use sws_core::{ConnectionConfig, ConnectionHandle, Event, Role};
use sws_transport::http::{
    build_upgrade_request, compute_accept_key, generate_client_key, parse_response, HttpResponse,
    DEFAULT_MAX_HEADER_SIZE,
};
use sws_transport::{
    build_client_config, connect_tcp, proxy_connect, Family, ProxyError, ProxyTarget, Stream,
    TlsClientOptions,
};
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

/// Header names a caller may not override because the handshake owns them.
const RESERVED_HEADERS: &[&str] = &[
    "host",
    "upgrade",
    "connection",
    "sec-websocket-key",
    "sec-websocket-version",
    "sec-websocket-extensions",
    "sec-websocket-protocol",
    "content-length",
    "transfer-encoding",
];

/// Default number of redirects followed when `follow_redirects` is enabled.
pub const DEFAULT_MAX_REDIRECTS: usize = 10;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientUrl {
    pub secure: bool,
    pub host: String,
    pub port: u16,
    /// Request target including the query string.
    pub path: String,
    pub username: String,
    pub password: Option<String>,
}

impl ClientUrl {
    /// Value for the `Host` header.
    pub fn host_header(&self) -> String {
        let default = if self.secure { 443 } else { 80 };
        if self.port == default {
            self.host.clone()
        } else if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }

    pub fn origin(&self) -> String {
        format!(
            "{}://{}",
            if self.secure { "wss" } else { "ws" },
            self.host_header()
        )
    }
}

impl fmt::Display for ClientUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}{}", self.origin(), self.path)
    }
}

#[derive(Debug, Clone, Default)]
pub struct ClientOptions {
    /// Extra request headers. Reserved handshake headers are ignored.
    pub headers: Vec<(String, String)>,
    /// Subprotocols offered, in order of preference.
    pub protocols: Vec<String>,
    pub per_message_deflate: Option<DeflateOptions>,
    /// Overall limit for connect, TLS, proxy and the HTTP exchange.
    /// `None` disables the timeout (not recommended).
    pub handshake_timeout: Option<Duration>,
    pub follow_redirects: bool,
    pub max_redirects: usize,
    pub tls: TlsClientOptions,
    /// HTTP CONNECT proxy used for both `ws` and `wss` targets.
    pub proxy: Option<ProxyTarget>,
    pub local_address: Option<IpAddr>,
    pub family: Family,
    pub max_payload: usize,
    pub skip_utf8_validation: bool,
    /// `username:password` sent as a basic `Authorization` header.
    pub auth: Option<String>,
    pub origin: Option<String>,
}

impl ClientOptions {
    pub fn validate(&self) -> Result<(), ClientError> {
        if let Some(deflate) = &self.per_message_deflate {
            deflate.validate().map_err(ClientError::InvalidOption)?;
        }
        if self.follow_redirects && self.max_redirects == 0 {
            return Err(ClientError::InvalidOption(
                "maxRedirects must be at least 1 when followRedirects is enabled".into(),
            ));
        }
        for protocol in &self.protocols {
            if protocol.is_empty()
                || protocol.contains(',')
                || protocol.contains(char::is_whitespace)
            {
                return Err(ClientError::InvalidOption(format!(
                    "invalid subprotocol {protocol:?}"
                )));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Error)]
pub enum ClientError {
    #[error("Invalid URL: {0}")]
    InvalidUrl(String),
    #[error("Invalid URL: {0}\n\nThe URL must use the ws: or wss: protocol")]
    UnsupportedScheme(String),
    #[error("{0}")]
    InvalidOption(String),
    #[error("failed to connect: {0}")]
    Connect(#[from] sws_transport::stream::ConnectError),
    #[error("proxy error: {0}")]
    Proxy(#[from] ProxyError),
    #[error("TLS handshake failed: {0}")]
    Tls(String),
    #[error("handshake timed out")]
    Timeout,
    #[error("network error during handshake: {0}")]
    Io(#[from] io::Error),
    #[error("Unexpected server response: {status}")]
    UnexpectedStatus {
        status: u16,
        /// Headers of the response, for the `unexpected-response` event.
        headers: Vec<(String, String)>,
    },
    #[error("Invalid Sec-WebSocket-Accept header")]
    InvalidAcceptKey,
    #[error("Invalid {0} header")]
    InvalidHeader(&'static str),
    #[error("Server sent an invalid subprotocol")]
    InvalidProtocol,
    #[error("Too many redirects")]
    TooManyRedirects,
    #[error("Redirect without Location header")]
    RedirectWithoutLocation,
    #[error("{0}")]
    Negotiation(#[from] NegotiationError),
    #[error("connection closed before the handshake completed")]
    Closed,
}

/// Result of a successful handshake.
pub struct Connected {
    pub stream: Stream,
    /// Bytes the server sent after its HTTP response (rare; usually empty).
    pub leftover: Vec<u8>,
    pub deflate: Option<Box<DeflateContext>>,
    /// `Sec-WebSocket-Protocol` chosen by the server.
    pub protocol: Option<String>,
    /// Raw `Sec-WebSocket-Extensions` value describing the negotiated parameters.
    pub extensions: Option<String>,
    pub response_headers: Vec<(String, String)>,
    /// The URL finally connected to (after redirects).
    pub url: ClientUrl,
}

/// A connected client socket. Messages arrive on `events`; `completion`
/// resolves when the connection ends.
pub struct WebSocket {
    pub handle: ConnectionHandle,
    pub events: tokio::sync::mpsc::Receiver<Event>,
    pub completion: tokio::task::JoinHandle<sws_core::Completion>,
    /// Byte budget of the queued events: release every received event with
    /// [`sws_core::InboundBudget::release`] once its payload is no longer
    /// needed, otherwise the connection stalls after a few MiB.
    pub inbound: sws_core::InboundBudget,
    pub protocol: Option<String>,
    pub extensions: Option<String>,
}

impl fmt::Debug for WebSocket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebSocket")
            .field("handle", &self.handle)
            .field("protocol", &self.protocol)
            .field("extensions", &self.extensions)
            .finish()
    }
}

impl WebSocket {
    /// Connects and starts the protocol engine on the current Tokio runtime.
    pub async fn connect(url: &str, options: &ClientOptions) -> Result<Self, ClientError> {
        let connected = handshake(url, options).await?;
        let protocol = connected.protocol.clone();
        let extensions = connected.extensions.clone();
        let Spawned {
            handle,
            events,
            completion,
            inbound,
        } = into_socket(connected, options);
        Ok(WebSocket {
            handle,
            events,
            completion,
            inbound,
            protocol,
            extensions,
        })
    }
}

/// Turns a handshake result into a running connection on the current
/// Tokio runtime.
pub fn into_socket(connected: Connected, options: &ClientOptions) -> Spawned {
    let Connected {
        stream,
        leftover,
        deflate,
        ..
    } = connected;
    let config = ConnectionConfig {
        max_payload: if options.max_payload == 0 {
            sws_core::DEFAULT_MAX_PAYLOAD
        } else {
            options.max_payload
        },
        skip_utf8_validation: options.skip_utf8_validation,
        deflate,
        ..ConnectionConfig::default()
    };
    spawn_connection(stream, leftover, Role::Client, config)
}

/// Starts the protocol engine for an established stream. The bytes in
/// `leftover` were read together with the handshake and belong to the
/// WebSocket stream, so they are processed before anything else.
pub fn spawn_connection(
    stream: Stream,
    leftover: Vec<u8>,
    role: Role,
    config: ConnectionConfig,
) -> Spawned {
    // Plain TCP streams accept writes from any thread, which lets the
    // embedder write small frames without waking the engine; TLS streams
    // keep every write on the runtime (see `sws_core::connect_shared`).
    let direct = matches!(stream, sws_transport::Stream::Tcp(_));
    let (read, write) = tokio::io::split(stream);
    let (mut connection, handle) = if direct {
        let (writer, direct) = sws_core::share_writer(write);
        sws_core::connect_shared(read, writer, role, config, Some(direct))
    } else {
        sws_core::connect(read, write, role, config)
    };
    connection.push_initial_data(leftover);
    let inbound = connection.inbound_budget();
    let (tx, rx) = tokio::sync::mpsc::channel(connection.event_queue_capacity());
    let completion = tokio::spawn(connection.run(tx));
    Spawned {
        handle,
        events: rx,
        completion,
        inbound,
    }
}

/// A running connection: the API handle, the stream of received events and
/// the task that completes when the connection ends.
pub struct Spawned {
    pub handle: ConnectionHandle,
    pub events: tokio::sync::mpsc::Receiver<Event>,
    pub completion: tokio::task::JoinHandle<sws_core::Completion>,
    /// Budget of the events queued in `events`. The consumer releases each
    /// event with `inbound.release(event.payload_len())` after using it;
    /// until then its bytes count against the connection's inbound limit.
    pub inbound: sws_core::InboundBudget,
}

fn unexpected_status(response: &sws_transport::http::HttpResponse) -> ClientError {
    ClientError::UnexpectedStatus {
        status: response.status,
        headers: response
            .headers
            .iter()
            .map(|(name, value)| (name.to_owned(), value.to_owned()))
            .collect(),
    }
}

/// Parses a `ws://` or `wss://` URL.
pub fn parse_url(url: &str) -> Result<ClientUrl, ClientError> {
    let (scheme, rest) = url
        .split_once("://")
        .ok_or_else(|| ClientError::UnsupportedScheme(url.to_owned()))?;
    let secure = match scheme.to_ascii_lowercase().as_str() {
        "ws" => false,
        "wss" => true,
        _ => return Err(ClientError::UnsupportedScheme(url.to_owned())),
    };
    if rest.is_empty() || rest.chars().any(|c| c.is_control() || c == ' ') {
        return Err(ClientError::InvalidUrl(url.to_owned()));
    }
    let (authority, path) = match rest.find('/') {
        Some(index) => (&rest[..index], rest[index..].to_owned()),
        None => (rest, "/".to_owned()),
    };
    let (userinfo, host_port) = match authority.rsplit_once('@') {
        Some((userinfo, host_port)) => (Some(userinfo), host_port),
        None => (None, authority),
    };
    let (username, password) = match userinfo {
        Some(userinfo) => match userinfo.split_once(':') {
            Some((user, pass)) => (user.to_owned(), Some(pass.to_owned())),
            None => (userinfo.to_owned(), None),
        },
        None => (String::new(), None),
    };
    let (host, port) = split_host_port(host_port, if secure { 443 } else { 80 })
        .ok_or_else(|| ClientError::InvalidUrl(url.to_owned()))?;
    if host.is_empty() {
        return Err(ClientError::InvalidUrl(url.to_owned()));
    }
    let path = path.split('#').next().unwrap_or("/").to_owned();
    Ok(ClientUrl {
        secure,
        host: host.to_ascii_lowercase(),
        port,
        path,
        username,
        password,
    })
}

fn split_host_port(input: &str, default_port: u16) -> Option<(&str, u16)> {
    if let Some(rest) = input.strip_prefix('[') {
        let end = rest.find(']')?;
        let host = &rest[..end];
        let after = &rest[end + 1..];
        let port = match after.strip_prefix(':') {
            Some(port) => port.parse().ok()?,
            None if after.is_empty() => default_port,
            None => return None,
        };
        return Some((host, port));
    }
    match input.rsplit_once(':') {
        Some((host, port)) => Some((host, port.parse().ok()?)),
        None => Some((input, default_port)),
    }
}

/// Resolves a `Location` header against the current URL.
fn resolve_redirect(current: &ClientUrl, location: &str) -> Result<ClientUrl, ClientError> {
    if location.contains("://") {
        return parse_url(location);
    }
    if let Some(rest) = location.strip_prefix("//") {
        return parse_url(&format!(
            "{}://{}",
            if current.secure { "wss" } else { "ws" },
            rest
        ));
    }
    let path = if location.starts_with('/') {
        location.to_owned()
    } else {
        let base = current
            .path
            .rsplit_once('/')
            .map(|(prefix, _)| prefix)
            .unwrap_or("");
        format!("{base}/{location}")
    };
    let mut url = current.clone();
    url.path = path.split('#').next().unwrap_or("/").to_owned();
    Ok(url)
}

/// Performs the client handshake described by `options` against `url`.
pub async fn handshake(url: &str, options: &ClientOptions) -> Result<Connected, ClientError> {
    handshake_notifying(url, options, |_| std::future::ready(Ok(()))).await
}

/// Like [`handshake`], awaiting `on_redirect` with the absolute URL of every
/// redirect before the connection to it is made. An error from it aborts
/// the handshake, which is how an embedder lets its user stop following.
pub async fn handshake_notifying<F, Fut>(
    url: &str,
    options: &ClientOptions,
    on_redirect: F,
) -> Result<Connected, ClientError>
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = Result<(), ClientError>>,
{
    options.validate()?;
    let mut current = parse_url(url)?;
    let mut redirects_left = options.max_redirects.max(1);
    let mut headers = options.headers.clone();

    loop {
        let attempt = handshake_once(&current, options, &headers);
        let (response, stream, leftover, key) = match options.handshake_timeout {
            Some(timeout) => match tokio::time::timeout(timeout, attempt).await {
                Ok(result) => result?,
                Err(_) => return Err(ClientError::Timeout),
            },
            None => attempt.await?,
        };

        if response.status >= 300 && response.status < 400 {
            if !options.follow_redirects {
                return Err(unexpected_status(&response));
            }
            if redirects_left == 0 {
                return Err(ClientError::TooManyRedirects);
            }
            redirects_left -= 1;
            let location = response
                .headers
                .get("location")
                .ok_or(ClientError::RedirectWithoutLocation)?
                .to_owned();
            let next = resolve_redirect(&current, &location)?;
            drop(stream);
            if next.host != current.host || next.port != current.port {
                headers.retain(|(name, _)| {
                    let name = name.to_ascii_lowercase();
                    name != "authorization" && name != "cookie"
                });
            }
            on_redirect(next.to_string()).await?;
            current = next;
            continue;
        }

        if response.status != 101 {
            return Err(unexpected_status(&response));
        }
        let upgrade_ok = response
            .headers
            .get("upgrade")
            .map(|value| value.trim().eq_ignore_ascii_case("websocket"))
            .unwrap_or(false);
        if !upgrade_ok {
            return Err(ClientError::InvalidHeader("Upgrade"));
        }
        if !response.headers.contains_token("connection", "upgrade") {
            return Err(ClientError::InvalidHeader("Connection"));
        }
        let expected = compute_accept_key(&key);
        let accept = response
            .headers
            .get("sec-websocket-accept")
            .ok_or(ClientError::InvalidAcceptKey)?;
        if accept != expected {
            return Err(ClientError::InvalidAcceptKey);
        }
        let protocol = match response.headers.get("sec-websocket-protocol") {
            Some(protocol) if options.protocols.iter().any(|p| p == protocol) => {
                Some(protocol.to_owned())
            }
            Some(_) => return Err(ClientError::InvalidProtocol),
            None => None,
        };
        let (deflate, extensions) = match response.headers.get("sec-websocket-extensions") {
            Some(value) => {
                let options = options
                    .per_message_deflate
                    .as_ref()
                    .ok_or(NegotiationError(
                        "server enabled permessage-deflate without an offer",
                    ))?;
                let (context, header) = negotiate_client(value, options)?;
                (Some(Box::new(context)), Some(header))
            }
            None => (None, None),
        };
        let response_headers = response
            .headers
            .iter()
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect();
        return Ok(Connected {
            stream,
            leftover,
            deflate,
            protocol,
            extensions,
            response_headers,
            url: current,
        });
    }
}

async fn handshake_once(
    url: &ClientUrl,
    options: &ClientOptions,
    extra_headers: &[(String, String)],
) -> Result<(HttpResponse, Stream, Vec<u8>, String), ClientError> {
    let tcp = open_tunnel(url, options).await?;
    let stream = if url.secure {
        let config =
            build_client_config(&options.tls).map_err(|err| ClientError::Tls(err.to_string()))?;
        let connector = TlsConnector::from(std::sync::Arc::new(config));
        let name = rustls::pki_types::ServerName::try_from(url.host.clone())
            .map_err(|_| ClientError::InvalidUrl(url.host.clone()))?
            .to_owned();
        let tls = connector
            .connect(name, tcp)
            .await
            .map_err(|err| ClientError::Tls(err.to_string()))?;
        Stream::Tls(Box::new(tls))
    } else {
        Stream::Tcp(tcp)
    };
    let mut stream = stream;

    let key = generate_client_key();
    let mut headers: Vec<(String, String)> = extra_headers
        .iter()
        .filter(|(name, _)| !RESERVED_HEADERS.contains(&name.to_ascii_lowercase().as_str()))
        .cloned()
        .collect();
    if let Some(auth) = &options.auth {
        if !options
            .headers
            .iter()
            .any(|(name, _)| name.eq_ignore_ascii_case("authorization"))
        {
            let encoded = base64::engine::general_purpose::STANDARD.encode(auth);
            headers.push(("Authorization".to_owned(), format!("Basic {encoded}")));
        }
    } else if !url.username.is_empty() {
        let credentials = match &url.password {
            Some(password) => format!("{}:{}", url.username, password),
            None => url.username.clone(),
        };
        let encoded = base64::engine::general_purpose::STANDARD.encode(credentials);
        headers.push(("Authorization".to_owned(), format!("Basic {encoded}")));
    }
    if let Some(origin) = &options.origin {
        headers.push(("Origin".to_owned(), origin.clone()));
    }
    let extensions = options
        .per_message_deflate
        .as_ref()
        .map(client_offer_header);
    let request = build_upgrade_request(
        &url.path,
        &url.host_header(),
        &key,
        &headers,
        &options.protocols,
        extensions.as_deref(),
    );
    stream.write_all(&request).await?;

    let mut buf = Vec::with_capacity(2048);
    let mut chunk = [0u8; 4096];
    let response = loop {
        match parse_response(&buf, DEFAULT_MAX_HEADER_SIZE) {
            Ok(Some((response, len))) => {
                let leftover = buf.split_off(len);
                break (response, leftover);
            }
            Ok(None) => {}
            Err(err) => {
                return Err(ClientError::Io(io::Error::new(
                    io::ErrorKind::InvalidData,
                    err.to_string(),
                )))
            }
        }
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            return Err(ClientError::Closed);
        }
        buf.extend_from_slice(&chunk[..n]);
    };
    Ok((response.0, stream, response.1, key))
}

async fn open_tunnel(url: &ClientUrl, options: &ClientOptions) -> Result<TcpStream, ClientError> {
    let stream = match &options.proxy {
        Some(proxy) => {
            let mut stream = connect_tcp(
                &proxy.host,
                proxy.port,
                options.local_address,
                options.family,
            )
            .await?;
            proxy_connect(&mut stream, &url.host, url.port, proxy).await?;
            let _ = stream.set_nodelay(true);
            stream
        }
        None => connect_tcp(&url.host, url.port, options.local_address, options.family).await?,
    };
    Ok(stream)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options() -> ClientOptions {
        ClientOptions {
            handshake_timeout: Some(Duration::from_secs(5)),
            ..ClientOptions::default()
        }
    }

    #[test]
    fn parses_urls() {
        let url = parse_url("ws://example.com").unwrap();
        assert_eq!(
            (url.secure, url.host.as_str(), url.port, url.path.as_str()),
            (false, "example.com", 80, "/")
        );
        assert_eq!(url.host_header(), "example.com");
        let url = parse_url("wss://Example.org:8443/chat?room=1#frag").unwrap();
        assert_eq!(
            (url.secure, url.host.as_str(), url.port, url.path.as_str()),
            (true, "example.org", 8443, "/chat?room=1")
        );
        assert_eq!(url.host_header(), "example.org:8443");
        let url = parse_url("wss://user:pw@[::1]:444/x").unwrap();
        assert_eq!(
            (
                url.host.as_str(),
                url.port,
                url.username.as_str(),
                url.password.as_deref()
            ),
            ("::1", 444, "user", Some("pw"))
        );
        assert_eq!(url.host_header(), "[::1]:444");
        assert_eq!(url.to_string(), "wss://[::1]:444/x");
        assert!(parse_url("http://example.com").is_err());
        assert!(parse_url("example.com").is_err());
        assert!(parse_url("ws://").is_err());
        assert!(parse_url("ws://host:port").is_err());
        assert!(parse_url("ws://ho st").is_err());
    }

    #[test]
    fn resolves_redirects() {
        let base = parse_url("wss://a.example.com/x/y?z=1").unwrap();
        assert_eq!(
            resolve_redirect(&base, "ws://b.example.com")
                .unwrap()
                .to_string(),
            "ws://b.example.com/"
        );
        assert_eq!(resolve_redirect(&base, "/root").unwrap().path, "/root");
        assert_eq!(resolve_redirect(&base, "rel").unwrap().path, "/x/rel");
        assert_eq!(
            resolve_redirect(&base, "//c.example.com:9/p")
                .unwrap()
                .to_string(),
            "wss://c.example.com:9/p"
        );
    }

    #[test]
    fn validates_options() {
        assert!(options().validate().is_ok());
        let bad = ClientOptions {
            protocols: vec!["a, b".to_owned()],
            ..options()
        };
        assert!(bad.validate().is_err());
        let bad = ClientOptions {
            per_message_deflate: Some(DeflateOptions {
                client_max_window_bits: Some(20),
                ..DeflateOptions::default()
            }),
            ..options()
        };
        assert!(bad.validate().is_err());
    }

    /// Accepts one connection and answers with a canned HTTP response.
    async fn canned_server(response: &'static [u8]) -> (String, tokio::task::JoinHandle<String>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = read_request(&mut socket).await;
            socket.write_all(response).await.unwrap();
            request
        });
        (format!("ws://127.0.0.1:{}/", address.port()), task)
    }

    async fn read_request(socket: &mut tokio::net::TcpStream) -> String {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            let n = socket.read(&mut chunk).await.unwrap();
            assert!(n > 0, "client closed before sending the request");
            buf.extend_from_slice(&chunk[..n]);
            if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                return String::from_utf8_lossy(&buf).to_string();
            }
        }
    }

    fn accept_for(request: &str) -> Vec<u8> {
        let key = request
            .lines()
            .find_map(|line| line.strip_prefix("Sec-WebSocket-Key: "))
            .unwrap()
            .trim();
        format!("HTTP/1.1 101 Switching Protocols\r\nUpgrade: WebSocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\n\r\n", compute_accept_key(key)).into_bytes()
    }

    #[tokio::test]
    async fn completes_handshake_and_exchanges_messages() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = read_request(&mut socket).await;
            socket.write_all(&accept_for(&request)).await.unwrap();
            // Echo one masked text frame from the client as an unmasked frame.
            let mut header = [0u8; 2];
            socket.read_exact(&mut header).await.unwrap();
            let len = (header[1] & 0x7F) as usize;
            let mut rest = vec![0u8; 4 + len];
            socket.read_exact(&mut rest).await.unwrap();
            let key = [rest[0], rest[1], rest[2], rest[3]];
            for (i, byte) in rest[4..].iter_mut().enumerate() {
                *byte ^= key[i % 4];
            }
            let mut frame = vec![0x81, len as u8];
            frame.extend_from_slice(&rest[4..]);
            socket.write_all(&frame).await.unwrap();
            // Read the client's close frame and answer with our own. The whole
            // frame has to be drained first: closing a socket that still has
            // unread data sends an RST on Windows, which would discard the
            // close frame and turn the handshake into an abnormal close.
            let mut close = [0u8; 2];
            tokio::time::timeout(Duration::from_secs(5), socket.read_exact(&mut close))
                .await
                .unwrap()
                .unwrap();
            let mask = if close[1] & 0x80 != 0 { 4 } else { 0 };
            let mut payload = vec![0u8; mask + (close[1] & 0x7F) as usize];
            socket.read_exact(&mut payload).await.unwrap();
            socket.write_all(&[0x88, 0x02, 0x03, 0xE8]).await.unwrap();
            request
        });
        let mut ws = WebSocket::connect(
            &format!("ws://127.0.0.1:{}/chat", address.port()),
            &options(),
        )
        .await
        .unwrap();
        ws.handle
            .send(bytes::Bytes::from_static(b"hello"), false, true, None, None)
            .unwrap();
        let event = tokio::time::timeout(Duration::from_secs(5), ws.events.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(event, Event::Message(sws_core::Message { data, binary: false }) if data == b"hello")
        );
        ws.handle.close(Some(1000), String::new());
        let completion = tokio::time::timeout(Duration::from_secs(5), ws.completion)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(completion.code, 1000);
        let request = server.await.unwrap();
        assert!(request.starts_with("GET /chat HTTP/1.1\r\n"));
        assert!(request.contains(&format!("Host: 127.0.0.1:{}\r\n", address.port())));
        assert!(request.contains("Sec-WebSocket-Version: 13\r\n"));
        assert!(!request.contains("Sec-WebSocket-Extensions"));
        assert!(!request.contains("Sec-WebSocket-Protocol"));
    }

    #[tokio::test]
    async fn sends_headers_protocols_origin_and_auth() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = read_request(&mut socket).await;
            let mut response = accept_for(&request);
            response.splice(
                response.len() - 2..response.len() - 2,
                "Sec-WebSocket-Protocol: chat\r\nSec-WebSocket-Extensions: permessage-deflate; client_max_window_bits\r\n".to_owned().into_bytes(),
            );
            socket.write_all(&response).await.unwrap();
            request
        });
        let opts = ClientOptions {
            headers: vec![
                ("X-Custom".to_owned(), "1".to_owned()),
                ("Host".to_owned(), "evil".to_owned()),
                ("Upgrade".to_owned(), "frob".to_owned()),
            ],
            protocols: vec!["chat".to_owned(), "superchat".to_owned()],
            origin: Some("https://example.org".to_owned()),
            auth: Some("user:pass".to_owned()),
            per_message_deflate: Some(DeflateOptions::default()),
            ..options()
        };
        let ws = WebSocket::connect(
            &format!("ws://user%40x:p@127.0.0.1:{}/", address.port()),
            &opts,
        )
        .await
        .unwrap();
        assert_eq!(ws.protocol.as_deref(), Some("chat"));
        assert_eq!(ws.extensions.as_deref(), Some("permessage-deflate"));
        let request = server.await.unwrap();
        assert!(
            request.contains("sec-websocket-protocol: chat, superchat\r\n")
                || request.contains("Sec-WebSocket-Protocol: chat, superchat\r\n"),
            "{request}"
        );
        assert!(request
            .contains("Sec-WebSocket-Extensions: permessage-deflate; client_max_window_bits\r\n"));
        assert!(request.contains("X-Custom: 1\r\n"));
        assert!(request.contains("Origin: https://example.org\r\n"));
        assert!(request.contains("Authorization: Basic dXNlcjpwYXNz\r\n"));
        assert!(
            !request.contains("Host: evil"),
            "Host must not be overridable"
        );
        assert!(
            !request.contains("Upgrade: frob"),
            "Upgrade must not be overridable"
        );
        ws.handle.terminate();
        ws.completion.await.unwrap();
    }

    #[tokio::test]
    async fn rejects_invalid_handshakes() {
        // Wrong accept key.
        let (url, task) = canned_server(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: wrong\r\n\r\n").await;
        assert!(matches!(
            handshake(&url, &options()).await,
            Err(ClientError::InvalidAcceptKey)
        ));
        task.await.unwrap();
        // Missing Upgrade header.
        let (url, task) = canned_server(b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: x\r\n\r\n").await;
        assert!(matches!(
            handshake(&url, &options()).await,
            Err(ClientError::InvalidHeader("Upgrade"))
        ));
        task.await.unwrap();
        // Non-101 status.
        let (url, task) =
            canned_server(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n").await;
        assert!(matches!(
            handshake(&url, &options()).await,
            Err(ClientError::UnexpectedStatus { status: 403, .. })
        ));
        task.await.unwrap();
        // Server picks a protocol we did not offer.
        let (url, task) =
            canned_server(b"HTTP/1.1 200 OK\r\nLocation: /elsewhere\r\nContent-Length: 0\r\n\r\n")
                .await;
        assert!(matches!(
            handshake(&url, &options()).await,
            Err(ClientError::UnexpectedStatus { status: 200, .. })
        ));
        task.await.unwrap();
        // Handshake timeout.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let silent = tokio::spawn(async move {
            let (_socket, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(10)).await;
        });
        let opts = ClientOptions {
            handshake_timeout: Some(Duration::from_millis(100)),
            ..options()
        };
        assert!(matches!(
            handshake(&format!("ws://127.0.0.1:{}/", address.port()), &opts).await,
            Err(ClientError::Timeout)
        ));
        silent.abort();
    }

    #[tokio::test]
    async fn follows_redirects_and_drops_credentials_across_hosts() {
        let target = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target_port = target.local_addr().unwrap().port();
        let redirector = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let redirect_port = redirector.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut socket, _) = redirector.accept().await.unwrap();
            let mut buf = vec![0u8; 8192];
            let _ = socket.read(&mut buf).await.unwrap();
            let response = format!("HTTP/1.1 302 Found\r\nLocation: ws://127.0.0.1:{target_port}/moved\r\nContent-Length: 0\r\n\r\n");
            socket.write_all(response.as_bytes()).await.unwrap();
        });
        let target_task = tokio::spawn(async move {
            let (mut socket, _) = target.accept().await.unwrap();
            let request = read_request(&mut socket).await;
            socket.write_all(&accept_for(&request)).await.unwrap();
            request
        });
        let opts = ClientOptions {
            follow_redirects: true,
            max_redirects: 5,
            headers: vec![
                ("Authorization".to_owned(), "Bearer x".to_owned()),
                ("Cookie".to_owned(), "c=1".to_owned()),
                ("X-Keep".to_owned(), "1".to_owned()),
            ],
            ..options()
        };
        let connected = handshake(&format!("ws://127.0.0.1:{redirect_port}/"), &opts)
            .await
            .unwrap();
        assert_eq!(connected.url.path, "/moved");
        let request = target_task.await.unwrap();
        assert!(request.starts_with("GET /moved HTTP/1.1\r\n"), "{request}");
        assert!(!request.contains("Authorization"), "{request}");
        assert!(!request.contains("Cookie"), "{request}");
        assert!(request.contains("X-Keep: 1"), "{request}");
        drop(connected);

        // Same-host redirect keeps credentials.
        let redirector = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = redirector.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut a, _) = redirector.accept().await.unwrap();
            let mut buf = vec![0u8; 8192];
            let _ = a.read(&mut buf).await.unwrap();
            a.write_all(
                b"HTTP/1.1 301 Moved Permanently\r\nLocation: /same\r\nContent-Length: 0\r\n\r\n",
            )
            .await
            .unwrap();
            let (mut b, _) = redirector.accept().await.unwrap();
            let request = read_request(&mut b).await;
            b.write_all(&accept_for(&request)).await.unwrap();
        });
        let connected = handshake(&format!("ws://127.0.0.1:{port}/"), &opts)
            .await
            .unwrap();
        assert_eq!(connected.url.path, "/same");
        // Without followRedirects the 3xx is an error.
        let (url, task) =
            canned_server(b"HTTP/1.1 302 Found\r\nLocation: /x\r\nContent-Length: 0\r\n\r\n").await;
        assert!(matches!(
            handshake(&url, &options()).await,
            Err(ClientError::UnexpectedStatus { status: 302, .. })
        ));
        task.await.unwrap();
        // Redirect loops are bounded.
        let opts = ClientOptions {
            follow_redirects: true,
            max_redirects: 2,
            ..opts.clone()
        };
        let (url, _) = canned_server(
            b"HTTP/1.1 302 Found\r\nLocation: ws://127.0.0.1:1/loop\r\nContent-Length: 0\r\n\r\n",
        )
        .await;
        assert!(matches!(
            handshake(&url, &opts).await,
            Err(ClientError::TooManyRedirects | ClientError::Connect(_))
        ));
    }

    #[tokio::test]
    async fn connects_through_http_connect_proxy() {
        // The "proxy" answers CONNECT and then behaves as the target server.
        let proxy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_port = proxy.local_addr().unwrap().port();
        let target_port = 8080;
        let server = tokio::spawn(async move {
            let (mut client, _) = proxy.accept().await.unwrap();
            let connect = read_request(&mut client).await;
            client
                .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
                .await
                .unwrap();
            let request = read_request(&mut client).await;
            client.write_all(&accept_for(&request)).await.unwrap();
            (connect, request)
        });
        let opts = ClientOptions {
            proxy: Some(ProxyTarget {
                host: "127.0.0.1".to_owned(),
                port: proxy_port,
                credentials: Some(("u".to_owned(), "p".to_owned())),
            }),
            ..options()
        };
        let ws = WebSocket::connect(&format!("ws://example.test:{target_port}/via-proxy"), &opts)
            .await
            .unwrap();
        let (connect, request) = server.await.unwrap();
        assert!(
            connect.starts_with(&format!("CONNECT example.test:{target_port} HTTP/1.1\r\n")),
            "{connect}"
        );
        assert!(
            connect.contains("Proxy-Authorization: Basic dTpw\r\n"),
            "{connect}"
        );
        assert!(
            request.starts_with("GET /via-proxy HTTP/1.1\r\n"),
            "{request}"
        );
        ws.handle.terminate();
        ws.completion.await.unwrap();

        // A proxy that refuses the tunnel yields a proxy error.
        let proxy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_port = proxy.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut client, _) = proxy.accept().await.unwrap();
            let _ = read_request(&mut client).await;
            client
                .write_all(b"HTTP/1.1 407 Proxy Authentication Required\r\n\r\n")
                .await
                .unwrap();
        });
        let opts = ClientOptions {
            proxy: Some(ProxyTarget {
                host: "127.0.0.1".to_owned(),
                port: proxy_port,
                credentials: None,
            }),
            ..options()
        };
        let result = WebSocket::connect(&format!("ws://example.test:{target_port}/"), &opts).await;
        assert!(
            matches!(result, Err(ClientError::Proxy(ProxyError::Rejected(407)))),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn rejects_unused_port_quickly() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let result = WebSocket::connect(&format!("ws://127.0.0.1:{port}/"), &options()).await;
        assert!(matches!(result, Err(ClientError::Connect(_))));
    }
}
