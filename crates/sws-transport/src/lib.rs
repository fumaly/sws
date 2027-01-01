//! TCP, TLS and HTTP upgrade plumbing for SWS.
//!
//! The crate provides a unified [`Stream`] over plain TCP and TLS sockets, the
//! HTTP/1.1 pieces needed for the WebSocket handshake (parsing upgrade
//! requests and responses, building them, validating them, computing the
//! `Sec-WebSocket-Accept` key), and HTTP CONNECT proxy tunnelling. The
//! WebSocket protocol itself lives in `sws-core`.

#![forbid(unsafe_code)]

pub mod http;
pub mod proxy;
pub mod stream;
pub mod tls;

pub use http::{
    build_error_response, build_handshake_response, build_upgrade_request, compute_accept_key,
    parse_request, parse_response, validate_upgrade_request, HttpHeaders, HttpParseError,
    HttpRequest, HttpResponse, Rejection,
};
pub use proxy::{proxy_connect, ProxyError, ProxyTarget};
pub use stream::{connect_tcp, Family, Stream};
pub use tls::{
    build_client_config, build_server_config, TlsClientOptions, TlsError, TlsServerOptions,
};
