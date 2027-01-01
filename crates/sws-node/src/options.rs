//! Option structures shared with the JavaScript layer.

use std::time::Duration;

use napi::bindgen_prelude::*;
use napi_derive::napi;
use sws_compression::DeflateOptions;
use sws_transport::{Family, ProxyTarget, TlsClientOptions, TlsServerOptions};

#[napi(object)]
#[derive(Clone)]
pub struct JsDeflateOptions {
    pub threshold: Option<f64>,
    pub client_no_context_takeover: Option<bool>,
    pub server_no_context_takeover: Option<bool>,
    pub client_max_window_bits: Option<f64>,
    pub server_max_window_bits: Option<f64>,
}

impl JsDeflateOptions {
    pub fn to_deflate_options(&self) -> Result<DeflateOptions> {
        let options = DeflateOptions {
            threshold: self
                .threshold
                .map(|v| v.max(0.0) as usize)
                .unwrap_or(sws_compression::DEFAULT_THRESHOLD),
            client_no_context_takeover: self.client_no_context_takeover.unwrap_or(false),
            server_no_context_takeover: self.server_no_context_takeover.unwrap_or(false),
            client_max_window_bits: self.client_max_window_bits.map(|v| v as u8),
            server_max_window_bits: self.server_max_window_bits.map(|v| v as u8),
        };
        options.validate().map_err(|reason| {
            Error::new(Status::InvalidArg, format!("perMessageDeflate: {reason}"))
        })?;
        Ok(options)
    }
}

#[napi(object)]
#[derive(Clone)]
pub struct JsHeader {
    pub name: String,
    pub value: String,
}

#[napi(object)]
#[derive(Clone)]
pub struct JsTlsOptions {
    /// PEM encoded certificates.
    pub ca: Vec<String>,
    pub reject_unauthorized: Option<bool>,
}

#[napi(object)]
#[derive(Clone)]
pub struct JsClientOptions {
    pub headers: Vec<JsHeader>,
    pub protocols: Vec<String>,
    pub per_message_deflate: Option<JsDeflateOptions>,
    /// Milliseconds; `None` disables the handshake timeout.
    pub handshake_timeout: Option<f64>,
    pub follow_redirects: Option<bool>,
    pub max_redirects: Option<f64>,
    pub tls: Option<JsTlsOptions>,
    /// `http://[user:pass@]host:port` of an HTTP CONNECT proxy.
    pub proxy: Option<String>,
    pub local_address: Option<String>,
    /// 4, 6 or 0 (any).
    pub family: Option<f64>,
    pub max_payload: Option<f64>,
    pub skip_utf8_validation: Option<bool>,
    /// Answer pings automatically (default).
    pub auto_pong: Option<bool>,
    pub max_pending_auto_pongs: Option<f64>,
    pub max_fragments: Option<f64>,
    /// Milliseconds to wait for the peer's close frame.
    pub close_timeout: Option<f64>,
    pub auth: Option<String>,
    pub origin: Option<String>,
    pub write_buffer_limit: Option<f64>,
    /// Milliseconds.
    pub write_timeout: Option<f64>,
    /// Milliseconds; closes idle connections with code 1001.
    pub idle_timeout: Option<f64>,
    /// Milliseconds between heartbeat pings (0 disables).
    pub heartbeat_interval: Option<f64>,
    /// Milliseconds to wait for a heartbeat answer.
    pub heartbeat_timeout: Option<f64>,
}

fn duration_ms(value: Option<f64>) -> Option<Duration> {
    value
        .filter(|v| *v > 0.0)
        .map(|v| Duration::from_millis(v.max(1.0) as u64))
}

pub fn parse_proxy(spec: &str) -> Result<ProxyTarget> {
    let (scheme, rest) = spec.split_once("://").ok_or_else(|| {
        Error::new(
            Status::InvalidArg,
            format!("proxy must be a URL, got {spec:?}"),
        )
    })?;
    if !scheme.eq_ignore_ascii_case("http") {
        return Err(Error::new(
            Status::InvalidArg,
            "only http:// proxies are supported (HTTPS proxies are not)",
        ));
    }
    let authority = rest.split('/').next().unwrap_or("");
    let (userinfo, host_port) = match authority.rsplit_once('@') {
        Some((userinfo, host_port)) => (Some(userinfo), host_port),
        None => (None, authority),
    };
    let credentials = userinfo.map(|info| match info.split_once(':') {
        Some((user, pass)) => (user.to_owned(), pass.to_owned()),
        None => (info.to_owned(), String::new()),
    });
    let (host, port) = match host_port.rsplit_once(':') {
        Some((host, port)) => (
            host.trim_matches(['[', ']']).to_owned(),
            port.parse::<u16>()
                .map_err(|_| Error::new(Status::InvalidArg, "invalid proxy port"))?,
        ),
        None => (host_port.to_owned(), 80),
    };
    if host.is_empty() {
        return Err(Error::new(Status::InvalidArg, "proxy host is missing"));
    }
    Ok(ProxyTarget {
        host,
        port,
        credentials,
    })
}

impl JsClientOptions {
    pub fn to_client_options(&self) -> Result<sws_client::ClientOptions> {
        let mut headers: Vec<(String, String)> = Vec::new();
        for header in &self.headers {
            if header.name.contains(['\r', '\n']) || header.value.contains(['\r', '\n']) {
                return Err(Error::new(
                    Status::InvalidArg,
                    "header names and values must not contain CR or LF",
                ));
            }
            headers.push((header.name.clone(), header.value.clone()));
        }
        Ok(sws_client::ClientOptions {
            headers,
            protocols: self.protocols.clone(),
            per_message_deflate: match &self.per_message_deflate {
                Some(options) => Some(options.to_deflate_options()?),
                None => None,
            },
            handshake_timeout: duration_ms(self.handshake_timeout),
            follow_redirects: self.follow_redirects.unwrap_or(false),
            max_redirects: self
                .max_redirects
                .map(|v| v.max(1.0) as usize)
                .unwrap_or(sws_client::DEFAULT_MAX_REDIRECTS),
            tls: TlsClientOptions {
                ca_certificates: self
                    .tls
                    .as_ref()
                    .map(|tls| tls.ca.clone())
                    .unwrap_or_default(),
                reject_unauthorized: self
                    .tls
                    .as_ref()
                    .and_then(|tls| tls.reject_unauthorized)
                    .unwrap_or(true),
            },
            proxy: match &self.proxy {
                Some(proxy) if !proxy.is_empty() => Some(parse_proxy(proxy)?),
                _ => None,
            },
            local_address: match &self.local_address {
                Some(address) if !address.is_empty() => Some(address.parse().map_err(|_| {
                    Error::new(
                        Status::InvalidArg,
                        format!("invalid localAddress {address:?}"),
                    )
                })?),
                _ => None,
            },
            family: match self.family.unwrap_or(0.0) as u8 {
                4 => Family::Ipv4Only,
                6 => Family::Ipv6Only,
                _ => Family::Any,
            },
            max_payload: self
                .max_payload
                .map(|v| v.max(0.0) as usize)
                .unwrap_or(sws_core::DEFAULT_MAX_PAYLOAD),
            skip_utf8_validation: self.skip_utf8_validation.unwrap_or(false),
            auth: self.auth.clone().filter(|auth| !auth.is_empty()),
            origin: self.origin.clone().filter(|origin| !origin.is_empty()),
        })
    }

    pub fn connection_config(
        &self,
        deflate: Option<Box<sws_compression::DeflateContext>>,
    ) -> sws_core::ConnectionConfig {
        sws_core::ConnectionConfig {
            max_payload: self
                .max_payload
                .map(|v| v.max(0.0) as usize)
                .unwrap_or(sws_core::DEFAULT_MAX_PAYLOAD),
            skip_utf8_validation: self.skip_utf8_validation.unwrap_or(false),
            write_buffer_limit: self
                .write_buffer_limit
                .map(|v| v.max(1024.0) as usize)
                .unwrap_or(sws_core::DEFAULT_WRITE_BUFFER_LIMIT),
            write_timeout: duration_ms(self.write_timeout)
                .unwrap_or(sws_core::DEFAULT_WRITE_TIMEOUT),
            idle_timeout: duration_ms(self.idle_timeout),
            heartbeat: heartbeat(self.heartbeat_interval, self.heartbeat_timeout),
            deflate,
            auto_pong: self.auto_pong.unwrap_or(true),
            max_pending_auto_pongs: self
                .max_pending_auto_pongs
                .map(|v| v.max(0.0) as usize)
                .unwrap_or(sws_core::DEFAULT_MAX_PENDING_AUTO_PONGS),
            max_fragments: self
                .max_fragments
                .map(|v| v.max(1.0) as u32)
                .unwrap_or(sws_core::DEFAULT_MAX_FRAGMENTS),
            close_timeout: duration_ms(self.close_timeout)
                .unwrap_or(sws_core::DEFAULT_CLOSE_TIMEOUT),
            ..sws_core::ConnectionConfig::default()
        }
    }
}

fn heartbeat(interval: Option<f64>, timeout: Option<f64>) -> Option<sws_core::Heartbeat> {
    let interval = duration_ms(interval)?;
    let timeout = duration_ms(timeout).unwrap_or(interval);
    Some(sws_core::Heartbeat {
        interval,
        timeout: timeout.max(interval),
    })
}

#[napi(object)]
#[derive(Clone)]
pub struct JsServerTlsOptions {
    /// PEM encoded certificate chain.
    pub cert: String,
    /// PEM encoded private key.
    pub key: String,
}

#[napi(object)]
pub struct JsServerOptions {
    pub host: Option<String>,
    /// Port to listen on. `None` selects `noServer` mode (upgrades arrive
    /// through `handleUpgrade`).
    pub port: Option<f64>,
    pub backlog: Option<f64>,
    pub path: Option<String>,
    pub max_payload: Option<f64>,
    pub per_message_deflate: Option<JsDeflateOptions>,
    pub max_connections: Option<f64>,
    pub max_pending: Option<f64>,
    /// Milliseconds to receive the HTTP request head.
    pub handshake_timeout: Option<f64>,
    pub decision_timeout: Option<f64>,
    pub max_header_size: Option<f64>,
    pub headers: Vec<JsHeader>,
    pub tls: Option<JsServerTlsOptions>,
    pub skip_utf8_validation: Option<bool>,
    pub auto_pong: Option<bool>,
    pub max_pending_auto_pongs: Option<f64>,
    pub max_fragments: Option<f64>,
    /// Milliseconds to wait for the peer's close frame after `close()`.
    pub close_timeout: Option<f64>,
    pub write_buffer_limit: Option<f64>,
    pub write_timeout: Option<f64>,
    pub idle_timeout: Option<f64>,
    pub heartbeat_interval: Option<f64>,
    pub heartbeat_timeout: Option<f64>,
}

impl JsServerOptions {
    pub fn to_server_options(&self) -> Result<sws_server::ServerOptions> {
        let mut headers = Vec::new();
        for header in &self.headers {
            if header.name.contains(['\r', '\n']) || header.value.contains(['\r', '\n']) {
                return Err(Error::new(
                    Status::InvalidArg,
                    "header names and values must not contain CR or LF",
                ));
            }
            headers.push((header.name.clone(), header.value.clone()));
        }
        let options = sws_server::ServerOptions {
            host: self.host.clone().unwrap_or_else(|| "0.0.0.0".to_owned()),
            port: self.port.map(|v| v.max(0.0) as u16).unwrap_or(0),
            backlog: self.backlog.map(|v| v.max(1.0) as u32).unwrap_or(1024),
            path: self.path.clone().filter(|path| !path.is_empty()),
            max_payload: self
                .max_payload
                .map(|v| v.max(0.0) as usize)
                .unwrap_or(sws_core::DEFAULT_MAX_PAYLOAD),
            per_message_deflate: match &self.per_message_deflate {
                Some(options) => Some(options.to_deflate_options()?),
                None => None,
            },
            max_connections: self
                .max_connections
                .map(|v| v.max(0.0) as usize)
                .unwrap_or(0),
            max_pending: self
                .max_pending
                .map(|v| v.max(1.0) as usize)
                .unwrap_or(sws_server::DEFAULT_MAX_PENDING),
            handshake_timeout: duration_ms(self.handshake_timeout)
                .unwrap_or(sws_server::DEFAULT_HANDSHAKE_TIMEOUT),
            decision_timeout: duration_ms(self.decision_timeout)
                .unwrap_or(sws_server::DEFAULT_DECISION_TIMEOUT),
            max_header_size: self
                .max_header_size
                .map(|v| v.max(1024.0) as usize)
                .unwrap_or(sws_transport::http::DEFAULT_MAX_HEADER_SIZE),
            headers,
            tls: self.tls.as_ref().map(|tls| TlsServerOptions {
                certificate: tls.cert.clone(),
                private_key: tls.key.clone(),
            }),
            connection: sws_server::ConnectionTuning {
                skip_utf8_validation: self.skip_utf8_validation.unwrap_or(false),
                auto_pong: self.auto_pong.unwrap_or(true),
                max_pending_auto_pongs: self
                    .max_pending_auto_pongs
                    .map(|v| v.max(0.0) as usize)
                    .unwrap_or(sws_core::DEFAULT_MAX_PENDING_AUTO_PONGS),
                max_fragments: self
                    .max_fragments
                    .map(|v| v.max(1.0) as u32)
                    .unwrap_or(sws_core::DEFAULT_MAX_FRAGMENTS),
                close_timeout: duration_ms(self.close_timeout)
                    .unwrap_or(sws_core::DEFAULT_CLOSE_TIMEOUT),
                write_buffer_limit: self
                    .write_buffer_limit
                    .map(|v| v.max(1024.0) as usize)
                    .unwrap_or(sws_core::DEFAULT_WRITE_BUFFER_LIMIT),
                write_timeout: duration_ms(self.write_timeout)
                    .unwrap_or(sws_core::DEFAULT_WRITE_TIMEOUT),
                idle_timeout: duration_ms(self.idle_timeout),
                heartbeat: heartbeat(self.heartbeat_interval, self.heartbeat_timeout),
            },
        };
        options
            .validate()
            .map_err(|err| Error::new(Status::InvalidArg, err.to_string()))?;
        Ok(options)
    }
}
