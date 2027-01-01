//! HTTP CONNECT proxy tunnelling for WebSocket clients.

use std::io;

use base64::Engine;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::http::{parse_response, DEFAULT_MAX_HEADER_SIZE};

/// An HTTP proxy that supports `CONNECT` tunnelling.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProxyTarget {
    pub host: String,
    pub port: u16,
    /// Optional `username:password` sent as `Proxy-Authorization: Basic ...`.
    pub credentials: Option<(String, String)>,
}

#[derive(Debug, thiserror::Error)]
pub enum ProxyError {
    #[error("proxy rejected the CONNECT request with status {0}")]
    Rejected(u16),
    #[error("invalid response from proxy")]
    BadResponse,
    #[error("proxy response too large")]
    TooLarge,
    #[error("proxy connection failed: {0}")]
    Io(#[from] io::Error),
}

/// Sends a `CONNECT host:port` request through `stream` and waits for the
/// proxy to establish the tunnel. After this call `stream` carries raw bytes
/// to the target.
pub async fn proxy_connect(
    stream: &mut TcpStream,
    target_host: &str,
    target_port: u16,
    proxy: &ProxyTarget,
) -> Result<(), ProxyError> {
    let authority = if target_host.contains(':') {
        format!("[{target_host}]:{target_port}")
    } else {
        format!("{target_host}:{target_port}")
    };
    let mut request = format!(
        "CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\nProxy-Connection: keep-alive\r\n"
    );
    if let Some((user, password)) = &proxy.credentials {
        let encoded =
            base64::engine::general_purpose::STANDARD.encode(format!("{user}:{password}"));
        request.push_str(&format!("Proxy-Authorization: Basic {encoded}\r\n"));
    }
    request.push_str("\r\n");
    stream.write_all(request.as_bytes()).await?;

    let mut buf = Vec::with_capacity(1024);
    let mut chunk = [0u8; 1024];
    loop {
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            return Err(ProxyError::BadResponse);
        }
        buf.extend_from_slice(&chunk[..n]);
        match parse_response(&buf, DEFAULT_MAX_HEADER_SIZE) {
            Ok(Some((response, _))) => {
                if (200..300).contains(&response.status) {
                    return Ok(());
                }
                return Err(ProxyError::Rejected(response.status));
            }
            Ok(None) => {
                if buf.len() > DEFAULT_MAX_HEADER_SIZE {
                    return Err(ProxyError::TooLarge);
                }
            }
            Err(_) => return Err(ProxyError::BadResponse),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn tunnel_is_established_on_2xx_and_rejected_otherwise() {
        for (status_line, ok) in [
            ("HTTP/1.1 200 Connection established\r\n\r\n", true),
            ("HTTP/1.1 407 Proxy Authentication Required\r\n\r\n", false),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 512];
                let n = socket.read(&mut buf).await.unwrap();
                let text = String::from_utf8_lossy(&buf[..n]).to_string();
                socket.write_all(status_line.as_bytes()).await.unwrap();
                text
            });
            let mut stream = TcpStream::connect(address).await.unwrap();
            let proxy = ProxyTarget {
                host: "proxy".into(),
                port: 8080,
                credentials: Some(("u".into(), "p".into())),
            };
            let result = proxy_connect(&mut stream, "example.com", 443, &proxy).await;
            assert_eq!(result.is_ok(), ok, "{status_line}");
            let text = server.await.unwrap();
            assert!(text.starts_with("CONNECT example.com:443 HTTP/1.1\r\n"));
            assert!(
                text.contains("Proxy-Authorization: Basic dTpw\r\n"),
                "{text}"
            );
        }
    }
}
