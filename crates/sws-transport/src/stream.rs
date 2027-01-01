//! Socket streams used by the WebSocket engine.

use std::io;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{lookup_host, TcpStream};

/// A connection-oriented byte stream: plain TCP or TLS.
///
/// The WebSocket engine is generic over `AsyncRead + AsyncWrite`, so this
/// enum is only a convenience for the client and server crates.
/// A connection-oriented byte stream: plain TCP or TLS.
///
/// The WebSocket engine is generic over `AsyncRead + AsyncWrite`, so this
/// enum is only a convenience for the client and server crates. TLS streams
/// are boxed because the session state is large.
#[derive(Debug)]
pub enum Stream {
    Tcp(TcpStream),
    /// TLS established by a client (`tokio_rustls::TlsConnector`).
    Tls(Box<ClientTlsStream>),
    /// TLS established by a server (`tokio_rustls::TlsAcceptor`).
    TlsServer(Box<ServerTlsStream>),
}

type ClientTlsStream = tokio_rustls::client::TlsStream<TcpStream>;
type ServerTlsStream = tokio_rustls::server::TlsStream<TcpStream>;

impl Stream {
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        match self {
            Stream::Tcp(stream) => stream.peer_addr(),
            Stream::Tls(stream) => stream.get_ref().0.peer_addr(),
            Stream::TlsServer(stream) => stream.get_ref().0.peer_addr(),
        }
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        match self {
            Stream::Tcp(stream) => stream.local_addr(),
            Stream::Tls(stream) => stream.get_ref().0.local_addr(),
            Stream::TlsServer(stream) => stream.get_ref().0.local_addr(),
        }
    }

    pub fn is_tls(&self) -> bool {
        matches!(self, Stream::Tls(_) | Stream::TlsServer(_))
    }
}

impl From<TcpStream> for Stream {
    fn from(stream: TcpStream) -> Self {
        Stream::Tcp(stream)
    }
}

impl From<ClientTlsStream> for Stream {
    fn from(stream: ClientTlsStream) -> Self {
        Stream::Tls(Box::new(stream))
    }
}

impl From<ServerTlsStream> for Stream {
    fn from(stream: ServerTlsStream) -> Self {
        Stream::TlsServer(Box::new(stream))
    }
}

impl AsyncRead for Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match &mut *self {
            Stream::Tcp(stream) => Pin::new(stream).poll_read(cx, buf),
            Stream::Tls(stream) => Pin::new(stream.as_mut()).poll_read(cx, buf),
            Stream::TlsServer(stream) => Pin::new(stream.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match &mut *self {
            Stream::Tcp(stream) => Pin::new(stream).poll_write(cx, buf),
            Stream::Tls(stream) => Pin::new(stream.as_mut()).poll_write(cx, buf),
            Stream::TlsServer(stream) => Pin::new(stream.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut *self {
            Stream::Tcp(stream) => Pin::new(stream).poll_flush(cx),
            Stream::Tls(stream) => Pin::new(stream.as_mut()).poll_flush(cx),
            Stream::TlsServer(stream) => Pin::new(stream.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut *self {
            Stream::Tcp(stream) => Pin::new(stream).poll_shutdown(cx),
            Stream::Tls(stream) => Pin::new(stream.as_mut()).poll_shutdown(cx),
            Stream::TlsServer(stream) => Pin::new(stream.as_mut()).poll_shutdown(cx),
        }
    }
}

/// Address family preference for [`connect_tcp`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Family {
    /// Use whatever DNS returns, in order (IPv4 first when both exist).
    #[default]
    Any,
    /// Only IPv4 addresses (`family: 4`).
    Ipv4Only,
    /// Only IPv6 addresses (`family: 6`).
    Ipv6Only,
}

#[derive(Debug, thiserror::Error)]
pub enum ConnectError {
    #[error("failed to resolve {host}: {source}")]
    Dns { host: String, source: io::Error },
    #[error("no addresses of the requested family were found for {0}")]
    NoAddresses(String),
    #[error("failed to bind to local address {0}")]
    LocalBind(String),
    #[error("failed to connect to {0}: {1}")]
    Io(SocketAddr, io::Error),
}

/// Resolves `host` and connects to the first address that accepts.
///
/// Each address is tried in DNS order (IPv4 sorted before IPv6 when the
/// resolver returns both), with an optional local bind address.
pub async fn connect_tcp(
    host: &str,
    port: u16,
    local_addr: Option<IpAddr>,
    family: Family,
) -> Result<TcpStream, ConnectError> {
    let addresses = resolve(host, port, family).await?;
    let mut last_error = None;
    for address in addresses {
        let new_socket = || {
            if address.is_ipv4() {
                tokio::net::TcpSocket::new_v4()
            } else {
                tokio::net::TcpSocket::new_v6()
            }
        };
        let bind = match local_addr {
            Some(local) if local.is_ipv4() == address.is_ipv4() => Some(SocketAddr::new(local, 0)),
            _ => None,
        };
        let socket = match new_socket() {
            Ok(socket) => socket,
            Err(err) => return Err(ConnectError::Io(address, err)),
        };
        if let Some(bind) = bind {
            if let Err(_err) = socket.bind(bind) {
                return Err(ConnectError::LocalBind(bind.to_string()));
            }
        }
        match socket.connect(address).await {
            Ok(stream) => {
                let _ = stream.set_nodelay(true);
                return Ok(stream);
            }
            Err(err) => last_error = Some(ConnectError::Io(address, err)),
        }
    }
    Err(last_error.unwrap_or(ConnectError::NoAddresses(host.to_owned())))
}

/// Resolves a host and returns the addresses sorted IPv4 first.
pub async fn resolve(
    host: &str,
    port: u16,
    family: Family,
) -> Result<Vec<SocketAddr>, ConnectError> {
    // Literal IPs skip DNS entirely.
    if let Ok(ip) = host.trim_matches(['[', ']']).parse::<IpAddr>() {
        let address = SocketAddr::new(ip, port);
        let matches_family = match family {
            Family::Any => true,
            Family::Ipv4Only => ip.is_ipv4(),
            Family::Ipv6Only => ip.is_ipv6(),
        };
        if matches_family {
            return Ok(vec![address]);
        }
        return Err(ConnectError::NoAddresses(host.to_owned()));
    }

    let resolved = lookup_host((host, port))
        .await
        .map_err(|source| ConnectError::Dns {
            host: host.to_owned(),
            source,
        })?;
    let mut addresses: Vec<SocketAddr> = resolved
        .filter(|address| match family {
            Family::Any => true,
            Family::Ipv4Only => address.is_ipv4(),
            Family::Ipv6Only => address.is_ipv6(),
        })
        .collect();
    addresses.sort_by_key(|address| address.is_ipv6());
    addresses.dedup();
    if addresses.is_empty() {
        return Err(ConnectError::NoAddresses(host.to_owned()));
    }
    Ok(addresses)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn resolves_literals_without_dns() {
        let addresses = resolve("127.0.0.1", 80, Family::Any).await.unwrap();
        assert_eq!(addresses, vec!["127.0.0.1:80".parse().unwrap()]);
        let addresses = resolve("[::1]", 80, Family::Ipv6Only).await.unwrap();
        assert_eq!(addresses, vec!["[::1]:80".parse().unwrap()]);
        assert!(resolve("127.0.0.1", 80, Family::Ipv6Only).await.is_err());
        assert!(resolve("does-not-exist.invalid", 80, Family::Any)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn connects_and_reads_through_tcp_stream() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 5];
            socket.read_exact(&mut buf).await.unwrap();
            socket.write_all(&buf).await.unwrap();
        });
        let mut stream = Stream::Tcp(
            connect_tcp(
                "127.0.0.1",
                address.port(),
                Some("127.0.0.1".parse().unwrap()),
                Family::Ipv4Only,
            )
            .await
            .unwrap(),
        );
        assert!(!stream.is_tls());
        assert_eq!(stream.peer_addr().unwrap(), address);
        stream.write_all(b"hello").await.unwrap();
        let mut buf = [0u8; 5];
        stream.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"hello");
        server.await.unwrap();
        assert!(connect_tcp("127.0.0.1", 1, None, Family::Any)
            .await
            .is_err());
    }
}
