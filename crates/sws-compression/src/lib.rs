//! permessage-deflate extension (RFC 7692) for SWS.
//!
//! The crate negotiates the extension on both the client and the server and
//! provides the deflate contexts used to compress and decompress messages.
//! Decompression is always bounded by a caller supplied limit so that a
//! malicious peer cannot exhaust memory with a decompression bomb. Both
//! directions use zlib-rs, which implements the negotiated LZ77 window size
//! instead of merely lowering the compression level for smaller windows.

#![forbid(unsafe_code)]

use std::fmt;

use flate2::{Compress, Compression, Decompress, FlushCompress, FlushDecompress, Status};
use thiserror::Error;

pub const EXTENSION_NAME: &str = "permessage-deflate";
/// Messages smaller than this are sent uncompressed by default (matching `ws`).
pub const DEFAULT_THRESHOLD: usize = 1024;

const SCRATCH_LEN: usize = 32 * 1024;
const EMPTY_BLOCK_TAIL: [u8; 4] = [0x00, 0x00, 0xFF, 0xFF];
/// zlib compression level; the default of `ws` (zlib's default level).
const COMPRESS_LEVEL: u32 = 6;

// ---------------------------------------------------------------------------
// Options and negotiation
// ---------------------------------------------------------------------------

/// User facing configuration for the extension. The same struct is used for
/// client and server roles.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeflateOptions {
    /// Messages shorter than this many bytes are sent uncompressed.
    pub threshold: usize,
    /// Ask the peer to drop its compression context after every message.
    pub client_no_context_takeover: bool,
    /// Drop our own compression context after every message.
    pub server_no_context_takeover: bool,
    /// Request a smaller LZ77 window for the peer's compressor (9-15).
    pub client_max_window_bits: Option<u8>,
    /// Limit the window used by our compressor (9-15).
    pub server_max_window_bits: Option<u8>,
}

impl Default for DeflateOptions {
    fn default() -> Self {
        DeflateOptions {
            threshold: DEFAULT_THRESHOLD,
            client_no_context_takeover: false,
            server_no_context_takeover: false,
            client_max_window_bits: None,
            server_max_window_bits: None,
        }
    }
}

impl DeflateOptions {
    pub fn validate(&self) -> Result<(), String> {
        for (name, bits) in [
            ("clientMaxWindowBits", self.client_max_window_bits),
            ("serverMaxWindowBits", self.server_max_window_bits),
        ] {
            match bits {
                Some(bits) if !(9..=15).contains(&bits) => {
                    return Err(format!("{name} must be between 9 and 15, got {bits}"));
                }
                _ => {}
            }
        }
        Ok(())
    }
}

/// Parameters agreed on for a connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeflateParams {
    pub client_no_context_takeover: bool,
    pub server_no_context_takeover: bool,
    pub client_max_window_bits: Option<u8>,
    pub server_max_window_bits: Option<u8>,
}

impl DeflateParams {
    /// LZ77 window the client's compressor may use, in bits.
    pub fn client_window_bits(&self) -> u8 {
        self.client_max_window_bits.unwrap_or(15).max(9)
    }

    /// LZ77 window the server's compressor may use, in bits.
    pub fn server_window_bits(&self) -> u8 {
        self.server_max_window_bits.unwrap_or(15).max(9)
    }

    fn to_header_value(self) -> String {
        let mut params: Vec<String> = Vec::new();
        if let Some(bits) = self.client_max_window_bits {
            params.push(format!("client_max_window_bits={bits}"));
        }
        if let Some(bits) = self.server_max_window_bits {
            params.push(format!("server_max_window_bits={bits}"));
        }
        if self.client_no_context_takeover {
            params.push("client_no_context_takeover".to_owned());
        }
        if self.server_no_context_takeover {
            params.push("server_no_context_takeover".to_owned());
        }
        if params.is_empty() {
            EXTENSION_NAME.to_owned()
        } else {
            format!("{EXTENSION_NAME}; {}", params.join("; "))
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedExtension {
    pub name: String,
    pub params: Vec<(String, Option<String>)>,
}

/// Parses a `Sec-WebSocket-Extensions` header value.
pub fn parse_extensions(header: &str) -> Vec<ParsedExtension> {
    let mut extensions = Vec::new();
    for part in header.split(',') {
        let mut tokens = part.split(';');
        let name = match tokens.next() {
            Some(name) => name.trim().to_ascii_lowercase(),
            None => continue,
        };
        if name.is_empty() {
            continue;
        }
        let mut params = Vec::new();
        for token in tokens {
            let token = token.trim();
            if token.is_empty() {
                continue;
            }
            match token.split_once('=') {
                Some((key, value)) => {
                    let value = value.trim();
                    let value = value
                        .strip_prefix('"')
                        .and_then(|v| v.strip_suffix('"'))
                        .unwrap_or(value);
                    params.push((key.trim().to_ascii_lowercase(), Some(value.to_owned())));
                }
                None => params.push((token.to_ascii_lowercase(), None)),
            }
        }
        extensions.push(ParsedExtension { name, params });
    }
    extensions
}

/// Returns the value of a window-bits parameter. Parameters offered without
/// a value are ignored; the caller decides whether that is acceptable.
fn param_u8(params: &[(String, Option<String>)], name: &str) -> Result<Option<u8>, &'static str> {
    let mut found = None;
    for (key, value) in params {
        if key != name {
            continue;
        }
        let value = match value {
            Some(value) => value,
            None => continue,
        };
        let bits: u8 = value
            .parse()
            .map_err(|_ignored| "window bits parameter is not an integer")?;
        if !(9..=15).contains(&bits) {
            return Err("window bits parameter is out of range");
        }
        found = Some(bits);
    }
    Ok(found)
}

fn param_flag(params: &[(String, Option<String>)], name: &str) -> bool {
    params.iter().any(|(key, _)| key == name)
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("permessage-deflate negotiation failed: {0}")]
pub struct NegotiationError(pub &'static str);

/// Negotiates the extension on the server side using the client's offer.
///
/// Returns `None` when compression is not available for the connection (the
/// client did not offer the extension or the offer is unacceptable). The
/// returned header value must be sent as `Sec-WebSocket-Extensions`.
pub fn negotiate_server(offer: &str, options: &DeflateOptions) -> Option<(DeflateContext, String)> {
    for ext in parse_extensions(offer) {
        if ext.name != EXTENSION_NAME {
            continue;
        }
        let params = ext.params;

        // A server may only honour `server_max_window_bits` if the client offered it.
        // `server_max_window_bits` must carry a value when offered.
        let server_max_window_bits = match param_u8(&params, "server_max_window_bits") {
            Ok(bits) => {
                if bits.is_none() && param_flag(&params, "server_max_window_bits") {
                    return None;
                }
                bits.or(options.server_max_window_bits)
            }
            Err(_) => return None,
        };

        let client_max_window_bits = match param_u8(&params, "client_max_window_bits") {
            Ok(bits) => bits,
            Err(_) => return None,
        };
        // The client offered `client_max_window_bits` without a value: we may
        // pick a value, but it must not exceed what the client offered.
        let client_offered_bits = param_flag(&params, "client_max_window_bits");
        let client_max_window_bits = match (client_max_window_bits, options.client_max_window_bits)
        {
            (Some(offered), Some(configured)) => Some(offered.min(configured)),
            (Some(offered), None) => Some(offered),
            (None, Some(configured)) if client_offered_bits => Some(configured),
            (None, _) => None,
        };

        let negotiated = DeflateParams {
            client_no_context_takeover: options.client_no_context_takeover
                || param_flag(&params, "client_no_context_takeover"),
            server_no_context_takeover: options.server_no_context_takeover
                || param_flag(&params, "server_no_context_takeover"),
            client_max_window_bits,
            server_max_window_bits,
        };
        let header = negotiated.to_header_value();
        return Some((
            DeflateContext::for_server(negotiated, options.threshold),
            header,
        ));
    }
    None
}

/// Builds the `Sec-WebSocket-Extensions` request value for a client.
pub fn client_offer_header(options: &DeflateOptions) -> String {
    let mut params: Vec<String> = Vec::new();
    match options.client_max_window_bits {
        Some(bits) => params.push(format!("client_max_window_bits={bits}")),
        None => params.push("client_max_window_bits".to_owned()),
    }
    if let Some(bits) = options.server_max_window_bits {
        params.push(format!("server_max_window_bits={bits}"));
    }
    if options.client_no_context_takeover {
        params.push("client_no_context_takeover".to_owned());
    }
    if options.server_no_context_takeover {
        params.push("server_no_context_takeover".to_owned());
    }
    format!("{EXTENSION_NAME}; {}", params.join("; "))
}

/// Validates the server's response against what the client offered.
///
/// On success returns the context and the raw header value describing the
/// negotiated parameters (this becomes `ws.extensions`).
pub fn negotiate_client(
    response: &str,
    options: &DeflateOptions,
) -> Result<(DeflateContext, String), NegotiationError> {
    let extensions = parse_extensions(response);
    if extensions.len() != 1 || extensions[0].name != EXTENSION_NAME {
        return Err(NegotiationError("unexpected extension in the response"));
    }
    let params = &extensions[0].params;
    for (key, value) in params {
        let known = matches!(
            key.as_str(),
            "client_no_context_takeover" | "server_no_context_takeover"
        ) || matches!(
            key.as_str(),
            "client_max_window_bits" | "server_max_window_bits"
        ) && value.is_some();
        let no_value = matches!(
            key.as_str(),
            "client_no_context_takeover" | "server_no_context_takeover" | "client_max_window_bits"
        ) && value.is_none();
        if !known && !no_value {
            return Err(NegotiationError("unknown or malformed extension parameter"));
        }
    }

    let server_max_window_bits = match param_u8(params, "server_max_window_bits") {
        Ok(bits) => bits,
        Err(reason) => return Err(NegotiationError(reason)),
    };
    // The server can only use a window no larger than the one we requested.
    if let (Some(response), Some(requested)) =
        (server_max_window_bits, options.server_max_window_bits)
    {
        if response > requested {
            return Err(NegotiationError(
                "server sent a window larger than the one requested",
            ));
        }
    }
    let server_bits_offered = param_flag(params, "server_max_window_bits");
    if server_bits_offered && server_max_window_bits.is_none() {
        return Err(NegotiationError("server_max_window_bits has no value"));
    }
    if server_max_window_bits.is_some() && options.server_max_window_bits.is_none() {
        return Err(NegotiationError(
            "server sent server_max_window_bits without an offer",
        ));
    }

    let client_max_window_bits = match param_u8(params, "client_max_window_bits") {
        Ok(bits) => bits,
        Err(reason) => return Err(NegotiationError(reason)),
    };
    // A valueless `client_max_window_bits` in the response simply means the
    // server did not constrain the window; the value we offered still applies.
    // The server may only name the parameter if the client offered it (the
    // offer built by `client_offer_header` always does).
    // When we offered an explicit value the server may only echo it or stay
    // silent; a different value is only allowed if we offered no value.
    match (client_max_window_bits, options.client_max_window_bits) {
        (Some(response), Some(offered)) if response != offered => {
            return Err(NegotiationError("server changed the client window size"));
        }
        _ => {}
    }

    let client_max_window_bits = client_max_window_bits.or(options.client_max_window_bits);
    let negotiated = DeflateParams {
        client_no_context_takeover: param_flag(params, "client_no_context_takeover"),
        server_no_context_takeover: param_flag(params, "server_no_context_takeover"),
        client_max_window_bits,
        server_max_window_bits,
    };
    Ok((
        DeflateContext::for_client(negotiated, options.threshold),
        negotiated.to_header_value(),
    ))
}

// ---------------------------------------------------------------------------
// Deflate contexts
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum DecompressError {
    #[error("decompressed message exceeds the limit of {limit} bytes")]
    TooLarge { limit: usize },
    #[error("decompressed data is corrupt")]
    Corrupt,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("compression failed")]
pub struct CompressError;

/// Deflate state for one direction of a connection.
///
/// zlib (through the zlib-rs backend) honours the negotiated LZ77 window
/// size: with `server_max_window_bits=9` the emitted back-references never
/// reach more than 512 bytes into the history, which a peer with a 512-byte
/// window can decode. miniz_oxide only approximates small windows by
/// lowering the compression level, so it is not used for compressing.
struct Compressor {
    inner: Compress,
    scratch: Vec<u8>,
    reset_each: bool,
}

impl Compressor {
    fn new(window_bits: u8, reset_each: bool) -> Self {
        Compressor {
            inner: Compress::new_with_window_bits(
                Compression::new(COMPRESS_LEVEL),
                false,
                window_bits,
            ),
            scratch: vec![0u8; SCRATCH_LEN],
            reset_each,
        }
    }

    /// Compresses a message into raw deflate data ending at a byte
    /// boundary. The empty stored block that terminates a sync flush is
    /// removed, as RFC 7692 requires.
    ///
    /// Feeding data to the compressor updates its sliding window, so the
    /// caller must send the result: a message that is transmitted
    /// uncompressed after this call would desynchronise the peer's
    /// decompressor.
    fn compress(&mut self, input: &[u8]) -> Result<Vec<u8>, CompressError> {
        if self.reset_each {
            self.inner.reset();
        }
        let Compressor { inner, scratch, .. } = self;
        let mut out = Vec::with_capacity(input.len() / 2 + 64);
        let mut pos = 0usize;
        loop {
            let consumed_before = inner.total_in();
            let produced_before = inner.total_out();
            let status = inner
                .compress(&input[pos..], scratch, FlushCompress::Sync)
                .map_err(|_| CompressError)?;
            pos += (inner.total_in() - consumed_before) as usize;
            let produced = (inner.total_out() - produced_before) as usize;
            out.extend_from_slice(&scratch[..produced]);
            match status {
                Status::Ok | Status::StreamEnd => {}
                Status::BufError => return Err(CompressError),
            }
            // The flush is complete once every input byte was consumed and
            // the compressor still had output space left.
            if pos == input.len() && produced < scratch.len() {
                break;
            }
        }
        if out.ends_with(&EMPTY_BLOCK_TAIL) {
            out.truncate(out.len() - EMPTY_BLOCK_TAIL.len());
        }
        Ok(out)
    }
}

/// Inflate state for one direction of a connection.
struct Inflator {
    inner: Decompress,
    scratch: Vec<u8>,
    reset_each: bool,
    /// Set when the peer ended its deflate stream (`BFINAL`); the next
    /// message starts a fresh stream.
    stream_ended: bool,
}

impl Inflator {
    fn new(window_bits: u8, reset_each: bool) -> Self {
        Inflator {
            inner: Decompress::new_with_window_bits(false, window_bits),
            scratch: vec![0u8; SCRATCH_LEN],
            reset_each,
            stream_ended: false,
        }
    }

    fn decompress(&mut self, input: &[u8], max_output: usize) -> Result<Vec<u8>, DecompressError> {
        if self.reset_each || self.stream_ended {
            self.inner.reset(false);
            self.stream_ended = false;
        }
        // Every message ends at a byte boundary without the empty stored
        // block of the sync flush; adding it back completes the stream.
        let mut wire = Vec::with_capacity(input.len() + EMPTY_BLOCK_TAIL.len());
        wire.extend_from_slice(input);
        wire.extend_from_slice(&EMPTY_BLOCK_TAIL);
        let Inflator { inner, scratch, .. } = self;
        let mut out =
            Vec::with_capacity(input.len().saturating_mul(4).min(max_output).min(1 << 20) + 16);
        let mut pos = 0usize;
        loop {
            let consumed_before = inner.total_in();
            let produced_before = inner.total_out();
            let status = inner
                .decompress(&wire[pos..], scratch, FlushDecompress::None)
                .map_err(|_| DecompressError::Corrupt)?;
            pos += (inner.total_in() - consumed_before) as usize;
            let produced = (inner.total_out() - produced_before) as usize;
            out.extend_from_slice(&scratch[..produced]);
            if out.len() > max_output {
                return Err(DecompressError::TooLarge { limit: max_output });
            }
            match status {
                Status::Ok => {}
                Status::BufError if pos == wire.len() => {}
                Status::StreamEnd => {
                    if pos != wire.len() {
                        return Err(DecompressError::Corrupt);
                    }
                    self.stream_ended = true;
                    return Ok(out);
                }
                Status::BufError => return Err(DecompressError::Corrupt),
            }
            if pos == wire.len() {
                return Ok(out);
            }
        }
    }
}

/// Holds the deflate streams for one connection.
///
/// Compression is applied to messages of at least `threshold` bytes; the
/// peer is free to compress every message regardless of size.
pub struct DeflateContext {
    sender: Compressor,
    receiver: Inflator,
    pub params: DeflateParams,
    threshold: usize,
}

impl fmt::Debug for DeflateContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeflateContext")
            .field("params", &self.params)
            .field("threshold", &self.threshold)
            .finish()
    }
}

impl DeflateContext {
    pub fn for_server(params: DeflateParams, threshold: usize) -> Self {
        DeflateContext {
            sender: Compressor::new(
                params.server_window_bits(),
                params.server_no_context_takeover,
            ),
            // The peer compresses with the window it announced for itself; a
            // back reference beyond it is a protocol error.
            receiver: Inflator::new(
                params.client_window_bits(),
                params.client_no_context_takeover,
            ),
            params,
            threshold,
        }
    }

    pub fn for_client(params: DeflateParams, threshold: usize) -> Self {
        DeflateContext {
            sender: Compressor::new(
                params.client_window_bits(),
                params.client_no_context_takeover,
            ),
            receiver: Inflator::new(
                params.server_window_bits(),
                params.server_no_context_takeover,
            ),
            params,
            threshold,
        }
    }

    /// Whether a payload of `len` bytes should be compressed.
    #[inline]
    pub fn should_compress(&self, len: usize) -> bool {
        len >= self.threshold
    }

    pub fn threshold(&self) -> usize {
        self.threshold
    }

    /// Compresses an outgoing message payload.
    pub fn compress(&mut self, input: &[u8]) -> Result<Vec<u8>, CompressError> {
        self.sender.compress(input)
    }

    /// Decompresses a received message payload, refusing output larger than
    /// `max_output` bytes.
    pub fn decompress(
        &mut self,
        input: &[u8],
        max_output: usize,
    ) -> Result<Vec<u8>, DecompressError> {
        self.receiver.decompress(input, max_output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options() -> DeflateOptions {
        DeflateOptions::default()
    }

    #[test]
    fn parses_extension_headers() {
        let exts = parse_extensions("permessage-deflate; client_max_window_bits; server_max_window_bits=10, x-webkit-deflate-frame");
        assert_eq!(exts.len(), 2);
        assert_eq!(exts[0].name, "permessage-deflate");
        assert_eq!(exts[0].params[0], ("client_max_window_bits".into(), None));
        assert_eq!(
            exts[0].params[1],
            ("server_max_window_bits".into(), Some("10".into()))
        );
        assert_eq!(exts[1].name, "x-webkit-deflate-frame");
        assert!(parse_extensions("").is_empty());
        let exts = parse_extensions("PerMessage-Deflate; client_max_window_bits=\"12\"");
        assert_eq!(
            exts[0].params[0],
            ("client_max_window_bits".into(), Some("12".into()))
        );
    }

    #[test]
    fn server_negotiation_rules() {
        let (ctx, header) =
            negotiate_server("permessage-deflate; client_max_window_bits", &options()).unwrap();
        assert_eq!(header, "permessage-deflate");
        assert_eq!(ctx.params.client_max_window_bits, None);

        let (_, header) = negotiate_server(
            "permessage-deflate; client_max_window_bits=10; server_max_window_bits=12; client_no_context_takeover",
            &options(),
        )
        .unwrap();
        assert_eq!(
            header,
            "permessage-deflate; client_max_window_bits=10; server_max_window_bits=12; client_no_context_takeover"
        );

        let opts = DeflateOptions {
            client_max_window_bits: Some(11),
            server_no_context_takeover: true,
            ..options()
        };
        let (ctx, header) = negotiate_server("permessage-deflate", &opts).unwrap();
        assert_eq!(header, "permessage-deflate; server_no_context_takeover");
        assert_eq!(
            ctx.params.client_max_window_bits, None,
            "client must offer the parameter first"
        );
        let (_, header) =
            negotiate_server("permessage-deflate; client_max_window_bits", &opts).unwrap();
        assert_eq!(
            header,
            "permessage-deflate; client_max_window_bits=11; server_no_context_takeover"
        );

        // Invalid offers fall back to no compression.
        assert!(
            negotiate_server("permessage-deflate; server_max_window_bits=8", &options()).is_none()
        );
        assert!(
            negotiate_server("permessage-deflate; server_max_window_bits=16", &options()).is_none()
        );
        assert!(
            negotiate_server("permessage-deflate; client_max_window_bits=abc", &options())
                .is_none()
        );
        assert!(
            negotiate_server("permessage-deflate; server_max_window_bits", &options()).is_none()
        );
        assert!(negotiate_server("x-webkit-deflate-frame", &options()).is_none());
        assert!(negotiate_server("", &options()).is_none());
    }

    #[test]
    fn client_negotiation_rules() {
        let offer = client_offer_header(&options());
        assert_eq!(offer, "permessage-deflate; client_max_window_bits");
        let (ctx, negotiated) = negotiate_client("permessage-deflate", &options()).unwrap();
        assert_eq!(negotiated, "permessage-deflate");
        assert_eq!(ctx.params.client_max_window_bits, None);
        let (_, negotiated) =
            negotiate_client("permessage-deflate; client_max_window_bits", &options()).unwrap();
        assert_eq!(negotiated, "permessage-deflate");

        let opts = DeflateOptions {
            client_max_window_bits: Some(10),
            server_max_window_bits: Some(12),
            ..options()
        };
        let (ctx, _) = negotiate_client(
            "permessage-deflate; client_max_window_bits=10; server_max_window_bits=12",
            &opts,
        )
        .unwrap();
        assert_eq!(ctx.params.client_max_window_bits, Some(10));
        assert_eq!(ctx.params.server_max_window_bits, Some(12));

        // The server may shrink a window-less offer...
        let (_, negotiated) =
            negotiate_client("permessage-deflate; client_max_window_bits=10", &options()).unwrap();
        assert_eq!(negotiated, "permessage-deflate; client_max_window_bits=10");
        // ...but may not grow an explicit one.
        assert!(negotiate_client("permessage-deflate; client_max_window_bits=11", &opts).is_err());
        // It cannot send parameters the client did not offer.
        assert!(
            negotiate_client("permessage-deflate; server_max_window_bits=12", &options()).is_err()
        );
        let (ctx, _) =
            negotiate_client("permessage-deflate; client_max_window_bits", &opts).unwrap();
        assert_eq!(
            ctx.params.client_max_window_bits,
            Some(10),
            "the offered value stays in effect"
        );
        assert!(
            negotiate_client("permessage-deflate; client_max_window_bits=8", &options()).is_err()
        );
        assert!(negotiate_client("permessage-deflate; unknown=1", &options()).is_err());
        assert!(negotiate_client("permessage-deflate, x-other", &options()).is_err());
        assert!(negotiate_client("x-other", &options()).is_err());
        assert!(negotiate_client("permessage-deflate; server_max_window_bits", &opts).is_err());
    }

    #[test]
    fn compress_decompress_roundtrip_all_sizes() {
        let mut sender = DeflateContext::for_client(
            DeflateParams {
                client_no_context_takeover: false,
                server_no_context_takeover: false,
                client_max_window_bits: None,
                server_max_window_bits: None,
            },
            0,
        );
        let mut receiver = DeflateContext::for_server(sender.params, 0);
        for len in [
            0usize, 1, 2, 3, 100, 1024, 4095, 4096, 4097, 100_000, 1_000_000,
        ] {
            let data: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
            let compressed = sender.compress(&data).unwrap();
            assert!(
                !compressed.ends_with(&[0, 0, 0xFF, 0xFF]),
                "tail must be stripped ({len})"
            );
            let restored = receiver.decompress(&compressed, 10_000_000).unwrap();
            assert_eq!(restored, data, "length {len}");
        }
    }

    #[test]
    fn compresses_repetitive_data_well() {
        let mut ctx = DeflateContext::for_client(
            DeflateParams {
                client_no_context_takeover: false,
                server_no_context_takeover: false,
                client_max_window_bits: None,
                server_max_window_bits: None,
            },
            0,
        );
        let data = vec![b'a'; 1_000_000];
        let compressed = ctx.compress(&data).unwrap();
        assert!(compressed.len() < 2_000, "{}", compressed.len());
    }

    #[test]
    fn honors_no_context_takeover() {
        let params = DeflateParams {
            client_no_context_takeover: true,
            server_no_context_takeover: true,
            client_max_window_bits: None,
            server_max_window_bits: None,
        };
        let mut sender = DeflateContext::for_client(params, 0);
        let mut receiver = DeflateContext::for_server(params, 0);
        let a = b"hello world hello world".to_vec();
        let b = b"different payload entirely".to_vec();
        for msg in [&a, &b, &a] {
            let compressed = sender.compress(msg).unwrap();
            assert_eq!(receiver.decompress(&compressed, 1 << 20).unwrap(), *msg);
        }
    }

    /// Decompresses one more message with an inflater whose window is
    /// exactly `window_bits`, like a peer that negotiated that size. A back
    /// reference reaching further makes zlib fail ("invalid distance too
    /// far back"), which is what the Autobahn client reported for 9 bits.
    fn strict_inflate(decompressor: &mut flate2::Decompress, compressed: &[u8]) -> Vec<u8> {
        let mut input = compressed.to_vec();
        input.extend_from_slice(&EMPTY_BLOCK_TAIL);
        let mut out = Vec::new();
        let mut scratch = vec![0u8; SCRATCH_LEN];
        let mut pos = 0usize;
        loop {
            let consumed_before = decompressor.total_in();
            let produced_before = decompressor.total_out();
            decompressor
                .decompress(&input[pos..], &mut scratch, flate2::FlushDecompress::None)
                .unwrap();
            pos += (decompressor.total_in() - consumed_before) as usize;
            let produced = (decompressor.total_out() - produced_before) as usize;
            out.extend_from_slice(&scratch[..produced]);
            if pos == input.len() && produced < scratch.len() {
                break;
            }
        }
        out
    }

    /// Text with phrases that repeat several kilobytes apart, so a
    /// compressor ignoring the window size would emit far back references.
    fn repetitive_text(len: usize) -> Vec<u8> {
        let phrase: Vec<u8> = (0..700u32).map(|i| b'a' + (i % 26) as u8).collect();
        let mut data = Vec::with_capacity(len + phrase.len());
        while data.len() < len {
            data.extend_from_slice(&phrase);
            data.extend_from_slice(b" the quick brown fox jumps over the lazy dog ");
        }
        data.truncate(len);
        data
    }

    #[test]
    fn honors_the_negotiated_window_size() {
        for bits in 9..=15u8 {
            let params = DeflateParams {
                client_no_context_takeover: false,
                server_no_context_takeover: false,
                client_max_window_bits: Some(bits),
                server_max_window_bits: None,
            };
            let mut sender = DeflateContext::for_client(params, 0);
            let mut strict = flate2::Decompress::new_with_window_bits(false, bits);
            for len in [1_024usize, 65_536, 200_000] {
                let data = repetitive_text(len);
                let compressed = sender.compress(&data).unwrap();
                assert!(
                    compressed.len() * 4 < data.len(),
                    "bits {bits}, len {len}: {}",
                    compressed.len()
                );
                assert_eq!(
                    strict_inflate(&mut strict, &compressed),
                    data,
                    "bits {bits}, len {len}"
                );
            }
        }
    }

    #[test]
    fn supports_every_window_bits_value() {
        for bits in 9..=15u8 {
            let params = DeflateParams {
                client_no_context_takeover: false,
                server_no_context_takeover: false,
                client_max_window_bits: Some(bits),
                server_max_window_bits: None,
            };
            let mut sender = DeflateContext::for_client(params, 0);
            let mut receiver = DeflateContext::for_server(params, 0);
            let data: Vec<u8> = (0..200_000u32).map(|i| (i * 7 % 256) as u8).collect();
            let compressed = sender.compress(&data).unwrap();
            assert_eq!(
                receiver.decompress(&compressed, 1 << 20).unwrap(),
                data,
                "bits {bits}"
            );
        }
        assert!(DeflateOptions {
            client_max_window_bits: Some(8),
            ..options()
        }
        .validate()
        .is_err());
        assert!(options().validate().is_ok());
    }

    #[test]
    fn incompressible_messages_keep_the_context_usable() {
        // Regression test: an earlier version sent the raw payload when the
        // compressed form was not smaller, although the compressor had
        // already added the payload to its sliding window. The peer's
        // decompressor never saw those bytes, so a later message referring
        // to them was rejected ("invalid distance too far back").
        let params = DeflateParams {
            client_no_context_takeover: false,
            server_no_context_takeover: false,
            client_max_window_bits: None,
            server_max_window_bits: None,
        };
        let mut random = 0x1234_5678u32;
        let mut incompressible = Vec::new();
        while incompressible.len() < 4096 {
            random ^= random << 13;
            random ^= random >> 17;
            random ^= random << 5;
            incompressible.extend_from_slice(&random.to_le_bytes());
        }
        let payloads: [&[u8]; 3] = [
            &incompressible,
            &incompressible,
            b"hello world hello world hello world",
        ];

        let mut sender = DeflateContext::for_client(params, 0);
        let mut receiver = DeflateContext::for_server(params, 0);
        let wire: Vec<Vec<u8>> = payloads
            .iter()
            .map(|payload| sender.compress(payload).unwrap())
            .collect();
        assert!(
            wire[0].len() >= incompressible.len(),
            "the test needs a payload that does not shrink"
        );
        for (payload, wire) in payloads.iter().zip(&wire) {
            assert_eq!(&receiver.decompress(wire, 1 << 20).unwrap(), payload);
        }

        // Negative control: dropping the first (expanded) result and
        // sending its input instead breaks the decoder of the next message.
        let mut sender = DeflateContext::for_client(params, 0);
        let _expanded_result = sender.compress(&incompressible).unwrap();
        let second = sender.compress(&incompressible).unwrap();
        let mut strict = flate2::Decompress::new_with_window_bits(false, 15);
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            strict_inflate(&mut strict, &second);
        }));
        assert!(
            outcome.is_err(),
            "the second message must not decode without the first one's history"
        );
    }

    #[test]
    fn rejects_decompression_bombs() {
        let mut sender = DeflateContext::for_client(
            DeflateParams {
                client_no_context_takeover: false,
                server_no_context_takeover: false,
                client_max_window_bits: None,
                server_max_window_bits: None,
            },
            0,
        );
        let bomb = sender.compress(&vec![0u8; 64 * 1024 * 1024]).unwrap();
        assert!(bomb.len() < 100_000);
        let mut receiver = DeflateContext::for_server(sender.params, 0);
        match receiver.decompress(&bomb, 1024 * 1024) {
            Err(DecompressError::TooLarge { limit }) => assert_eq!(limit, 1024 * 1024),
            other => panic!("expected TooLarge, got {other:?}"),
        }
    }

    #[test]
    fn rejects_corrupt_input() {
        let mut receiver = DeflateContext::for_server(
            DeflateParams {
                client_no_context_takeover: false,
                server_no_context_takeover: false,
                client_max_window_bits: None,
                server_max_window_bits: None,
            },
            0,
        );
        assert!(matches!(
            receiver.decompress(&[0xFF, 0xFF, 0xFF, 0xFF, 0xFF], 1 << 20),
            Err(DecompressError::Corrupt)
        ));
        assert!(matches!(
            receiver.decompress(&[0xF3, 0x48, 0xCD], 1 << 20),
            Err(DecompressError::Corrupt)
        ));
    }

    #[test]
    fn threshold_controls_compression() {
        let ctx = DeflateContext::for_client(
            DeflateParams {
                client_no_context_takeover: false,
                server_no_context_takeover: false,
                client_max_window_bits: None,
                server_max_window_bits: None,
            },
            100,
        );
        assert!(!ctx.should_compress(99));
        assert!(ctx.should_compress(100));
        assert_eq!(ctx.threshold(), 100);
    }
}
