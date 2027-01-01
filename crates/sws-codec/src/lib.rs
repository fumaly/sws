//! WebSocket frame codec (RFC 6455).
//!
//! This crate owns the wire format: frame header decoding and encoding,
//! payload masking, incremental UTF-8 validation and close-frame payload
//! validation. It deliberately knows nothing about sockets, handshakes or
//! Node.js.

#![forbid(unsafe_code)]

use std::fmt;

use bytes::{BufMut, BytesMut};
use thiserror::Error;

// ---------------------------------------------------------------------------
// Opcodes and constants
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Opcode {
    /// Continuation frame of a fragmented message.
    Continuation = 0x0,
    /// Text data frame.
    Text = 0x1,
    /// Binary data frame.
    Binary = 0x2,
    /// Connection close control frame.
    Close = 0x8,
    /// Ping control frame.
    Ping = 0x9,
    /// Pong control frame.
    Pong = 0xA,
}

impl Opcode {
    /// Returns the opcode for a wire value, or `None` when the value is
    /// reserved (3-7 non-control reserved, 11-15 control reserved).
    #[inline]
    pub const fn from_u8(value: u8) -> Option<Opcode> {
        match value {
            0x0 => Some(Opcode::Continuation),
            0x1 => Some(Opcode::Text),
            0x2 => Some(Opcode::Binary),
            0x8 => Some(Opcode::Close),
            0x9 => Some(Opcode::Ping),
            0xA => Some(Opcode::Pong),
            _ => None,
        }
    }

    #[inline]
    pub const fn is_control(self) -> bool {
        matches!(self, Opcode::Close | Opcode::Ping | Opcode::Pong)
    }

    #[inline]
    pub const fn is_data(self) -> bool {
        matches!(self, Opcode::Text | Opcode::Binary)
    }

    #[inline]
    pub const fn encoding(self) -> u8 {
        self as u8
    }
}

impl fmt::Display for Opcode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Opcode::Continuation => "continuation",
            Opcode::Text => "text",
            Opcode::Binary => "binary",
            Opcode::Close => "close",
            Opcode::Ping => "ping",
            Opcode::Pong => "pong",
        };
        f.write_str(name)
    }
}

/// Maximum payload length of a control frame (RFC 6455 section 5.5).
pub const MAX_CONTROL_PAYLOAD: u64 = 125;
/// Maximum length of a close reason (125 - 2 bytes for the status code).
pub const MAX_CLOSE_REASON: usize = 123;

pub const CLOSE_NORMAL: u16 = 1000;
pub const CLOSE_GOING_AWAY: u16 = 1001;
pub const CLOSE_PROTOCOL_ERROR: u16 = 1002;
pub const CLOSE_UNSUPPORTED_DATA: u16 = 1003;
/// Synthetic code: no status code was received. Never sent on the wire.
pub const CLOSE_NO_STATUS: u16 = 1005;
/// Synthetic code: the connection closed abnormally without a close frame.
pub const CLOSE_ABNORMAL: u16 = 1006;
pub const CLOSE_INVALID_PAYLOAD: u16 = 1007;
pub const CLOSE_POLICY: u16 = 1008;
pub const CLOSE_TOO_BIG: u16 = 1009;
pub const CLOSE_MANDATORY_EXTENSION: u16 = 1010;
pub const CLOSE_INTERNAL_ERROR: u16 = 1011;

/// Returns true when `code` may legally appear inside a close frame.
///
/// 1004, 1005, 1006 and 1015 are reserved and must never be sent; codes
/// 1016-2999 are reserved for future protocol revisions and are rejected as
/// required by the Autobahn test suite (section 7.9).
#[inline]
pub const fn is_valid_close_code(code: u16) -> bool {
    matches!(code, 1000..=1003 | 1007..=1014 | 3000..=4999)
}

// ---------------------------------------------------------------------------
// Frame headers
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameHeader {
    pub fin: bool,
    pub rsv1: bool,
    pub rsv2: bool,
    pub rsv3: bool,
    pub opcode: Opcode,
    /// Masking key, present only when the frame is masked.
    pub mask: Option<[u8; 4]>,
    pub payload_len: u64,
}

impl FrameHeader {
    /// Total number of bytes this header occupies on the wire.
    #[inline]
    pub fn wire_len(&self) -> usize {
        2 + match self.payload_len {
            0..=125 => 0,
            126..=65_535 => 2,
            _ => 8,
        } + if self.mask.is_some() { 4 } else { 0 }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum FrameError {
    /// The frame violates the protocol and the connection must fail with
    /// close code 1002.
    #[error("invalid WebSocket frame: {0}")]
    Protocol(&'static str),
    /// The frame is well formed but larger than the configured limit. The
    /// connection must fail with close code 1009.
    #[error("WebSocket frame payload of {0} bytes exceeds the limit of {1} bytes")]
    TooLarge(u64, u64),
}

/// Decodes frame headers from the start of a byte buffer.
///
/// The decoder is stateless: callers keep the bytes of a partially received
/// frame and call [`HeaderDecoder::decode`] again once more data arrives.
/// `decode` never panics on truncated input; it reports `Ok(None)` until a
/// complete header is available.
#[derive(Debug, Clone, Copy)]
pub struct HeaderDecoder {
    max_payload: u64,
}

impl HeaderDecoder {
    pub fn new(max_payload: u64) -> Self {
        HeaderDecoder { max_payload }
    }

    /// Attempts to decode a frame header from the start of `buf`.
    ///
    /// Returns `Ok(None)` when the buffer does not yet contain a full header,
    /// `Ok(Some((header, header_len)))` on success, and an error for
    /// malformed headers.
    pub fn decode(&self, buf: &[u8]) -> Result<Option<(FrameHeader, usize)>, FrameError> {
        if buf.len() < 2 {
            return Ok(None);
        }
        let b0 = buf[0];
        let b1 = buf[1];
        let fin = b0 & 0x80 != 0;
        let rsv1 = b0 & 0x40 != 0;
        let rsv2 = b0 & 0x20 != 0;
        let rsv3 = b0 & 0x10 != 0;
        let opcode = match Opcode::from_u8(b0 & 0x0F) {
            Some(opcode) => opcode,
            None => {
                return Err(FrameError::Protocol(if b0 & 0x08 != 0 {
                    "reserved control opcode"
                } else {
                    "reserved data opcode"
                }))
            }
        };
        let masked = b1 & 0x80 != 0;
        let len7 = b1 & 0x7F;
        let mut offset = 2usize;

        if opcode.is_control() {
            if !fin {
                return Err(FrameError::Protocol("control frame has the FIN bit clear"));
            }
            if len7 > 125 {
                return Err(FrameError::Protocol(
                    "control frame payload exceeds 125 bytes",
                ));
            }
        }

        let payload_len: u64 = match len7 {
            126 => {
                if buf.len() < offset + 2 {
                    return Ok(None);
                }
                let len = u16::from_be_bytes([buf[offset], buf[offset + 1]]) as u64;
                if len < 126 {
                    return Err(FrameError::Protocol(
                        "payload length must use the minimal number of bytes",
                    ));
                }
                offset += 2;
                len
            }
            127 => {
                if buf.len() < offset + 8 {
                    return Ok(None);
                }
                let mut bytes = [0u8; 8];
                bytes.copy_from_slice(&buf[offset..offset + 8]);
                let len = u64::from_be_bytes(bytes);
                if len & 0x8000_0000_0000_0000 != 0 {
                    return Err(FrameError::Protocol("payload length exceeds 2^63 - 1"));
                }
                if len < 65_536 {
                    return Err(FrameError::Protocol(
                        "payload length must use the minimal number of bytes",
                    ));
                }
                offset += 8;
                len
            }
            n => n as u64,
        };

        if payload_len > self.max_payload {
            return Err(FrameError::TooLarge(payload_len, self.max_payload));
        }

        let mask = if masked {
            if buf.len() < offset + 4 {
                return Ok(None);
            }
            let mut key = [0u8; 4];
            key.copy_from_slice(&buf[offset..offset + 4]);
            offset += 4;
            Some(key)
        } else {
            None
        };

        Ok(Some((
            FrameHeader {
                fin,
                rsv1,
                rsv2,
                rsv3,
                opcode,
                mask,
                payload_len,
            },
            offset,
        )))
    }
}

/// Appends a frame header to `out`.
///
/// `rsv1` is only set by the permessage-deflate extension on the first frame
/// of a compressed message; callers are responsible for negotiating it.
pub fn write_header(
    out: &mut BytesMut,
    fin: bool,
    rsv1: bool,
    opcode: Opcode,
    mask: Option<[u8; 4]>,
    payload_len: usize,
) {
    let mut b0 = opcode.encoding();
    if fin {
        b0 |= 0x80;
    }
    if rsv1 {
        b0 |= 0x40;
    }
    out.put_u8(b0);
    let mask_bit = if mask.is_some() { 0x80 } else { 0 };
    match payload_len {
        0..=125 => {
            out.put_u8(mask_bit | payload_len as u8);
        }
        126..=65_535 => {
            out.put_u8(mask_bit | 126);
            out.put_u16(payload_len as u16);
        }
        _ => {
            out.put_u8(mask_bit | 127);
            out.put_u64(payload_len as u64);
        }
    }
    if let Some(key) = mask {
        out.put_slice(&key);
    }
}

// ---------------------------------------------------------------------------
// Masking (RFC 6455 section 5.3)
// ---------------------------------------------------------------------------

/// Builds the 32-bit key word whose bytes are `key` rotated by `offset`.
#[inline]
fn rotated_key(key: [u8; 4], offset: usize) -> u32 {
    let o = offset % 4;
    u32::from_ne_bytes([key[o], key[(o + 1) % 4], key[(o + 2) % 4], key[(o + 3) % 4]])
}

/// Applies the masking key in place. Masking is its own inverse, so the same
/// function unmasks received payloads.
#[inline]
pub fn apply_mask(buf: &mut [u8], key: [u8; 4]) {
    apply_mask_offset(buf, key, 0);
}

/// Applies the masking key in place starting at payload `offset`, returning
/// the offset to use for the next chunk. This lets callers mask a payload
/// incrementally without materialising it first.
pub fn apply_mask_offset(buf: &mut [u8], key: [u8; 4], offset: usize) -> usize {
    let key32 = rotated_key(key, offset);
    let (body, tail) = buf.as_chunks_mut::<4>();
    let chunks = body.len();
    for chunk in body {
        let v = u32::from_ne_bytes(*chunk) ^ key32;
        *chunk = v.to_ne_bytes();
    }
    for (i, byte) in tail.iter_mut().enumerate() {
        *byte ^= key[(offset + chunks * 4 + i) % 4];
    }
    offset + buf.len()
}

/// Copies `src` into `dst` while applying the mask starting at `offset`.
///
/// `dst` must be at least as long as `src`.
pub fn mask_copy(src: &[u8], dst: &mut [u8], key: [u8; 4], offset: usize) -> usize {
    debug_assert!(dst.len() >= src.len());
    let dst = &mut dst[..src.len()];
    let key32 = rotated_key(key, offset);
    let (body, tail) = src.as_chunks::<4>();
    let (dst_body, dst_tail) = dst.as_chunks_mut::<4>();
    for (chunk, out) in body.iter().zip(dst_body.iter_mut()) {
        let v = u32::from_ne_bytes(*chunk) ^ key32;
        *out = v.to_ne_bytes();
    }
    let chunks = body.len();
    for (i, (byte, out)) in tail.iter().zip(dst_tail.iter_mut()).enumerate() {
        *out = byte ^ key[(offset + chunks * 4 + i) % 4];
    }
    offset + src.len()
}

// ---------------------------------------------------------------------------
// Incremental UTF-8 validation
// ---------------------------------------------------------------------------

/// Streaming UTF-8 validator for text messages split across frames.
///
/// A multi-byte code point may straddle a frame boundary, so the validator
/// remembers up to three trailing bytes of an incomplete sequence and checks
/// them together with the next chunk.
#[derive(Debug, Default, Clone)]
pub struct Utf8Validator {
    pending: [u8; 3],
    pending_len: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("invalid UTF-8 sequence in text message")]
pub struct Utf8Error;

impl Utf8Validator {
    pub fn new() -> Self {
        Self::default()
    }

    /// Validates one chunk. A code point split between chunks is accepted as
    /// long as the following chunk completes it validly.
    pub fn feed(&mut self, data: &[u8]) -> Result<(), Utf8Error> {
        let mut start = 0usize;
        if self.pending_len > 0 {
            // Complete the pending prefix with at most the bytes it still needs.
            let need = 4 - self.pending_len;
            let take = need.min(data.len());
            let mut joined = [0u8; 7];
            joined[..self.pending_len].copy_from_slice(&self.pending[..self.pending_len]);
            joined[self.pending_len..self.pending_len + take].copy_from_slice(&data[..take]);
            let joined = &joined[..self.pending_len + take];
            match std::str::from_utf8(joined) {
                Ok(_) => {
                    self.pending_len = 0;
                    start = take;
                }
                Err(err) => {
                    if err.error_len().is_none() && take < need {
                        // Still incomplete: the sequence may finish in a later chunk.
                        self.pending[..joined.len()].copy_from_slice(joined);
                        self.pending_len = joined.len();
                        return Ok(());
                    }
                    return Err(Utf8Error);
                }
            }
        }

        match std::str::from_utf8(&data[start..]) {
            Ok(_) => Ok(()),
            Err(err) => {
                let valid_up_to = start + err.valid_up_to();
                let tail = &data[valid_up_to..];
                if err.error_len().is_none() && tail.len() <= 3 {
                    self.pending[..tail.len()].copy_from_slice(tail);
                    self.pending_len = tail.len();
                    Ok(())
                } else {
                    Err(Utf8Error)
                }
            }
        }
    }

    /// Returns an error when the stream ends in the middle of a code point.
    pub fn finish(&self) -> Result<(), Utf8Error> {
        if self.pending_len == 0 {
            Ok(())
        } else {
            Err(Utf8Error)
        }
    }

    pub fn reset(&mut self) {
        self.pending_len = 0;
    }
}

// ---------------------------------------------------------------------------
// Close frame payloads (RFC 6455 section 5.5.1 / 7.4)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ClosePayloadError {
    #[error("close frame payload of 1 byte is invalid")]
    InvalidLength,
    #[error("invalid close code {0}")]
    InvalidCode(u16),
    #[error("close reason is not valid UTF-8")]
    InvalidReason,
}

/// Parses a close frame payload. Returns `None` for an empty payload, which
/// means "no status code" (reported as 1005).
pub fn parse_close_payload(payload: &[u8]) -> Result<Option<(u16, &[u8])>, ClosePayloadError> {
    match payload.len() {
        0 => Ok(None),
        1 => Err(ClosePayloadError::InvalidLength),
        _ => {
            let code = u16::from_be_bytes([payload[0], payload[1]]);
            if !is_valid_close_code(code) {
                return Err(ClosePayloadError::InvalidCode(code));
            }
            let reason = &payload[2..];
            if std::str::from_utf8(reason).is_err() {
                return Err(ClosePayloadError::InvalidReason);
            }
            Ok(Some((code, reason)))
        }
    }
}

/// Builds the payload for an outgoing close frame.
///
/// `None` produces an empty payload (no status code). Reasons are truncated to
/// 123 bytes on a UTF-8 character boundary.
pub fn build_close_payload(code: Option<u16>, reason: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + reason.len().min(MAX_CLOSE_REASON));
    if let Some(code) = code {
        out.extend_from_slice(&code.to_be_bytes());
        let mut end = reason.len().min(MAX_CLOSE_REASON);
        while end > 0 && !reason.is_char_boundary(end) {
            end -= 1;
        }
        out.extend_from_slice(&reason.as_bytes()[..end]);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decoder() -> HeaderDecoder {
        HeaderDecoder::new(1 << 20)
    }

    fn masked_frame(opcode: Opcode, payload: &[u8], key: [u8; 4]) -> Vec<u8> {
        let mut out = BytesMut::new();
        write_header(&mut out, true, false, opcode, Some(key), payload.len());
        let mut body = payload.to_vec();
        apply_mask(&mut body, key);
        out.extend_from_slice(&body);
        out.to_vec()
    }

    #[test]
    fn decodes_unmasked_small_frame() {
        let bytes = [0x81, 0x05, b'h', b'e', b'l', b'l', b'o'];
        let (header, len) = decoder().decode(&bytes).unwrap().unwrap();
        assert_eq!(len, 2);
        assert!(header.fin);
        assert_eq!(header.opcode, Opcode::Text);
        assert_eq!(header.payload_len, 5);
        assert_eq!(header.mask, None);
    }

    #[test]
    fn decodes_every_prefix_as_incomplete() {
        let bytes = masked_frame(Opcode::Binary, &[1, 2, 3, 4, 5], [9, 8, 7, 6]);
        for n in 0..6 {
            assert!(
                decoder().decode(&bytes[..n]).unwrap().is_none(),
                "prefix {n}"
            );
        }
        let (header, len) = decoder().decode(&bytes).unwrap().unwrap();
        assert_eq!(len, 6);
        assert_eq!(header.mask, Some([9, 8, 7, 6]));
        assert_eq!(header.payload_len, 5);
    }

    #[test]
    fn rejects_reserved_opcodes_and_bad_control_frames() {
        for opcode in [3u8, 4, 5, 6, 7, 0xB, 0xC, 0xD, 0xE, 0xF] {
            let err = decoder().decode(&[0x80 | opcode, 0x00]).unwrap_err();
            assert!(matches!(err, FrameError::Protocol(_)), "{opcode:#x}");
        }
        let err = decoder().decode(&[0x09, 0x00]).unwrap_err();
        assert!(matches!(err, FrameError::Protocol(_))); // ping with FIN clear
        let err = decoder().decode(&[0x89, 0x7E, 0x00, 0x7E]).unwrap_err();
        assert!(matches!(err, FrameError::Protocol(_))); // control payload 126
    }

    #[test]
    fn rejects_non_minimal_and_invalid_lengths() {
        let err = decoder().decode(&[0x81, 0x7E, 0x00, 0x05]).unwrap_err();
        assert!(matches!(err, FrameError::Protocol(_)));
        let mut bytes = vec![0x81, 0x7F];
        bytes.extend_from_slice(&1u64.to_be_bytes());
        let err = decoder().decode(&bytes).unwrap_err();
        assert!(matches!(err, FrameError::Protocol(_)));
        let mut bytes = vec![0x81, 0x7F];
        bytes.extend_from_slice(&(u64::MAX).to_be_bytes());
        let err = decoder().decode(&bytes).unwrap_err();
        assert!(matches!(err, FrameError::Protocol(_)));
    }

    #[test]
    fn reports_too_large_frames() {
        let mut bytes = vec![0x82, 0x7F];
        bytes.extend_from_slice(&(2u64 << 20).to_be_bytes());
        let err = decoder().decode(&bytes).unwrap_err();
        assert!(matches!(err, FrameError::TooLarge(2_097_152, 1_048_576)));
    }

    #[test]
    fn decodes_16_and_64_bit_lengths() {
        let mut bytes = vec![0x82, 0x7E, 0x01, 0x00];
        bytes.extend(std::iter::repeat_n(0u8, 256));
        let (header, len) = decoder().decode(&bytes).unwrap().unwrap();
        assert_eq!((header.payload_len, len), (256, 4));

        let mut bytes = vec![0x82, 0x7F];
        bytes.extend_from_slice(&70_000u64.to_be_bytes());
        let (header, len) = decoder().decode(&bytes).unwrap().unwrap();
        assert_eq!((header.payload_len, len), (70_000, 10));
    }

    #[test]
    fn header_roundtrips() {
        let cases: &[(usize, Option<[u8; 4]>)] = &[
            (0, None),
            (125, None),
            (126, Some([1, 2, 3, 4])),
            (65_535, Some([0, 0, 0, 0])),
            (65_536, None),
        ];
        for &(len, mask) in cases {
            let mut out = BytesMut::new();
            write_header(&mut out, true, false, Opcode::Binary, mask, len);
            let (header, used) = decoder().decode(&out).unwrap().unwrap();
            assert_eq!(used, out.len());
            assert_eq!(header.payload_len, len as u64);
            assert_eq!(header.mask, mask);
            assert_eq!(header.wire_len(), out.len());
        }
    }

    #[test]
    fn masking_is_symmetric_with_offsets() {
        let key = [0xDE, 0xAD, 0xBE, 0xEF];
        let original: Vec<u8> = (0..1000u32).map(|i| i as u8).collect();
        let mut masked = original.clone();
        apply_mask(&mut masked, key);
        assert_ne!(masked, original);
        apply_mask(&mut masked, key);
        assert_eq!(masked, original);

        // Masking in chunks with carried offsets must match masking at once.
        let mut once = original.clone();
        apply_mask(&mut once, key);
        let mut chunked = vec![0u8; original.len()];
        let mut offset = 0;
        for chunk in original.chunks(7) {
            let (dst, _) = chunked[offset..].split_at_mut(chunk.len());
            offset = mask_copy(chunk, dst, key, offset);
        }
        assert_eq!(chunked, once);

        let mut piece = original[3..900].to_vec();
        apply_mask_offset(&mut piece, key, 3);
        apply_mask_offset(&mut piece, key, 3);
        assert_eq!(piece, original[3..900]);
    }

    #[test]
    fn utf8_validator_accepts_split_code_points() {
        let text = "héllo wörld — 日本語 🚀";
        for split in 0..=text.len() {
            if !text.is_char_boundary(split) {
                continue;
            }
            let mut validator = Utf8Validator::new();
            validator.feed(&text.as_bytes()[..split]).unwrap();
            validator.feed(&text.as_bytes()[split..]).unwrap();
            validator.finish().unwrap();
        }
        let mut validator = Utf8Validator::new();
        for byte in text.as_bytes() {
            validator.feed(std::slice::from_ref(byte)).unwrap();
        }
        validator.finish().unwrap();
    }

    #[test]
    fn utf8_validator_rejects_invalid_sequences() {
        let invalid: &[&[u8]] = &[
            &[0xC0, 0x80],             // overlong
            &[0xC1, 0xBF],             // overlong
            &[0xE0, 0x80, 0x80],       // overlong
            &[0xED, 0xA0, 0x80],       // surrogate
            &[0xF5, 0x80, 0x80, 0x80], // > U+10FFFF
            &[0x80],                   // stray continuation
            &[0xFE],                   // invalid byte
            &[0xF0, 0x9F],             // truncated at end of message
        ];
        for bytes in invalid {
            let mut validator = Utf8Validator::new();
            let result = validator.feed(bytes).and_then(|_| validator.finish());
            assert!(result.is_err(), "{bytes:02x?}");
        }
        // A truncated sequence split across many chunks still fails at finish.
        let mut validator = Utf8Validator::new();
        validator.feed(&[0xF0]).unwrap();
        validator.feed(&[0x9F]).unwrap();
        validator.feed(&[0x8C]).unwrap();
        assert!(validator.finish().is_err());
    }

    #[test]
    fn close_payload_validation() {
        assert_eq!(parse_close_payload(&[]), Ok(None));
        assert_eq!(
            parse_close_payload(&[0x03]),
            Err(ClosePayloadError::InvalidLength)
        );
        assert_eq!(
            parse_close_payload(&[0x03, 0xE8, b'b', b'y', b'e']),
            Ok(Some((1000, &b"bye"[..])))
        );
        for code in [999u16, 1004, 1005, 1006, 1015, 1016, 2999, 5000] {
            let err = parse_close_payload(&code.to_be_bytes()).unwrap_err();
            assert_eq!(err, ClosePayloadError::InvalidCode(code));
        }
        for code in [
            1000u16, 1001, 1002, 1003, 1007, 1008, 1009, 1010, 1011, 1012, 1013, 1014, 3000, 4999,
        ] {
            assert!(parse_close_payload(&code.to_be_bytes()).is_ok(), "{code}");
        }
        assert_eq!(
            parse_close_payload(&[0x03, 0xE8, 0xFF]),
            Err(ClosePayloadError::InvalidReason)
        );
    }

    #[test]
    fn close_payload_truncates_on_char_boundary() {
        let payload = build_close_payload(Some(1000), "a".repeat(122).as_str());
        assert_eq!(payload.len(), 124);
        let payload = build_close_payload(Some(1001), &"é".repeat(100));
        assert_eq!(payload.len(), 2 + 122);
        let (_, reason) = parse_close_payload(&payload).unwrap().unwrap();
        assert_eq!(std::str::from_utf8(reason).unwrap(), "é".repeat(61));
        assert!(build_close_payload(None, "ignored").is_empty());
    }
}
