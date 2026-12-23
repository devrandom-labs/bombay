//! Bounded `stdin`/`stdout` frame codec of one child process (`B7`).

use bytes::{BufMut, Bytes, BytesMut};
use tokio_util::codec::{Decoder, Encoder};

use crate::ports::process::FrameCodecKind;

pub(super) enum FrameDecodeError {
    TooLarge(usize),
    Io,
}

impl From<std::io::Error> for FrameDecodeError {
    fn from(_error: std::io::Error) -> Self {
        Self::Io
    }
}

#[derive(Clone, Copy)]
pub(super) struct ProcessFrameCodec {
    framing: FrameCodecKind,
    discarding_line: Option<usize>,
}

impl ProcessFrameCodec {
    pub(super) const fn new(framing: FrameCodecKind) -> Self {
        Self {
            framing,
            discarding_line: None,
        }
    }
}

impl Decoder for ProcessFrameCodec {
    type Item = Bytes;
    type Error = FrameDecodeError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        match self.framing {
            FrameCodecKind::LineDelimited { max_frame_bytes } => {
                let max = max_frame_bytes.get();
                if let Some(discarded) = self.discarding_line {
                    if let Some(pos) = src.iter().position(|&b| b == b'\n') {
                        let total = discarded.saturating_add(pos);
                        let _dropped = src.split_to(pos + 1);
                        self.discarding_line = None;
                        return Err(FrameDecodeError::TooLarge(total));
                    }
                    let total = discarded.saturating_add(src.len());
                    src.clear();
                    self.discarding_line = Some(total);
                    return Ok(None);
                }
                if let Some(pos) = src.iter().position(|&b| b == b'\n') {
                    let mut line = src.split_to(pos + 1);
                    line.truncate(pos);
                    if line.len() > max {
                        return Err(FrameDecodeError::TooLarge(line.len()));
                    }
                    if line.last() == Some(&b'\r') {
                        line.truncate(line.len() - 1);
                    }
                    return Ok(Some(line.freeze()));
                }
                if src.len() > max {
                    let seen = src.len();
                    src.clear();
                    self.discarding_line = Some(seen);
                }
                Ok(None)
            }
            FrameCodecKind::LengthPrefixed { max_frame_bytes } => {
                if src.len() < 4 {
                    return Ok(None);
                }
                let len = u32::from_be_bytes([src[0], src[1], src[2], src[3]]) as usize;
                if len > max_frame_bytes.get() {
                    src.clear();
                    return Err(FrameDecodeError::TooLarge(len));
                }
                if src.len() < 4 + len {
                    src.reserve(4 + len - src.len());
                    return Ok(None);
                }
                let _header = src.split_to(4);
                Ok(Some(src.split_to(len).freeze()))
            }
        }
    }

    fn decode_eof(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if let Some(discarded) = self.discarding_line.take() {
            let total = discarded.saturating_add(buf.len());
            buf.clear();
            return Err(FrameDecodeError::TooLarge(total));
        }
        if let Some(frame) = self.decode(buf)? {
            return Ok(Some(frame));
        }
        match self.framing {
            FrameCodecKind::LineDelimited { max_frame_bytes } if !buf.is_empty() => {
                let mut tail = buf.split();
                if tail.len() > max_frame_bytes.get() {
                    return Err(FrameDecodeError::TooLarge(tail.len()));
                }
                if tail.last() == Some(&b'\r') {
                    tail.truncate(tail.len() - 1);
                }
                Ok(Some(tail.freeze()))
            }
            FrameCodecKind::LineDelimited { .. } | FrameCodecKind::LengthPrefixed { .. } => {
                buf.clear();
                Ok(None)
            }
        }
    }
}

impl Encoder<Bytes> for ProcessFrameCodec {
    type Error = std::io::Error;

    fn encode(&mut self, item: Bytes, dst: &mut BytesMut) -> Result<(), Self::Error> {
        match self.framing {
            FrameCodecKind::LineDelimited { .. } => {
                dst.reserve(item.len().saturating_add(1));
                dst.put(item);
                dst.put_u8(b'\n');
                Ok(())
            }
            FrameCodecKind::LengthPrefixed { .. } => {
                let Ok(len) = u32::try_from(item.len()) else {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "length-prefixed frame exceeds u32::MAX",
                    ));
                };
                dst.reserve(item.len().saturating_add(4));
                dst.put_u32(len);
                dst.put(item);
                Ok(())
            }
        }
    }
}
