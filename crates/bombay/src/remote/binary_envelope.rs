//! Binary/zero-copy CBOR wire framing over Zenoh `ZBytes` (`B12`).
//!
//! Binary envelopes begin with [`BINARY_ENVELOPE_MAGIC`] (`b"BMB\x01"`),
//! followed by `u32_be(header_json_len)`, the authenticated JSON metadata
//! header (`WireBinding` + optional query/milestone fields validated via
//! [`json::check`]), and compact canonical CBOR payload bytes (where
//! [`bytes::Bytes`] encodes directly as a raw major-type-2 byte slice with
//! zero Base64 or JSON `[u8]` integer-array bloat).

use bytes::Bytes;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use super::envelope::{DecodedReply, EnvelopeError, RequestHead, WireBinding, decode_directive};
use crate::domain::wire::json;
use crate::domain::wire::query::{
    CommittedFraming, CommittedReplyFrame, DecodedReplyFrame, QueryCodecError, QueryWireDirective,
    ResponderIdentity, WireQueryDirective, decode_reply_frame as decode_domain_reply_frame,
};
use crate::ports::identity::RequestBinding;

/// Four-byte magic prefix distinguishing binary RPC frames from JSON objects.
pub(crate) const BINARY_ENVELOPE_MAGIC: &[u8; 4] = b"BMB\x01";

/// Declarative remote payload wire encoding (`B12`).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum WireEncoding {
    /// Protected JSON envelope (`wire = "json"`, default).
    #[default]
    Json,
    /// Binary length-prefixed metadata header + compact CBOR/raw-`Bytes` tail (`wire = "binary"`).
    Binary,
}

/// Why binary argument/output encoding or decoding failed (`B12`).
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum BinaryWireError {
    /// Expected a `wire = "binary"` frame, but received a JSON frame.
    #[error("expected binary wire frame, received JSON frame")]
    ExpectedBinaryFrame,
    /// Binary CBOR serialization failed.
    #[error("binary payload encoding failed: {0}")]
    Encode(Box<str>),
    /// Binary CBOR deserialization failed or trailing bytes remained.
    #[error("binary payload decoding failed: {0}")]
    Decode(Box<str>),
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct BinaryRequestHeader {
    bombay: WireBinding,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    query: Option<WireQueryDirective>,
}

pub(crate) struct SplitBinaryFrame<'a> {
    pub(crate) header_json: &'a [u8],
    pub(crate) payload: &'a [u8],
}

pub(crate) fn is_binary_frame(protected: &[u8]) -> bool {
    protected.starts_with(BINARY_ENVELOPE_MAGIC)
}

pub(crate) fn split_binary_frame(protected: &[u8]) -> Result<SplitBinaryFrame<'_>, json::Error> {
    let Some(after_magic) = protected.strip_prefix(BINARY_ENVELOPE_MAGIC) else {
        return Err(json::Error::OuterObject);
    };
    let Some((len_bytes, rest)) = after_magic.split_at_checked(4) else {
        return Err(json::Error::OuterObject);
    };
    let Ok(len_arr) = <[u8; 4]>::try_from(len_bytes) else {
        return Err(json::Error::OuterObject);
    };
    let Ok(header_len) = usize::try_from(u32::from_be_bytes(len_arr)) else {
        return Err(json::Error::OuterObject);
    };
    if header_len == 0 {
        return Err(json::Error::OuterObject);
    }
    let Some((header_json, payload)) = rest.split_at_checked(header_len) else {
        return Err(json::Error::OuterObject);
    };
    Ok(SplitBinaryFrame {
        header_json,
        payload,
    })
}

/// Pre-parse size and header check supporting both JSON and `BMB\x01` binary frames (`B12`).
pub(crate) fn check_wire_envelope(
    protected: &[u8],
    proof: &[u8],
    limits: &json::Limits,
) -> Result<(), json::Error> {
    if protected.len() > limits.input_bytes.get() {
        return Err(json::Error::InputBytes);
    }
    if proof.len() > limits.proof_bytes.get() {
        return Err(json::Error::ProofBytes);
    }
    if is_binary_frame(protected) {
        let split = split_binary_frame(protected)?;
        json::check(split.header_json, proof, limits)
    } else {
        json::check(protected, proof, limits)
    }
}

pub(crate) fn encode_cbor_value(value: &impl Serialize) -> Result<Bytes, BinaryWireError> {
    let mut out = Vec::new();
    ciborium::into_writer(value, &mut out)
        .map_err(|err| BinaryWireError::Encode(err.to_string().into_boxed_str()))?;
    Ok(Bytes::from(out))
}

pub(crate) fn decode_cbor_value<Value: DeserializeOwned>(
    mut bytes: &[u8],
) -> Result<Value, BinaryWireError> {
    let decoded: Value = ciborium::de::from_reader_with_recursion_limit(&mut bytes, 64)
        .map_err(|err| BinaryWireError::Decode(err.to_string().into_boxed_str()))?;
    if !bytes.is_empty() {
        return Err(BinaryWireError::Decode(
            "trailing bytes after binary CBOR payload".into(),
        ));
    }
    Ok(decoded)
}

fn frame_binary_envelope(header_json: &[u8], payload: &[u8]) -> Result<Vec<u8>, EnvelopeError> {
    let header_len =
        u32::try_from(header_json.len()).map_err(|_overflow| EnvelopeError::ProofFrame)?;
    if header_len == 0 {
        return Err(EnvelopeError::ProofFrame);
    }
    let total = BINARY_ENVELOPE_MAGIC
        .len()
        .checked_add(4)
        .and_then(|n| n.checked_add(header_json.len()))
        .and_then(|n| n.checked_add(payload.len()))
        .ok_or(EnvelopeError::ProofFrame)?;
    let mut framed = Vec::with_capacity(total);
    framed.extend_from_slice(BINARY_ENVELOPE_MAGIC);
    framed.extend_from_slice(&header_len.to_be_bytes());
    framed.extend_from_slice(header_json);
    framed.extend_from_slice(payload);
    Ok(framed)
}

pub(crate) fn encode_binary_request_preencoded(
    binding: &RequestBinding,
    directive: QueryWireDirective,
    cbor_payload: &[u8],
) -> Result<Vec<u8>, EnvelopeError> {
    let query = (directive != QueryWireDirective::default_command())
        .then(|| WireQueryDirective::from(directive));
    let header_json = serde_json::to_vec(&BinaryRequestHeader {
        bombay: WireBinding::try_from(binding)?,
        query,
    })?;
    frame_binary_envelope(&header_json, cbor_payload)
}

pub(crate) fn encode_binary_request(
    binding: &RequestBinding,
    directive: QueryWireDirective,
    arguments: &impl Serialize,
) -> Result<Vec<u8>, EnvelopeError> {
    let payload = encode_cbor_value(arguments).map_err(EnvelopeError::Binary)?;
    encode_binary_request_preencoded(binding, directive, &payload)
}

pub(crate) struct DecodedBinaryRequest {
    pub(crate) binding: RequestBinding,
    pub(crate) directive: QueryWireDirective,
    pub(crate) payload: Bytes,
}

pub(crate) fn decode_binary_request(
    protected: &[u8],
) -> Result<DecodedBinaryRequest, EnvelopeError> {
    let split = split_binary_frame(protected).map_err(|_err| EnvelopeError::ProofFrame)?;
    let header: BinaryRequestHeader = serde_json::from_slice(split.header_json)?;
    let binding = RequestBinding::try_from(header.bombay)?;
    let directive = decode_directive(header.query)?;
    Ok(DecodedBinaryRequest {
        binding,
        directive,
        payload: Bytes::copy_from_slice(split.payload),
    })
}

pub(crate) fn decode_binary_request_head(protected: &[u8]) -> Result<RequestHead, EnvelopeError> {
    let split = split_binary_frame(protected).map_err(|_err| EnvelopeError::ProofFrame)?;
    let header: BinaryRequestHeader = serde_json::from_slice(split.header_json)?;
    let binding = RequestBinding::try_from(header.bombay)?;
    let directive = decode_directive(header.query)?;
    Ok(RequestHead { binding, directive })
}

pub(crate) fn encode_binary_committed_reply(
    binding: &RequestBinding,
    responder: &ResponderIdentity,
    framing: CommittedFraming,
    payload: &[u8],
) -> Result<Vec<u8>, EnvelopeError> {
    let wire_binding = WireBinding::try_from(binding)?;
    let frame = match framing {
        CommittedFraming::Legacy => CommittedReplyFrame::legacy(wire_binding, &()),
        CommittedFraming::Explicit => CommittedReplyFrame::framed(wire_binding, responder, &()),
    };
    let header_json = serde_json::to_vec(&frame)?;
    frame_binary_envelope(&header_json, payload)
}

fn map_reply_codec_error(cause: QueryCodecError) -> EnvelopeError {
    match cause {
        QueryCodecError::Malformed(serde_error) => EnvelopeError::Malformed(serde_error),
        other => EnvelopeError::Query(other),
    }
}

pub(crate) fn decode_binary_committed_reply<Output: DeserializeOwned>(
    protected: &[u8],
    expected: &RequestBinding,
) -> Result<DecodedReply<Output>, EnvelopeError> {
    let split = split_binary_frame(protected).map_err(|_err| EnvelopeError::ProofFrame)?;
    let decoded = decode_domain_reply_frame::<WireBinding, ()>(split.header_json)
        .map_err(map_reply_codec_error)?;
    match decoded {
        DecodedReplyFrame::Accepted { .. } | DecodedReplyFrame::Overloaded { .. } => {
            Err(EnvelopeError::Binding)
        }
        DecodedReplyFrame::Committed {
            bombay, responder, ..
        } => {
            if &RequestBinding::try_from(bombay)? != expected {
                return Err(EnvelopeError::Binding);
            }
            let responder = responder.unwrap_or_else(|| ResponderIdentity {
                host: expected.target.clone(),
                epoch: None,
            });
            let output =
                decode_cbor_value::<Output>(split.payload).map_err(EnvelopeError::Binary)?;
            Ok(DecodedReply::Committed { responder, output })
        }
    }
}

pub(crate) fn peek_binary_reply_head(
    protected: &[u8],
    expected: &RequestBinding,
) -> Result<ResponderIdentity, EnvelopeError> {
    let split = split_binary_frame(protected).map_err(|_err| EnvelopeError::ProofFrame)?;
    let decoded = decode_domain_reply_frame::<WireBinding, ()>(split.header_json)
        .map_err(map_reply_codec_error)?;
    match decoded {
        DecodedReplyFrame::Accepted { .. } | DecodedReplyFrame::Overloaded { .. } => {
            Err(EnvelopeError::Binding)
        }
        DecodedReplyFrame::Committed {
            bombay, responder, ..
        } => {
            if &RequestBinding::try_from(bombay)? != expected {
                return Err(EnvelopeError::Binding);
            }
            Ok(responder.unwrap_or_else(|| ResponderIdentity {
                host: expected.target.clone(),
                epoch: None,
            }))
        }
    }
}
