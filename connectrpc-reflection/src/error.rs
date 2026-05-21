//! Errors produced during builder construction.
//!
//! Runtime RPC errors travel via the in-stream `ErrorResponse` machinery
//! described in `service.rs`, not via this enum.

use std::fmt;

/// Failure modes when assembling a [`ReflectionService`](crate::ReflectionService).
///
/// All variants are user-facing only at build time; once `build()`
/// succeeds, the service does not surface these.
#[derive(Debug)]
pub enum BuildError {
    /// A serialized `FileDescriptorSet` slice could not be decoded.
    /// Wraps the underlying [`buffa::DecodeError`] so callers can
    /// pattern-match the wire-level failure (truncated bytes, wrong
    /// wire type, exceeded recursion depth, …).
    Decode(buffa::DecodeError),

    /// A `FileDescriptorProto` inside the registered set was rejected
    /// during index construction — for example, two distinct files
    /// claimed the same `name`, or message nesting exceeded the
    /// indexer's depth limit. The inner string explains the specific
    /// invariant that was violated.
    Invalid(String),
}

impl fmt::Display for BuildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Decode(e) => write!(f, "failed to decode FileDescriptorSet: {e}"),
            Self::Invalid(msg) => write!(f, "invalid descriptor: {msg}"),
        }
    }
}

impl std::error::Error for BuildError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Decode(e) => Some(e),
            Self::Invalid(_) => None,
        }
    }
}

impl From<buffa::DecodeError> for BuildError {
    fn from(e: buffa::DecodeError) -> Self {
        Self::Decode(e)
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;

    use super::*;
    use buffa::Message as _;
    use buffa_descriptor::generated::descriptor::FileDescriptorSet;

    /// Produce a real `buffa::DecodeError` by handing the decoder a
    /// slice that can't be a `FileDescriptorSet`. Used to drive both
    /// the `From<DecodeError>` conversion and the `Display`/`source`
    /// chain.
    fn decode_err() -> buffa::DecodeError {
        FileDescriptorSet::decode_from_slice(&[0xff, 0xff, 0xff, 0xff])
            .expect_err("garbage bytes must fail to decode")
    }

    #[test]
    fn from_decode_error_wraps_into_decode_variant() {
        let err: BuildError = decode_err().into();
        assert!(matches!(err, BuildError::Decode(_)));
    }

    #[test]
    fn decode_variant_display_includes_inner_message() {
        let err = BuildError::Decode(decode_err());
        let display = format!("{err}");
        assert!(
            display.starts_with("failed to decode FileDescriptorSet:"),
            "got: {display}"
        );
    }

    #[test]
    fn invalid_variant_display_renders() {
        let err = BuildError::Invalid("bad name".into());
        assert_eq!(format!("{err}"), "invalid descriptor: bad name");
    }

    #[test]
    fn decode_variant_chains_source() {
        let err = BuildError::Decode(decode_err());
        assert!(
            err.source().is_some(),
            "Decode must expose the underlying error via Error::source"
        );
    }

    #[test]
    fn invalid_variant_has_no_source() {
        let err = BuildError::Invalid("nope".into());
        assert!(err.source().is_none());
    }
}
