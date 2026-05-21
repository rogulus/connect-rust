//! Builder API. Constructs the runtime [`ReflectionService`] from one
//! or more `FileDescriptorSet` inputs.

use buffa::Message as _;
use buffa_descriptor::generated::descriptor::FileDescriptorSet;

use crate::error::BuildError;
use crate::service::ReflectionService;
use crate::state::ReflectionState;

/// Builder for [`ReflectionService`].
///
/// Acquire via [`ReflectionService::builder`]. See the
/// [crate-level docs][crate] for a worked example.
///
/// # Lifetime parameter
///
/// `'a` exists so [`register_encoded_file_descriptor_set`] can accept
/// non-`'static` byte slices (e.g. descriptors loaded at runtime).
/// The most common input is `include_file_descriptor_set!(...)`, which
/// produces `&'static [u8]` — the lifetime then defaults to `'static`
/// and disappears from inference.
///
/// [`register_encoded_file_descriptor_set`]: Self::register_encoded_file_descriptor_set
#[derive(Debug, Default)]
pub struct ReflectionServiceBuilder<'a> {
    /// Borrowed bytes; we don't copy them, just keep the reference
    /// until `build()` consumes the builder.
    encoded_sets: Vec<&'a [u8]>,
    decoded_sets: Vec<FileDescriptorSet>,
    explicit_service_names: Vec<String>,
    /// When `true`, only [`explicit_service_names`] are advertised in
    /// `list_services`. `false` (the default) means "advertise every
    /// service we can find in the registered descriptors."
    explicit_only: bool,
    /// Whether to auto-register the reflection service's own proto so
    /// reflection is self-describing. Default `true`.
    self_describing: bool,
}

impl<'a> ReflectionServiceBuilder<'a> {
    pub(crate) fn new() -> Self {
        Self {
            encoded_sets: Vec::new(),
            decoded_sets: Vec::new(),
            explicit_service_names: Vec::new(),
            explicit_only: false,
            self_describing: true,
        }
    }

    /// Register a decoded `FileDescriptorSet`. Useful when the user
    /// already has one in hand (e.g. from a runtime descriptor source).
    /// Most users want
    /// [`register_encoded_file_descriptor_set`](Self::register_encoded_file_descriptor_set)
    /// instead.
    #[must_use]
    pub fn register_file_descriptor_set(mut self, fds: FileDescriptorSet) -> Self {
        self.decoded_sets.push(fds);
        self
    }

    /// Register a serialized `FileDescriptorSet`. The slice is held by
    /// reference until [`build`](Self::build) decodes it; pass output
    /// from [`connectrpc::include_file_descriptor_set!`] here.
    #[must_use]
    pub fn register_encoded_file_descriptor_set(mut self, bytes: &'a [u8]) -> Self {
        self.encoded_sets.push(bytes);
        self
    }

    /// Add a service name to the `list_services` allow-list.
    ///
    /// Pure accumulator: calling this method has no effect unless
    /// [`explicit_services_only(true)`](Self::explicit_services_only)
    /// is also called. This split avoids the surprise where a single
    /// `with_service_name` call silently hides every *other* service
    /// from the registered descriptors (the shape tonic-reflection
    /// ships, where the mode-flip is implicit).
    ///
    /// Use the generated service-name constant
    /// (e.g. `MY_SERVICE_SERVICE_NAME`) to avoid typos. Names are
    /// matched byte-for-byte against the indexer — no trimming or
    /// Unicode normalization is applied.
    ///
    /// See also: [`explicit_services_only`](Self::explicit_services_only).
    #[must_use]
    pub fn with_service_name(mut self, name: impl Into<String>) -> Self {
        self.explicit_service_names.push(name.into());
        self
    }

    /// Restrict `list_services` to the names supplied via
    /// [`with_service_name`](Self::with_service_name). Default
    /// `false`: every service found in the registered descriptors is
    /// advertised.
    ///
    /// Useful when a registered `FileDescriptorSet` contains services
    /// the user did not actually mount on this server.
    ///
    /// See also: [`with_service_name`](Self::with_service_name).
    #[must_use]
    pub fn explicit_services_only(mut self, enabled: bool) -> Self {
        self.explicit_only = enabled;
        self
    }

    /// Whether the reflection service describes itself: the crate
    /// ships pre-built descriptors for `grpc.reflection.v1` and
    /// `v1alpha`, and by default registers them so a client can ask
    /// reflection about itself (`file_containing_symbol(
    /// "grpc.reflection.v1.ServerReflection")`).
    ///
    /// Default: `true`. Pass `false` to hide the reflection proto
    /// from the index — typically because you have a strict allow-list
    /// of advertised services and don't want `grpcurl` to discover
    /// reflection's own definition.
    #[must_use]
    pub fn self_describing(mut self, enabled: bool) -> Self {
        self.self_describing = enabled;
        self
    }

    /// Consume the builder and produce a service.
    ///
    /// # Errors
    ///
    /// Returns [`BuildError::Decode`] when any registered encoded slice
    /// cannot be parsed as a `FileDescriptorSet`, or
    /// [`BuildError::Invalid`] when the resulting descriptor pool is
    /// internally inconsistent.
    pub fn build(self) -> Result<ReflectionService, BuildError> {
        // Operator-side guard: empty or duplicate names in the
        // `with_service_name` list are almost certainly a typo. They
        // would silently advertise a phantom service via
        // `list_services` and never resolve in `file_containing_symbol`.
        // Reject up-front so the failure mode is a clear `BuildError`
        // at startup instead of a confused client.
        if self.explicit_only {
            let mut seen = std::collections::HashSet::new();
            for name in &self.explicit_service_names {
                if name.is_empty() {
                    return Err(BuildError::Invalid(
                        "with_service_name(...) requires a non-empty service name".into(),
                    ));
                }
                if !seen.insert(name.as_str()) {
                    return Err(BuildError::Invalid(format!(
                        "with_service_name({name:?}) supplied more than once"
                    )));
                }
            }
        }

        let mut sets = self.decoded_sets;
        for bytes in self.encoded_sets {
            sets.push(FileDescriptorSet::decode_from_slice(bytes)?);
        }
        if self.self_describing {
            sets.push(reflection_v1_fds()?);
            sets.push(reflection_v1alpha_fds()?);
        }
        let state = ReflectionState::build(
            sets,
            if self.explicit_only {
                Some(self.explicit_service_names)
            } else {
                None
            },
        )?;
        Ok(ReflectionService::from_state(state))
    }
}

/// Pre-built `FileDescriptorSet` for `grpc.reflection.v1`. Shipped with
/// the crate so reflection is self-describing without the user passing
/// reflection's own bytes in.
fn reflection_v1_fds() -> Result<FileDescriptorSet, BuildError> {
    const BYTES: &[u8] = include_bytes!("../proto/grpc/reflection/v1/reflection.fds.bin");
    Ok(FileDescriptorSet::decode_from_slice(BYTES)?)
}

/// Pre-built `FileDescriptorSet` for `grpc.reflection.v1alpha`.
fn reflection_v1alpha_fds() -> Result<FileDescriptorSet, BuildError> {
    const BYTES: &[u8] = include_bytes!("../proto/grpc/reflection/v1alpha/reflection.fds.bin");
    Ok(FileDescriptorSet::decode_from_slice(BYTES)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_builder_is_self_describing_and_not_explicit_only() {
        let b = ReflectionServiceBuilder::new();
        assert!(b.self_describing);
        assert!(!b.explicit_only);
    }

    #[test]
    fn with_service_name_is_pure_accumulator() {
        let b = ReflectionServiceBuilder::new()
            .with_service_name("acme.A")
            .with_service_name("acme.B");
        // Doesn't flip the mode on its own — the user must opt in.
        assert!(!b.explicit_only);
        assert_eq!(b.explicit_service_names, vec!["acme.A", "acme.B"]);
    }

    #[test]
    fn explicit_services_only_is_an_independent_switch() {
        let b = ReflectionServiceBuilder::new()
            .with_service_name("acme.A")
            .explicit_services_only(true);
        assert!(b.explicit_only);
        assert_eq!(b.explicit_service_names, vec!["acme.A"]);
    }

    /// `with_service_name` calls landing *after* `explicit_services_only`
    /// must still take effect. Guards against a refactor that captured
    /// state on each call instead of reading it at `build()` time.
    #[test]
    fn with_service_name_after_explicit_switch_is_accumulated() {
        let b = ReflectionServiceBuilder::new()
            .explicit_services_only(true)
            .with_service_name("acme.A")
            .with_service_name("acme.B");
        assert!(b.explicit_only);
        assert_eq!(b.explicit_service_names, vec!["acme.A", "acme.B"]);
    }

    #[test]
    fn build_rejects_empty_explicit_service_name() {
        let err = ReflectionServiceBuilder::new()
            .explicit_services_only(true)
            .with_service_name("")
            .build()
            .unwrap_err();
        assert!(format!("{err}").contains("non-empty"), "got: {err}");
    }

    #[test]
    fn build_rejects_duplicate_explicit_service_names() {
        let err = ReflectionServiceBuilder::new()
            .explicit_services_only(true)
            .with_service_name("acme.A")
            .with_service_name("acme.A")
            .build()
            .unwrap_err();
        assert!(format!("{err}").contains("more than once"), "got: {err}");
    }

    /// Validation only runs when `explicit_services_only(true)` — the
    /// names are dead state otherwise, so junk in there is harmless.
    /// Confirms we don't break the no-op path.
    #[test]
    fn build_ignores_explicit_names_when_switch_is_off() {
        ReflectionServiceBuilder::new()
            .with_service_name("") // empty but unused
            .with_service_name("acme.A")
            .with_service_name("acme.A") // duplicate but unused
            .build()
            .expect("explicit names must be ignored when explicit_services_only is false");
    }

    #[test]
    fn shipped_reflection_descriptors_decode() {
        // The checked-in `*.fds.bin` files must round-trip through
        // buffa's decoder; a corrupt or stale binary would break the
        // self-describing build path silently.
        let v1 = reflection_v1_fds().expect("v1 decodes");
        let v1alpha = reflection_v1alpha_fds().expect("v1alpha decodes");
        assert!(!v1.file.is_empty(), "v1 fds must contain at least one file");
        assert!(
            !v1alpha.file.is_empty(),
            "v1alpha fds must contain at least one file"
        );
    }
}
