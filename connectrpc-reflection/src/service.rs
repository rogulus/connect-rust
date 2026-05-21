//! [`ReflectionService`] — user-facing wrapper around the runtime
//! descriptor index, with router-registration helpers.
//!
//! The per-version trait impls live in [`v1`] and [`v1alpha`]. Both
//! forward into [`dispatch::dispatch`](crate::dispatch::dispatch) via
//! the normalized [`ReflectRequest`](crate::dispatch::ReflectRequest)
//! shape, so the bidi loop is written once even though we expose two
//! wire-distinct services.

use std::sync::Arc;

use connectrpc::Router;

use crate::builder::ReflectionServiceBuilder;
use crate::state::ReflectionState;

pub(crate) mod v1;
pub(crate) mod v1alpha;

/// gRPC-compatible server reflection service backed by one or more
/// `FileDescriptorSet`s the user supplied at build time.
///
/// Construct via [`ReflectionService::builder`].
///
/// The same `ReflectionService` exposes both `grpc.reflection.v1` and
/// `grpc.reflection.v1alpha` — modern clients (grpcurl, the grpc
/// conformance reflection client) try v1 first and fall back to
/// v1alpha. Use [`v1_only`](Self::v1_only) /
/// [`v1alpha_only`](Self::v1alpha_only) to expose just one.
pub struct ReflectionService {
    state: Arc<ReflectionState>,
}

impl ReflectionService {
    /// Start configuring a reflection service.
    #[must_use]
    pub fn builder() -> ReflectionServiceBuilder<'static> {
        ReflectionServiceBuilder::new()
    }

    pub(crate) fn from_state(state: ReflectionState) -> Self {
        Self {
            state: Arc::new(state),
        }
    }

    /// Register both v1 and v1alpha routes on `router`.
    ///
    /// This is what you want in almost every case — clients probe v1
    /// first and only fall back to v1alpha when they see
    /// `Unimplemented` for the v1 path.
    #[must_use]
    pub fn into_router(self, router: Router) -> Router {
        use crate::connect::grpc::reflection::v1::ServerReflectionExt as _V1Ext;
        use crate::connect::grpc::reflection::v1alpha::ServerReflectionExt as _V1AlphaExt;

        let v1 = Arc::new(v1::ServiceImpl::new(Arc::clone(&self.state)));
        let v1alpha = Arc::new(v1alpha::ServiceImpl::new(Arc::clone(&self.state)));
        let router = _V1Ext::register(v1, router);
        _V1AlphaExt::register(v1alpha, router)
    }

    /// Register only the v1 routes.
    #[must_use]
    pub fn v1_only(self) -> V1Only {
        V1Only { state: self.state }
    }

    /// Register only the v1alpha routes.
    #[must_use]
    pub fn v1alpha_only(self) -> V1AlphaOnly {
        V1AlphaOnly { state: self.state }
    }
}

impl std::fmt::Debug for ReflectionService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReflectionService").finish_non_exhaustive()
    }
}

/// Service that exposes only the v1 reflection routes. Produced by
/// [`ReflectionService::v1_only`].
pub struct V1Only {
    state: Arc<ReflectionState>,
}

impl V1Only {
    /// Register the v1 routes on `router`.
    #[must_use]
    pub fn into_router(self, router: Router) -> Router {
        use crate::connect::grpc::reflection::v1::ServerReflectionExt as Ext;
        let svc = Arc::new(v1::ServiceImpl::new(self.state));
        Ext::register(svc, router)
    }
}

impl std::fmt::Debug for V1Only {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("V1Only").finish_non_exhaustive()
    }
}

/// Service that exposes only the v1alpha reflection routes. Produced
/// by [`ReflectionService::v1alpha_only`].
pub struct V1AlphaOnly {
    state: Arc<ReflectionState>,
}

impl V1AlphaOnly {
    /// Register the v1alpha routes on `router`.
    #[must_use]
    pub fn into_router(self, router: Router) -> Router {
        use crate::connect::grpc::reflection::v1alpha::ServerReflectionExt as Ext;
        let svc = Arc::new(v1alpha::ServiceImpl::new(self.state));
        Ext::register(svc, router)
    }
}

impl std::fmt::Debug for V1AlphaOnly {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("V1AlphaOnly").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn svc() -> ReflectionService {
        ReflectionService::builder()
            .build()
            .expect("default build with self-describing FDS")
    }

    /// `Debug` impls finish_non_exhaustive — confirm they don't leak
    /// state and produce the expected shape. Cheap regression guard.
    #[test]
    fn debug_impls_render() {
        assert_eq!(format!("{:?}", svc()), "ReflectionService { .. }");
        assert_eq!(format!("{:?}", svc().v1_only()), "V1Only { .. }");
        assert_eq!(format!("{:?}", svc().v1alpha_only()), "V1AlphaOnly { .. }");
    }

    /// `into_router` flavors all return a router that compiles — the
    /// happy-path call sites the user actually writes. Wire-level
    /// behaviour is covered by `tests/integration.rs`.
    #[test]
    fn into_router_flavors_compile() {
        let _ = svc().into_router(Router::new());
        let _ = svc().v1_only().into_router(Router::new());
        let _ = svc().v1alpha_only().into_router(Router::new());
    }
}
