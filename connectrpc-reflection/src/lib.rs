//! gRPC Server Reflection service for `connectrpc`.
//!
//! Wire-compatible with [`grpc.reflection.v1.ServerReflection`] and its
//! `v1alpha` sibling, so `grpcurl`, the connect/grpc conformance
//! reflection client, and the rest of the grpc-cli ecosystem just work.
//!
//! Conceptually modeled on [`connectrpc.com/grpcreflect`] (Go) and
//! [`tonic-reflection`] (Rust). The user is responsible for handing
//! the service a serialized `FileDescriptorSet` covering every proto
//! they want exposed. Use
//! [`connectrpc_build::Config::file_descriptor_set_out`][cfg_fds] to
//! emit the bytes at build time and [`include_file_descriptor_set!`]
//! (re-exported from `connectrpc`) to embed them.
//!
//! # Why explicit registration?
//!
//! The Go ecosystem's `connectrpc.com/grpcreflect` is unusually
//! small because it leans on `protoregistry.GlobalFiles`, a process-
//! global descriptor registry that the protobuf-go runtime populates
//! via `init()` functions baked into every generated `.pb.go` file.
//! Users pass only service *names*; the FDP bytes come from the
//! registry as a side-effect of linking the generated package.
//!
//! Rust has no equivalent. No `init()`, no stable cross-platform
//! self-registration: `inventory` / `linkme` / `ctor` get close but
//! are fragile across compilers, linker flags, and dynamic-library
//! boundaries — not the kind of mechanism a published library should
//! depend on. So we follow [`tonic-reflection`]'s shape: the user
//! explicitly hands the service the bytes their build produced. The
//! cost is two extra lines compared to Go (one `build.rs` setter,
//! one `include_file_descriptor_set!` call); everything else is
//! kept ergonomic.
//!
//! # Quick start
//!
//! ```ignore
//! // build.rs
//! connectrpc_build::Config::new()
//!     .files(&["proto/my_service.proto"])
//!     .includes(&["proto/"])
//!     .include_file("_connectrpc.rs")
//!     .file_descriptor_set_out("my.fds.bin")
//!     .compile()
//!     .unwrap();
//! ```
//!
//! ```ignore
//! // src/main.rs
//! use connectrpc::Router;
//! use connectrpc_reflection::{ReflectionService, include_file_descriptor_set};
//!
//! const FDS: &[u8] = include_file_descriptor_set!("my.fds.bin");
//!
//! let svc = ReflectionService::builder()
//!     .register_encoded_file_descriptor_set(FDS)
//!     .build()
//!     .expect("descriptor set decodes");
//!
//! // Mounts both v1 and v1alpha paths under one shared state.
//! let router = svc.into_router(Router::new());
//! ```
//!
//! # Common pitfalls
//!
//! - **Missing imports in your FDS**: every proto your registered set
//!   `import`s must also live in the set. `protoc --include_imports`
//!   handles this for you, and `connectrpc_build::Config::file_descriptor_set_out`
//!   passes that flag automatically. A hand-rolled FDS without
//!   `--include_imports` will appear to work for top-level queries
//!   but make `file_by_filename(<dep>)` silently return `NotFound`.
//!
//! - **Malformed requests terminate the bidi stream**: if a client
//!   sends `ServerReflectionRequest { message_request: None, .. }`
//!   the server closes the stream with `InvalidArgument` (matching
//!   the gRPC reference behaviour). Any pipelined requests sent after
//!   the malformed one are lost. Validate the oneof on the client
//!   side before sending.
//!
//! [`grpc.reflection.v1.ServerReflection`]: https://github.com/grpc/grpc-proto/blob/master/grpc/reflection/v1/reflection.proto
//! [`connectrpc.com/grpcreflect`]: https://pkg.go.dev/connectrpc.com/grpcreflect
//! [`tonic-reflection`]: https://docs.rs/tonic-reflection
//! [cfg_fds]: https://docs.rs/connectrpc-build/latest/connectrpc_build/struct.Config.html#method.file_descriptor_set_out

mod builder;
mod dispatch;
mod error;
mod service;
mod state;

// Checked-in generated proto + connect code. Regenerate via
// `task connectrpc-reflection:generate` whenever the vendored
// `proto/grpc/reflection/v1{,alpha}/reflection.proto` changes (which is
// approximately never — it's a stable upstream protocol).
//
// Clippy allows justified by the generated content:
//   - `upper_case_acronyms`: catches bare all-caps acronyms in
//     adjacent generated enums.
//   - `enum_variant_names`: every variant of `MessageResponse` shares
//     the `Response` suffix because the upstream proto names them
//     that way (`FileDescriptorResponse`, `ListServicesResponse`,
//     etc.). We can't rename the wire types.
#[allow(clippy::upper_case_acronyms, clippy::enum_variant_names)]
#[path = "generated/connect/mod.rs"]
mod connect;
#[allow(clippy::upper_case_acronyms, clippy::enum_variant_names)]
#[path = "generated/buffa/mod.rs"]
mod proto;

pub use builder::ReflectionServiceBuilder;
pub use error::BuildError;
pub use service::ReflectionService;

/// Re-export of [`connectrpc::include_file_descriptor_set!`] so this
/// crate is self-contained — users don't have to know which sibling
/// crate the macro happens to live on. Wraps `include_bytes!` on a
/// path under `$OUT_DIR`; pair with
/// [`connectrpc_build::Config::file_descriptor_set_out`][cfg] in
/// `build.rs`.
///
/// [cfg]: https://docs.rs/connectrpc-build/latest/connectrpc_build/struct.Config.html#method.file_descriptor_set_out
pub use connectrpc::include_file_descriptor_set;

/// Fully-qualified name of the v1 reflection service:
/// `"grpc.reflection.v1.ServerReflection"`.
pub const SERVER_REFLECTION_V1_SERVICE_NAME: &str =
    connect::grpc::reflection::v1::SERVER_REFLECTION_SERVICE_NAME;

/// Fully-qualified name of the deprecated v1alpha reflection service:
/// `"grpc.reflection.v1alpha.ServerReflection"`. Older clients
/// (including some shipping versions of grpcurl) speak only this
/// version.
pub const SERVER_REFLECTION_V1ALPHA_SERVICE_NAME: &str =
    connect::grpc::reflection::v1alpha::SERVER_REFLECTION_SERVICE_NAME;

/// Generated client for the v1 reflection service. Re-exported at the
/// crate root so probe-loop authors don't have to dig into [`wire`]
/// for the type they're most likely to want. The deprecated v1alpha
/// client lives at [`wire::v1alpha::ServerReflectionClient`].
pub use connect::grpc::reflection::v1::ServerReflectionClient;

// Compile-time guard: every public type the user might hold across
// an `.await` or share between tasks must stay `Send + Sync`. A
// future field that breaks the bound would silently fail to mount on
// a router. Catch it here, on every type the user can name.
const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<ReflectionService>();
    assert_send_sync::<service::V1Only>();
    assert_send_sync::<service::V1AlphaOnly>();
    assert_send_sync::<ReflectionServiceBuilder<'static>>();
};

/// Re-exports of the generated wire types so downstream crates can
/// build clients and assemble requests/responses without regenerating
/// the proto themselves.
pub mod wire {
    pub mod v1 {
        pub use crate::connect::grpc::reflection::v1::ServerReflectionClient;
        pub use crate::proto::grpc::reflection::v1::__buffa::oneof::{
            server_reflection_request::MessageRequest, server_reflection_response::MessageResponse,
        };
        pub use crate::proto::grpc::reflection::v1::{
            ExtensionNumberResponse, ExtensionRequest, FileDescriptorResponse, ListServiceResponse,
            ServerReflectionRequest, ServerReflectionResponse, ServiceResponse,
        };
    }
    pub mod v1alpha {
        pub use crate::connect::grpc::reflection::v1alpha::ServerReflectionClient;
        pub use crate::proto::grpc::reflection::v1alpha::__buffa::oneof::{
            server_reflection_request::MessageRequest, server_reflection_response::MessageResponse,
        };
        pub use crate::proto::grpc::reflection::v1alpha::{
            ExtensionNumberResponse, ExtensionRequest, FileDescriptorResponse, ListServiceResponse,
            ServerReflectionRequest, ServerReflectionResponse, ServiceResponse,
        };
    }
}
