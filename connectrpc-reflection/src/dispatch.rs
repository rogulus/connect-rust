//! Shared dispatch logic for the reflection bidi handler.
//!
//! v1 and v1alpha are wire-compatible: same oneof variants, same
//! semantics, same response shapes — only the proto `package` differs.
//! We define a single dispatch routine that operates on a normalized
//! request shape ([`ReflectRequest`]) and produces a normalized
//! response ([`ReflectResponse`]). Per-version adapters convert
//! to/from the generated oneof types at the seam.
//!
//! Errors that the spec maps to in-stream `ErrorResponse` payloads
//! (e.g. unknown service / symbol) are returned as
//! `ReflectResponse::Error`, not as `Result::Err` — the bidi stream
//! stays open so the client can issue follow-up requests.

use std::collections::VecDeque;
use std::sync::Arc;

use buffa::Message as _;
use buffa_descriptor::generated::descriptor::FileDescriptorProto;
use connectrpc::ErrorCode;

use crate::state::ReflectionState;

/// Normalized reflection request. Both v1 and v1alpha decode to this
/// shape before dispatch.
#[derive(Debug, Clone)]
pub(crate) enum ReflectRequest {
    FileByFilename(String),
    FileContainingSymbol(String),
    /// Stubbed in the first cut — see the README `# Compatibility`
    /// section. We carry the request through so the dispatcher can
    /// emit a structured `ErrorResponse`.
    FileContainingExtension {
        containing_type: String,
        extension_number: i32,
    },
    /// Stubbed in the first cut — see `# Compatibility`.
    AllExtensionNumbersOfType(String),
    ListServices,
}

/// Normalized reflection response.
#[derive(Debug, Clone)]
pub(crate) enum ReflectResponse {
    /// `FileDescriptorResponse` — one or more encoded
    /// `FileDescriptorProto`s. Per the spec the response is a list
    /// even when only one file is returned; we currently return the
    /// requested file without eagerly walking imports.
    FileDescriptor { encoded_files: Vec<Vec<u8>> },
    /// `ExtensionNumberResponse`. Always empty in the first cut —
    /// matches tonic-reflection's `grpcurl`-compat behaviour.
    ExtensionNumbers {
        base_type_name: String,
        numbers: Vec<i32>,
    },
    /// `ListServiceResponse`. Service names are in the order the
    /// indexer produced (sorted by default, user-supplied order when
    /// `with_service_name` was called).
    ListServices(Vec<String>),
    /// `ErrorResponse` — the wire-format in-stream error. The
    /// `code` is the gRPC numeric status code; we use NotFound for
    /// missing symbols and Unimplemented for the extension stubs.
    Error { code: i32, message: String },
}

/// Per-stream dedup of already-emitted file descriptors.
///
/// Reflection's bidi handler maintains two distinct dedup layers:
///
/// 1. **Per-response** ([`encode_files`]'s local `visited` set) —
///    prevents the BFS over `dependency` from revisiting a file
///    within a single request's traversal. Required because hand-
///    crafted descriptor sets could (incorrectly) declare import
///    cycles; valid proto imports are a DAG.
/// 2. **Per-stream** (this type) — the spec lets the server skip
///    files already sent in *earlier* responses on the same bidi
///    stream. Clients (grpcurl) cache what they've seen and don't
///    need the bytes again.
///
/// Storage is bounded by the *server's* registered filename count (a
/// constant), not by anything an attacker can grow.
#[derive(Default)]
pub(crate) struct StreamDedup {
    sent_files: std::collections::HashSet<String>,
}

impl StreamDedup {
    pub(crate) fn new() -> Self {
        Self::default()
    }
}

/// Dispatch a single normalized request. Pure function of
/// `(state, req, dedup) → response`. The `dedup` argument is mutated
/// to record any files we returned.
pub(crate) fn dispatch(
    state: &Arc<ReflectionState>,
    req: ReflectRequest,
    dedup: &mut StreamDedup,
) -> ReflectResponse {
    match req {
        ReflectRequest::FileByFilename(name) => match state.file_by_filename(&name) {
            Some(fd) => encode_files(state, fd, dedup),
            None => not_found(format!("file {name:?} not found")),
        },
        ReflectRequest::FileContainingSymbol(symbol) => {
            match state.file_containing_symbol(&symbol) {
                Some(fd) => encode_files(state, fd, dedup),
                None => not_found(format!("symbol {symbol:?} not found")),
            }
        }
        ReflectRequest::FileContainingExtension {
            containing_type,
            extension_number,
        } => {
            // Extensions are deliberately stubbed in the first cut — see
            // `# Compatibility` in lib.rs. Reporting NotFound (rather
            // than Unimplemented) matches tonic-reflection: most clients
            // treat both the same and NotFound keeps the stream open.
            not_found(format!(
                "extension {extension_number} on {containing_type:?} not found \
                 (extensions are not supported in the current build)"
            ))
        }
        ReflectRequest::AllExtensionNumbersOfType(type_name) => {
            // grpcurl crashes if this RPC returns an error, so we
            // return an empty list instead (tonic-reflection ships the
            // same workaround citing tonic#1077).
            ReflectResponse::ExtensionNumbers {
                base_type_name: type_name,
                numbers: Vec::new(),
            }
        }
        ReflectRequest::ListServices => {
            ReflectResponse::ListServices(state.service_names().to_vec())
        }
    }
}

/// Encode `fd` plus its transitive `dependency` closure as a
/// `FileDescriptorResponse`. Files already sent on this stream (as
/// tracked by `dedup`) are skipped, so the response carries only the
/// previously-unseen subset of the closure. If everything in the
/// closure has been seen, the response carries an empty file list —
/// the spec explicitly permits both shapes.
///
/// Spec reference: <https://github.com/grpc/grpc/blob/master/doc/server-reflection.md>
/// — "the queries will also return all transitive dependencies of the
/// returned file" + "The reflection service is allowed to avoid
/// sending FileDescriptorProtos that were previously sent."
fn encode_files(
    state: &Arc<ReflectionState>,
    root: &Arc<FileDescriptorProto>,
    dedup: &mut StreamDedup,
) -> ReflectResponse {
    let mut emitted = Vec::new();
    // BFS over the dependency graph keyed by filename. `visited`
    // prevents revisiting within a single response (protects against
    // accidental cycles even though valid proto imports are a DAG).
    let mut queue: VecDeque<Arc<FileDescriptorProto>> = VecDeque::new();
    let mut visited: std::collections::HashSet<String> = std::collections::HashSet::new();

    queue.push_back(Arc::clone(root));

    while let Some(fd) = queue.pop_front() {
        let name = fd.name.clone().unwrap_or_default();
        if !visited.insert(name.clone()) {
            continue;
        }
        // Cross-stream dedup: only emit the bytes if the client hasn't
        // already received this file on this stream.
        if dedup.sent_files.insert(name) {
            emitted.push(fd.encode_to_vec());
        }
        // Enqueue dependencies regardless — a future request in this
        // stream might ask for the importing file again, and we still
        // want every dep marked sent.
        for dep_name in &fd.dependency {
            if let Some(dep) = state.file_by_filename(dep_name) {
                queue.push_back(Arc::clone(dep));
            }
            // Unknown dep filename: silently skip. protoc with
            // `--include_imports` should make this unreachable in
            // practice; if it happens, the client can ask for the
            // missing name explicitly.
        }
    }

    ReflectResponse::FileDescriptor {
        encoded_files: emitted,
    }
}

fn not_found(message: String) -> ReflectResponse {
    ReflectResponse::Error {
        code: grpc_code_i32(ErrorCode::NotFound),
        message,
    }
}

/// gRPC numeric status code as an `i32`. Reflection's `ErrorResponse`
/// uses `int32 error_code`, sourced from `grpc::StatusCode` (which is
/// `uint32` in the gRPC docs but fits in i32 — values are 1..=16).
///
/// `ErrorCode as i32` would emit Rust *discriminants*, not gRPC codes
/// (the enum has no explicit `#[repr(i32)]` discriminants). Always go
/// through this helper or [`ErrorCode::grpc_code`].
pub(crate) fn grpc_code_i32(code: ErrorCode) -> i32 {
    // Safe: gRPC codes are 1..=16, well within i32 range.
    code.grpc_code() as i32
}

#[cfg(test)]
mod tests {
    use buffa_descriptor::generated::descriptor::{
        DescriptorProto, FileDescriptorProto, FileDescriptorSet, ServiceDescriptorProto,
    };

    use super::*;

    fn fdp(name: &str, package: &str, messages: &[&str], services: &[&str]) -> FileDescriptorProto {
        FileDescriptorProto {
            name: Some(name.into()),
            package: Some(package.into()),
            message_type: messages
                .iter()
                .map(|m| DescriptorProto {
                    name: Some((*m).into()),
                    ..Default::default()
                })
                .collect(),
            service: services
                .iter()
                .map(|s| ServiceDescriptorProto {
                    name: Some((*s).into()),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }

    fn state_with(files: Vec<FileDescriptorProto>) -> Arc<ReflectionState> {
        Arc::new(
            ReflectionState::build(
                vec![FileDescriptorSet {
                    file: files,
                    ..Default::default()
                }],
                None,
            )
            .unwrap(),
        )
    }

    #[test]
    fn file_by_filename_hit() {
        let state = state_with(vec![fdp("a.proto", "pkg", &["Foo"], &[])]);
        let mut dedup = StreamDedup::new();
        let resp = dispatch(
            &state,
            ReflectRequest::FileByFilename("a.proto".into()),
            &mut dedup,
        );
        match resp {
            ReflectResponse::FileDescriptor { encoded_files } => {
                assert_eq!(encoded_files.len(), 1);
                assert!(!encoded_files[0].is_empty());
            }
            other => panic!("expected FileDescriptor, got {other:?}"),
        }
    }

    #[test]
    fn file_by_filename_miss_emits_error_in_stream() {
        let state = state_with(vec![fdp("a.proto", "pkg", &[], &[])]);
        let mut dedup = StreamDedup::new();
        let resp = dispatch(
            &state,
            ReflectRequest::FileByFilename("missing.proto".into()),
            &mut dedup,
        );
        match resp {
            ReflectResponse::Error { code, message } => {
                // Assert the literal gRPC status code (5 = NOT_FOUND).
                // Using `ErrorCode::NotFound as i32` here would emit the
                // Rust enum discriminant (4), not the gRPC code.
                assert_eq!(code, 5, "wire-level gRPC NOT_FOUND");
                assert!(message.contains("missing.proto"));
            }
            other => panic!("expected Error, got {other:?}"),
        }
    }

    #[test]
    fn file_containing_symbol_resolves_message() {
        let state = state_with(vec![fdp("a.proto", "pkg", &["Foo"], &[])]);
        let mut dedup = StreamDedup::new();
        let resp = dispatch(
            &state,
            ReflectRequest::FileContainingSymbol("pkg.Foo".into()),
            &mut dedup,
        );
        assert!(matches!(resp, ReflectResponse::FileDescriptor { .. }));
    }

    #[test]
    fn dedup_suppresses_repeat_file_in_same_stream() {
        let state = state_with(vec![fdp("a.proto", "pkg", &["Foo"], &[])]);
        let mut dedup = StreamDedup::new();

        let first = dispatch(
            &state,
            ReflectRequest::FileByFilename("a.proto".into()),
            &mut dedup,
        );
        let second = dispatch(
            &state,
            ReflectRequest::FileByFilename("a.proto".into()),
            &mut dedup,
        );

        match first {
            ReflectResponse::FileDescriptor { encoded_files } => {
                assert_eq!(encoded_files.len(), 1);
            }
            other => panic!("first: expected FileDescriptor, got {other:?}"),
        }
        match second {
            ReflectResponse::FileDescriptor { encoded_files } => {
                assert!(
                    encoded_files.is_empty(),
                    "repeat request must return empty file list"
                );
            }
            other => panic!("second: expected FileDescriptor, got {other:?}"),
        }
    }

    #[test]
    fn list_services_returns_indexed_services() {
        let state = state_with(vec![fdp("a.proto", "pkg", &[], &["Alpha", "Beta"])]);
        let mut dedup = StreamDedup::new();
        let resp = dispatch(&state, ReflectRequest::ListServices, &mut dedup);
        match resp {
            ReflectResponse::ListServices(names) => {
                assert_eq!(names, vec!["pkg.Alpha", "pkg.Beta"]);
            }
            other => panic!("expected ListServices, got {other:?}"),
        }
    }

    #[test]
    fn all_extension_numbers_returns_empty() {
        let state = state_with(vec![fdp("a.proto", "pkg", &["Foo"], &[])]);
        let mut dedup = StreamDedup::new();
        let resp = dispatch(
            &state,
            ReflectRequest::AllExtensionNumbersOfType("pkg.Foo".into()),
            &mut dedup,
        );
        match resp {
            ReflectResponse::ExtensionNumbers {
                base_type_name,
                numbers,
            } => {
                assert_eq!(base_type_name, "pkg.Foo");
                assert!(numbers.is_empty());
            }
            other => panic!("expected ExtensionNumbers, got {other:?}"),
        }
    }

    fn fdp_with_deps(
        name: &str,
        package: &str,
        deps: &[&str],
        messages: &[&str],
        services: &[&str],
    ) -> FileDescriptorProto {
        FileDescriptorProto {
            name: Some(name.into()),
            package: Some(package.into()),
            dependency: deps.iter().map(|s| (*s).into()).collect(),
            message_type: messages
                .iter()
                .map(|m| DescriptorProto {
                    name: Some((*m).into()),
                    ..Default::default()
                })
                .collect(),
            service: services
                .iter()
                .map(|s| ServiceDescriptorProto {
                    name: Some((*s).into()),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }

    /// `file_by_filename("a.proto")` where `a.proto` imports `b.proto`
    /// must return both files.
    #[test]
    fn file_by_filename_walks_transitive_imports() {
        let a = fdp_with_deps("a.proto", "pkg", &["b.proto"], &["A"], &[]);
        let b = fdp_with_deps("b.proto", "pkg", &[], &["B"], &[]);
        let state = state_with(vec![a, b]);
        let mut dedup = StreamDedup::new();
        let resp = dispatch(
            &state,
            ReflectRequest::FileByFilename("a.proto".into()),
            &mut dedup,
        );
        match resp {
            ReflectResponse::FileDescriptor { encoded_files } => {
                assert_eq!(
                    encoded_files.len(),
                    2,
                    "must include both the requested file and its transitive deps"
                );
            }
            other => panic!("expected FileDescriptor, got {other:?}"),
        }
    }

    /// Two-hop transitive: a → b → c. Asking for `a.proto` must
    /// return all three files.
    #[test]
    fn transitive_walk_is_multi_hop() {
        let a = fdp_with_deps("a.proto", "pkg", &["b.proto"], &[], &[]);
        let b = fdp_with_deps("b.proto", "pkg", &["c.proto"], &[], &[]);
        let c = fdp_with_deps("c.proto", "pkg", &[], &["Leaf"], &[]);
        let state = state_with(vec![a, b, c]);
        let mut dedup = StreamDedup::new();
        let resp = dispatch(
            &state,
            ReflectRequest::FileByFilename("a.proto".into()),
            &mut dedup,
        );
        match resp {
            ReflectResponse::FileDescriptor { encoded_files } => {
                assert_eq!(encoded_files.len(), 3);
            }
            other => panic!("expected FileDescriptor, got {other:?}"),
        }
    }

    /// Diamond: a → b, a → c, b → d, c → d. `d` must appear exactly
    /// once in the response (BFS dedup within a single response).
    #[test]
    fn transitive_walk_dedups_within_a_single_response() {
        let a = fdp_with_deps("a.proto", "pkg", &["b.proto", "c.proto"], &[], &[]);
        let b = fdp_with_deps("b.proto", "pkg", &["d.proto"], &[], &[]);
        let c = fdp_with_deps("c.proto", "pkg", &["d.proto"], &[], &[]);
        let d = fdp_with_deps("d.proto", "pkg", &[], &["Shared"], &[]);
        let state = state_with(vec![a, b, c, d]);
        let mut dedup = StreamDedup::new();
        let resp = dispatch(
            &state,
            ReflectRequest::FileByFilename("a.proto".into()),
            &mut dedup,
        );
        match resp {
            ReflectResponse::FileDescriptor { encoded_files } => {
                assert_eq!(
                    encoded_files.len(),
                    4,
                    "diamond must yield 4 distinct files"
                );
            }
            other => panic!("expected FileDescriptor, got {other:?}"),
        }
    }

    /// Cycle hardening: even though valid proto imports form a DAG,
    /// a hand-crafted FDS with a → b → a must not loop forever.
    #[test]
    fn transitive_walk_tolerates_pathological_cycles() {
        let a = fdp_with_deps("a.proto", "pkg", &["b.proto"], &[], &[]);
        let b = fdp_with_deps("b.proto", "pkg", &["a.proto"], &[], &[]);
        let state = state_with(vec![a, b]);
        let mut dedup = StreamDedup::new();
        let resp = dispatch(
            &state,
            ReflectRequest::FileByFilename("a.proto".into()),
            &mut dedup,
        );
        // Both files emitted, no infinite loop. (`visited` short-
        // circuits the second pass over `a.proto`.)
        match resp {
            ReflectResponse::FileDescriptor { encoded_files } => {
                assert_eq!(encoded_files.len(), 2);
            }
            other => panic!("expected FileDescriptor, got {other:?}"),
        }
    }

    /// After receiving the full closure, a re-request for the root
    /// returns an empty file list (everything was deduped).
    #[test]
    fn second_request_for_same_closure_returns_empty() {
        let a = fdp_with_deps("a.proto", "pkg", &["b.proto"], &[], &[]);
        let b = fdp_with_deps("b.proto", "pkg", &[], &["B"], &[]);
        let state = state_with(vec![a, b]);
        let mut dedup = StreamDedup::new();
        let first = dispatch(
            &state,
            ReflectRequest::FileByFilename("a.proto".into()),
            &mut dedup,
        );
        let second = dispatch(
            &state,
            ReflectRequest::FileByFilename("a.proto".into()),
            &mut dedup,
        );
        match (first, second) {
            (
                ReflectResponse::FileDescriptor { encoded_files: f1 },
                ReflectResponse::FileDescriptor { encoded_files: f2 },
            ) => {
                assert_eq!(f1.len(), 2);
                assert!(f2.is_empty());
            }
            (a, b) => panic!("expected FileDescriptor twice, got {a:?} / {b:?}"),
        }
    }

    #[test]
    fn file_containing_extension_stubbed() {
        let state = state_with(vec![fdp("a.proto", "pkg", &["Foo"], &[])]);
        let mut dedup = StreamDedup::new();
        let resp = dispatch(
            &state,
            ReflectRequest::FileContainingExtension {
                containing_type: "pkg.Foo".into(),
                extension_number: 42,
            },
            &mut dedup,
        );
        assert!(matches!(resp, ReflectResponse::Error { .. }));
    }
}
