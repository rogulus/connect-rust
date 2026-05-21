//! Runtime descriptor index for the reflection service.
//!
//! Built once at [`ReflectionServiceBuilder::build`](crate::ReflectionServiceBuilder::build)
//! time, then frozen behind an `Arc`. Two `HashMap`s do the heavy
//! lifting:
//!
//! - `files`: filename → `Arc<FileDescriptorProto>` — answers
//!   `file_by_filename`.
//! - `symbols`: fully-qualified name → `Arc<FileDescriptorProto>` —
//!   answers `file_containing_symbol`. Indexes services, methods,
//!   messages (including nested), enums (in their parent scope, per
//!   the proto spec), enum values (also in the enum's parent scope),
//!   and extensions (top-level + nested).
//!
//! The walker mirrors the proto scoping rules: each scope contributes
//! its `name` to the dotted FQN of its children.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use buffa_descriptor::generated::descriptor::{
    DescriptorProto, EnumDescriptorProto, FileDescriptorProto, FileDescriptorSet,
    ServiceDescriptorProto,
};

use crate::error::BuildError;

/// The runtime descriptor pool. Construct via [`ReflectionState::build`].
#[derive(Debug)]
pub(crate) struct ReflectionState {
    files: HashMap<String, Arc<FileDescriptorProto>>,
    symbols: HashMap<String, Arc<FileDescriptorProto>>,
    service_names: Vec<String>,
}

impl ReflectionState {
    /// Build the index from one or more `FileDescriptorSet`s.
    ///
    /// `explicit_service_names`:
    /// - `None` → advertise every service found in the registered
    ///   descriptors via `list_services`.
    /// - `Some(list)` → advertise only the names in `list` (the
    ///   `with_service_name` override).
    ///
    /// # Errors
    ///
    /// Returns [`BuildError::Invalid`] if two distinct files register
    /// the same `name`, since `file_by_filename` could no longer return
    /// a deterministic answer.
    pub(crate) fn build(
        sets: Vec<FileDescriptorSet>,
        explicit_service_names: Option<Vec<String>>,
    ) -> Result<Self, BuildError> {
        let mut files: HashMap<String, Arc<FileDescriptorProto>> = HashMap::new();
        let mut symbols: HashMap<String, Arc<FileDescriptorProto>> = HashMap::new();
        // BTreeSet so the default service list is stable across runs;
        // grpcurl-style clients tend to dump it verbatim.
        let mut all_services: BTreeSet<String> = BTreeSet::new();

        for fds in sets {
            for fd in fds.file {
                let name = fd.name.clone().unwrap_or_default();
                if name.is_empty() {
                    return Err(BuildError::Invalid(
                        "FileDescriptorProto.name must be set".into(),
                    ));
                }
                let fd_arc = Arc::new(fd);
                // Duplicate `name` from a *different* file would make
                // `file_by_filename` ambiguous; the same file registered
                // twice (identical proto from two FDSes) is harmless.
                if let Some(existing) = files.get(&name)
                    && !descriptors_eq(existing, &fd_arc)
                {
                    return Err(BuildError::Invalid(format!(
                        "duplicate file {name:?} with conflicting contents"
                    )));
                }
                files.insert(name.clone(), Arc::clone(&fd_arc));
                index_file(&fd_arc, &mut symbols, &mut all_services)?;
            }
        }

        let service_names = match explicit_service_names {
            Some(list) => list,
            None => all_services.into_iter().collect(),
        };

        Ok(Self {
            files,
            symbols,
            service_names,
        })
    }

    /// Answer `file_by_filename`.
    pub(crate) fn file_by_filename(&self, name: &str) -> Option<&Arc<FileDescriptorProto>> {
        self.files.get(name)
    }

    /// Answer `file_containing_symbol`.
    pub(crate) fn file_containing_symbol(&self, name: &str) -> Option<&Arc<FileDescriptorProto>> {
        self.symbols.get(name)
    }

    /// Answer `list_services`.
    pub(crate) fn service_names(&self) -> &[String] {
        &self.service_names
    }
}

/// Cheap structural equality check for the duplicate-file guard.
/// Falls back to encoding both files to bytes — the proto types
/// don't derive `PartialEq` field-by-field consistently across all
/// nested oneofs in the descriptor schema.
///
/// Fast path: if the encoded lengths differ, the contents differ too;
/// skip the (larger) allocation altogether.
fn descriptors_eq(a: &FileDescriptorProto, b: &FileDescriptorProto) -> bool {
    use buffa::Message as _;
    if a.encoded_len() != b.encoded_len() {
        return false;
    }
    a.encode_to_vec() == b.encode_to_vec()
}

/// Maximum nesting depth `index_message` will walk before giving up.
/// `protoc` enforces 32 in its own parser; we match that. The bound
/// exists so a hand-crafted (or fuzzer-supplied) `FileDescriptorSet`
/// can't stack-overflow the indexer.
///
/// Note: this only bounds the post-decode `nested_type` traversal. The
/// *wire-level* recursion (during `buffa::Message::decode_from_slice`)
/// is already bounded by `buffa::RECURSION_LIMIT` (= 100 as of buffa
/// 0.6). Together the two layers prevent stack exhaustion from any
/// untrusted descriptor input.
const MAX_NESTING_DEPTH: u32 = 32;

/// Top-level walker. Builds FQNs by composing `package` with the
/// declaration's `name`. The `Arc<FileDescriptorProto>` is shared
/// across every symbol the file contributes.
fn index_file(
    fd: &Arc<FileDescriptorProto>,
    symbols: &mut HashMap<String, Arc<FileDescriptorProto>>,
    all_services: &mut BTreeSet<String>,
) -> Result<(), BuildError> {
    let package = fd.package.as_deref().unwrap_or("");

    // Services + methods.
    for svc in &fd.service {
        index_service(svc, package, fd, symbols, all_services);
    }
    // Top-level messages (recurses into nested).
    for msg in &fd.message_type {
        index_message(msg, package, fd, symbols, MAX_NESTING_DEPTH)?;
    }
    // Top-level enums.
    for en in &fd.enum_type {
        index_enum(en, package, fd, symbols);
    }
    // Top-level extensions (per-file). Field-of-message extensions
    // live in `extension`, not `field`.
    for ext in &fd.extension {
        if let Some(ext_name) = ext.name.as_deref() {
            symbols.insert(qualify(package, ext_name), Arc::clone(fd));
        }
    }
    Ok(())
}

fn index_service(
    svc: &ServiceDescriptorProto,
    package: &str,
    fd: &Arc<FileDescriptorProto>,
    symbols: &mut HashMap<String, Arc<FileDescriptorProto>>,
    all_services: &mut BTreeSet<String>,
) {
    let svc_name = match svc.name.as_deref() {
        Some(n) => n,
        None => return,
    };
    let svc_fqn = qualify(package, svc_name);
    symbols.insert(svc_fqn.clone(), Arc::clone(fd));
    all_services.insert(svc_fqn.clone());

    for method in &svc.method {
        if let Some(method_name) = method.name.as_deref() {
            symbols.insert(qualify(&svc_fqn, method_name), Arc::clone(fd));
        }
    }
}

fn index_message(
    msg: &DescriptorProto,
    parent_scope: &str,
    fd: &Arc<FileDescriptorProto>,
    symbols: &mut HashMap<String, Arc<FileDescriptorProto>>,
    depth_remaining: u32,
) -> Result<(), BuildError> {
    if depth_remaining == 0 {
        return Err(BuildError::Invalid(format!(
            "message {:?} nests deeper than the {MAX_NESTING_DEPTH}-level limit",
            msg.name.as_deref().unwrap_or("<unnamed>")
        )));
    }
    let msg_name = match msg.name.as_deref() {
        Some(n) => n,
        None => return Ok(()),
    };
    let msg_fqn = qualify(parent_scope, msg_name);
    symbols.insert(msg_fqn.clone(), Arc::clone(fd));

    // Nested messages.
    for nested in &msg.nested_type {
        index_message(nested, &msg_fqn, fd, symbols, depth_remaining - 1)?;
    }
    // Nested enums (their values live in this message's scope, not
    // under the enum — per the proto spec).
    for en in &msg.enum_type {
        index_enum(en, &msg_fqn, fd, symbols);
    }
    // Nested extensions.
    for ext in &msg.extension {
        if let Some(ext_name) = ext.name.as_deref() {
            symbols.insert(qualify(&msg_fqn, ext_name), Arc::clone(fd));
        }
    }
    // We intentionally do NOT index `field` declarations — per the
    // proto spec, regular fields don't have FQNs that participate in
    // symbol lookup. Only extension fields do.
    Ok(())
}

fn index_enum(
    en: &EnumDescriptorProto,
    parent_scope: &str,
    fd: &Arc<FileDescriptorProto>,
    symbols: &mut HashMap<String, Arc<FileDescriptorProto>>,
) {
    let en_name = match en.name.as_deref() {
        Some(n) => n,
        None => return,
    };
    let en_fqn = qualify(parent_scope, en_name);
    symbols.insert(en_fqn, Arc::clone(fd));

    // Enum *values* go into the enclosing scope (the proto spec
    // explicitly puts them there). Tonic-reflection puts them under
    // the enum; that's an inherited bug we don't replicate.
    for v in &en.value {
        if let Some(v_name) = v.name.as_deref() {
            symbols.insert(qualify(parent_scope, v_name), Arc::clone(fd));
        }
    }
}

/// `pkg.Foo` if `scope` is non-empty, otherwise just `Foo`.
fn qualify(scope: &str, name: &str) -> String {
    if scope.is_empty() {
        name.to_owned()
    } else {
        let mut s = String::with_capacity(scope.len() + 1 + name.len());
        s.push_str(scope);
        s.push('.');
        s.push_str(name);
        s
    }
}

#[cfg(test)]
mod tests {
    use buffa_descriptor::generated::descriptor::{
        EnumValueDescriptorProto, FieldDescriptorProto, MethodDescriptorProto,
    };

    use super::*;

    /// Build a minimal FDP with the given name + package.
    fn fdp(name: &str, package: &str) -> FileDescriptorProto {
        FileDescriptorProto {
            name: Some(name.into()),
            package: Some(package.into()),
            ..Default::default()
        }
    }

    fn message(name: &str) -> DescriptorProto {
        DescriptorProto {
            name: Some(name.into()),
            ..Default::default()
        }
    }

    fn an_enum(name: &str, values: &[&str]) -> EnumDescriptorProto {
        EnumDescriptorProto {
            name: Some(name.into()),
            value: values
                .iter()
                .map(|v| EnumValueDescriptorProto {
                    name: Some((*v).into()),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }

    fn service(name: &str, methods: &[&str]) -> ServiceDescriptorProto {
        ServiceDescriptorProto {
            name: Some(name.into()),
            method: methods
                .iter()
                .map(|m| MethodDescriptorProto {
                    name: Some((*m).into()),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }

    fn field(name: &str) -> FieldDescriptorProto {
        FieldDescriptorProto {
            name: Some(name.into()),
            ..Default::default()
        }
    }

    fn build(fds: FileDescriptorSet) -> ReflectionState {
        ReflectionState::build(vec![fds], None).unwrap()
    }

    #[test]
    fn indexes_top_level_message() {
        let mut fd = fdp("a.proto", "pkg");
        fd.message_type.push(message("Foo"));
        let state = build(FileDescriptorSet {
            file: vec![fd],
            ..Default::default()
        });
        assert!(state.file_containing_symbol("pkg.Foo").is_some());
    }

    #[test]
    fn indexes_nested_message() {
        let mut fd = fdp("a.proto", "pkg");
        let mut outer = message("Outer");
        outer.nested_type.push(message("Inner"));
        fd.message_type.push(outer);
        let state = build(FileDescriptorSet {
            file: vec![fd],
            ..Default::default()
        });
        assert!(state.file_containing_symbol("pkg.Outer").is_some());
        assert!(state.file_containing_symbol("pkg.Outer.Inner").is_some());
    }

    #[test]
    fn indexes_deeply_nested_messages() {
        let mut fd = fdp("a.proto", "pkg");
        let mut a = message("A");
        let mut b = message("B");
        b.nested_type.push(message("C"));
        a.nested_type.push(b);
        fd.message_type.push(a);
        let state = build(FileDescriptorSet {
            file: vec![fd],
            ..Default::default()
        });
        assert!(state.file_containing_symbol("pkg.A.B.C").is_some());
    }

    #[test]
    fn indexes_top_level_enum_and_values_in_parent_scope() {
        let mut fd = fdp("a.proto", "pkg");
        fd.enum_type.push(an_enum("Color", &["RED", "GREEN"]));
        let state = build(FileDescriptorSet {
            file: vec![fd],
            ..Default::default()
        });
        assert!(state.file_containing_symbol("pkg.Color").is_some());
        // Per proto spec, enum values live in the enclosing scope, not
        // under the enum.
        assert!(state.file_containing_symbol("pkg.RED").is_some());
        assert!(state.file_containing_symbol("pkg.GREEN").is_some());
        assert!(
            state.file_containing_symbol("pkg.Color.RED").is_none(),
            "enum values must NOT be indexed under the enum"
        );
    }

    #[test]
    fn indexes_nested_enum_values_in_message_scope() {
        let mut fd = fdp("a.proto", "pkg");
        let mut outer = message("Outer");
        outer.enum_type.push(an_enum("E", &["A"]));
        fd.message_type.push(outer);
        let state = build(FileDescriptorSet {
            file: vec![fd],
            ..Default::default()
        });
        assert!(state.file_containing_symbol("pkg.Outer.E").is_some());
        // Value lives one level up from the enum, in Outer's scope.
        assert!(state.file_containing_symbol("pkg.Outer.A").is_some());
        assert!(state.file_containing_symbol("pkg.Outer.E.A").is_none());
    }

    #[test]
    fn indexes_service_and_methods() {
        let mut fd = fdp("a.proto", "pkg");
        fd.service.push(service("Svc", &["Foo", "Bar"]));
        let state = build(FileDescriptorSet {
            file: vec![fd],
            ..Default::default()
        });
        assert!(state.file_containing_symbol("pkg.Svc").is_some());
        assert!(state.file_containing_symbol("pkg.Svc.Foo").is_some());
        assert!(state.file_containing_symbol("pkg.Svc.Bar").is_some());
    }

    #[test]
    fn list_services_default_is_every_service_found() {
        let mut fd = fdp("a.proto", "pkg");
        fd.service.push(service("Svc1", &[]));
        fd.service.push(service("Svc2", &[]));
        let state = build(FileDescriptorSet {
            file: vec![fd],
            ..Default::default()
        });
        assert_eq!(state.service_names(), &["pkg.Svc1", "pkg.Svc2"]);
    }

    #[test]
    fn list_services_explicit_override() {
        let mut fd = fdp("a.proto", "pkg");
        fd.service.push(service("Hidden", &[]));
        let state = ReflectionState::build(
            vec![FileDescriptorSet {
                file: vec![fd],
                ..Default::default()
            }],
            Some(vec!["pkg.Explicit".into()]),
        )
        .unwrap();
        assert_eq!(state.service_names(), &["pkg.Explicit"]);
    }

    #[test]
    fn indexes_top_level_extension() {
        let mut fd = fdp("a.proto", "pkg");
        fd.extension.push(field("my_ext"));
        let state = build(FileDescriptorSet {
            file: vec![fd],
            ..Default::default()
        });
        assert!(state.file_containing_symbol("pkg.my_ext").is_some());
    }

    #[test]
    fn indexes_nested_extension() {
        let mut fd = fdp("a.proto", "pkg");
        let mut outer = message("Outer");
        outer.extension.push(field("nested_ext"));
        fd.message_type.push(outer);
        let state = build(FileDescriptorSet {
            file: vec![fd],
            ..Default::default()
        });
        assert!(
            state
                .file_containing_symbol("pkg.Outer.nested_ext")
                .is_some()
        );
    }

    #[test]
    fn does_not_index_fields() {
        let mut fd = fdp("a.proto", "pkg");
        let mut msg = message("Foo");
        msg.field.push(field("bar"));
        fd.message_type.push(msg);
        let state = build(FileDescriptorSet {
            file: vec![fd],
            ..Default::default()
        });
        // Regular fields are not symbol-lookable per the spec.
        assert!(state.file_containing_symbol("pkg.Foo.bar").is_none());
    }

    #[test]
    fn empty_package_scope() {
        let mut fd = fdp("a.proto", "");
        fd.message_type.push(message("Top"));
        let state = build(FileDescriptorSet {
            file: vec![fd],
            ..Default::default()
        });
        assert!(state.file_containing_symbol("Top").is_some());
    }

    #[test]
    fn file_by_filename() {
        let fd = fdp("a/b/c.proto", "pkg");
        let state = build(FileDescriptorSet {
            file: vec![fd],
            ..Default::default()
        });
        assert!(state.file_by_filename("a/b/c.proto").is_some());
        assert!(state.file_by_filename("c.proto").is_none());
    }

    #[test]
    fn rejects_empty_filename() {
        let fd = FileDescriptorProto::default(); // name = None
        let err = ReflectionState::build(
            vec![FileDescriptorSet {
                file: vec![fd],
                ..Default::default()
            }],
            None,
        )
        .unwrap_err();
        assert!(format!("{err}").contains("name"));
    }

    #[test]
    fn duplicate_file_with_identical_contents_is_ok() {
        // Same file registered through two FDSes (common: protoc
        // `--include_imports` pulls shared deps into both bundles).
        let fd = || {
            let mut f = fdp("a.proto", "pkg");
            f.message_type.push(message("Foo"));
            f
        };
        let r = ReflectionState::build(
            vec![
                FileDescriptorSet {
                    file: vec![fd()],
                    ..Default::default()
                },
                FileDescriptorSet {
                    file: vec![fd()],
                    ..Default::default()
                },
            ],
            None,
        );
        assert!(r.is_ok(), "identical duplicates must be tolerated");
    }

    /// Build a left-nested chain of exactly `levels` `DescriptorProto`s,
    /// named `L0, L1, ..., L{levels-1}` from outermost to innermost.
    /// `L0` is the outermost (registered at the file level); `L{levels-1}`
    /// is the deepest. The deepest level's FQN under package `pkg` is
    /// `pkg.L0.L1.....L{levels-1}`.
    fn nest_messages(levels: u32) -> DescriptorProto {
        assert!(levels >= 1);
        let mut current = message(&format!("L{}", levels - 1));
        for i in (0..levels - 1).rev() {
            let mut outer = message(&format!("L{i}"));
            outer.nested_type.push(current);
            current = outer;
        }
        current
    }

    fn deepest_fqn(levels: u32) -> String {
        let parts: Vec<String> = (0..levels).map(|i| format!("L{i}")).collect();
        format!("pkg.{}", parts.join("."))
    }

    /// Exactly `MAX_NESTING_DEPTH + 1` levels — one past the limit.
    /// Tests the minimal failing case.
    #[test]
    fn rejects_descriptors_nested_one_past_the_limit() {
        let mut fd = fdp("a.proto", "pkg");
        fd.message_type.push(nest_messages(MAX_NESTING_DEPTH + 1));
        let err = ReflectionState::build(
            vec![FileDescriptorSet {
                file: vec![fd],
                ..Default::default()
            }],
            None,
        )
        .unwrap_err();
        assert!(
            format!("{err}").contains("nests deeper"),
            "expected nesting-limit error, got {err}"
        );
    }

    /// Exactly `MAX_NESTING_DEPTH` levels — the boundary that must succeed.
    /// Asserts the deepest symbol is indexed, not just that build()
    /// returned Ok — a buggy guard that silently skips the deepest
    /// recursion would still pass without the deep-FQN assertion.
    #[test]
    fn indexer_accepts_max_depth_nesting() {
        let mut fd = fdp("a.proto", "pkg");
        fd.message_type.push(nest_messages(MAX_NESTING_DEPTH));
        let state = ReflectionState::build(
            vec![FileDescriptorSet {
                file: vec![fd],
                ..Default::default()
            }],
            None,
        )
        .expect("max-depth descriptor must be accepted");
        let deepest = deepest_fqn(MAX_NESTING_DEPTH);
        assert!(
            state.file_containing_symbol(&deepest).is_some(),
            "deepest symbol {deepest:?} must be in the index"
        );
    }

    #[test]
    fn duplicate_file_with_different_contents_rejected() {
        let mut a1 = fdp("a.proto", "pkg");
        a1.message_type.push(message("Foo"));
        let mut a2 = fdp("a.proto", "pkg");
        a2.message_type.push(message("Bar")); // different!
        let err = ReflectionState::build(
            vec![
                FileDescriptorSet {
                    file: vec![a1],
                    ..Default::default()
                },
                FileDescriptorSet {
                    file: vec![a2],
                    ..Default::default()
                },
            ],
            None,
        )
        .unwrap_err();
        assert!(format!("{err}").contains("duplicate"));
    }
}
