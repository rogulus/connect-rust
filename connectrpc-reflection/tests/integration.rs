//! End-to-end tests for `connectrpc-reflection`.
//!
//! These spin up a real axum server with a `ReflectionService`
//! mounted, then drive it via the generated `ServerReflectionClient`
//! over a TCP socket. The crate's own checked-in v1 reflection
//! `FileDescriptorSet` (auto-registered by default) provides ample
//! material to introspect, so no extra protos are needed.

use connectrpc::Router;
use connectrpc::client::{ClientConfig, HttpClient};
use connectrpc_reflection::wire::v1::{MessageRequest, MessageResponse, ServerReflectionRequest};
use connectrpc_reflection::{
    ReflectionService, SERVER_REFLECTION_V1_SERVICE_NAME, SERVER_REFLECTION_V1ALPHA_SERVICE_NAME,
    ServerReflectionClient,
};
use tokio::net::TcpListener;

/// Spin up a Reflection server on a free port. Returns a v1 client
/// targeting it. The crate's own reflection descriptors are
/// auto-registered (the `self_describing(true)` default),
/// so the server can introspect itself.
async fn spawn_server() -> ServerReflectionClient<HttpClient> {
    let svc = ReflectionService::builder()
        .build()
        .expect("build with self-describing FDS only");
    let router = svc.into_router(Router::new());
    let app = router.into_axum_router();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let config = ClientConfig::new(format!("http://{addr}").parse().unwrap());
    ServerReflectionClient::new(HttpClient::plaintext(), config)
}

/// Send one request through the bidi stream and read one response.
/// Uses HTTP/1.1 half-duplex semantics: send → close_send → message.
async fn round_trip(
    client: &ServerReflectionClient<HttpClient>,
    req: MessageRequest,
) -> MessageResponse {
    let mut stream = client.server_reflection_info().await.unwrap();
    stream
        .send(ServerReflectionRequest {
            host: String::new(),
            message_request: Some(req),
            ..Default::default()
        })
        .await
        .unwrap();
    stream.close_send();
    let view = stream
        .message()
        .await
        .expect("message ok")
        .expect("response present");
    view.to_owned_message()
        .message_response
        .expect("response oneof must be set")
}

/// The server must echo `valid_host` verbatim (per grpc-go and the
/// `connectrpc.com/grpcreflect` reference) and surface the
/// `original_request` so pipelining clients can correlate.
#[tokio::test]
async fn valid_host_and_original_request_are_echoed() {
    let client = spawn_server().await;
    let mut stream = client.server_reflection_info().await.unwrap();
    stream
        .send(ServerReflectionRequest {
            host: "sentinel.example.com".into(),
            message_request: Some(MessageRequest::ListServices(String::new())),
            ..Default::default()
        })
        .await
        .unwrap();
    stream.close_send();
    let owned = stream
        .message()
        .await
        .unwrap()
        .expect("response present")
        .to_owned_message();
    assert_eq!(owned.valid_host, "sentinel.example.com", "valid_host echo");
    let original = owned
        .original_request
        .into_option()
        .expect("original_request set");
    assert_eq!(
        original.host, "sentinel.example.com",
        "original_request.host echo"
    );
    // The oneof on the original_request should be ListServices.
    assert!(matches!(
        original.message_request,
        Some(MessageRequest::ListServices(_))
    ));
}

/// The bytes we put in `file_descriptor_proto` must decode back into a
/// real `google.protobuf.FileDescriptorProto`. A regression in
/// `Message::encode_to_vec()` (or in the buffa descriptor module)
/// would leave the integration tests passing but break grpcurl —
/// catch it explicitly here.
#[tokio::test]
async fn returned_file_descriptor_bytes_round_trip() {
    use buffa::Message as _;
    use buffa_descriptor::generated::descriptor::FileDescriptorProto;

    let client = spawn_server().await;
    let resp = round_trip(
        &client,
        MessageRequest::FileContainingSymbol(SERVER_REFLECTION_V1_SERVICE_NAME.into()),
    )
    .await;
    let fdr = match resp {
        MessageResponse::FileDescriptorResponse(b) => b,
        other => panic!("expected FileDescriptorResponse, got {other:?}"),
    };
    assert!(
        !fdr.file_descriptor_proto.is_empty(),
        "must return at least one FDP"
    );
    // Decode the first FDP — must be the v1 reflection.proto.
    let fdp = FileDescriptorProto::decode_from_slice(&fdr.file_descriptor_proto[0])
        .expect("returned bytes must decode as FileDescriptorProto");
    assert_eq!(
        fdp.name.as_deref(),
        Some("grpc/reflection/v1/reflection.proto"),
        "FDP name must match the v1 reflection proto"
    );
    assert_eq!(fdp.package.as_deref(), Some("grpc.reflection.v1"));
}

/// Sending a `ServerReflectionRequest` with no oneof variant set is a
/// malformed request. We close the stream with `InvalidArgument`
/// rather than emitting an in-stream `ErrorResponse` — matches grpc-go
/// behavior and avoids client hangs.
#[tokio::test]
async fn unset_oneof_terminates_stream_with_invalid_argument() {
    let client = spawn_server().await;
    let mut stream = client.server_reflection_info().await.unwrap();
    stream
        .send(ServerReflectionRequest {
            host: String::new(),
            message_request: None,
            ..Default::default()
        })
        .await
        .unwrap();
    stream.close_send();
    // Drain to terminal: message() returns Ok(None) and the gRPC
    // error lands on `stream.error()`.
    assert!(
        stream.message().await.unwrap().is_none(),
        "stream must terminate, not emit an in-stream payload"
    );
    let err = stream
        .error()
        .expect("expected InvalidArgument on stream.error()");
    assert_eq!(err.code, connectrpc::ErrorCode::InvalidArgument);
}

#[tokio::test]
async fn list_services_includes_self() {
    let client = spawn_server().await;
    let resp = round_trip(&client, MessageRequest::ListServices(String::new())).await;
    match resp {
        MessageResponse::ListServicesResponse(list) => {
            let names: Vec<&str> = list.service.iter().map(|s| s.name.as_str()).collect();
            // The self-describing flag (default) means both v1 and
            // v1alpha reflection services appear.
            assert!(
                names.contains(&SERVER_REFLECTION_V1_SERVICE_NAME),
                "list_services must include v1 reflection itself: {names:?}"
            );
            assert!(
                names.contains(&SERVER_REFLECTION_V1ALPHA_SERVICE_NAME),
                "list_services must include v1alpha: {names:?}"
            );
        }
        other => panic!("expected ListServicesResponse, got {other:?}"),
    }
}

#[tokio::test]
async fn file_containing_symbol_resolves_self() {
    let client = spawn_server().await;
    let resp = round_trip(
        &client,
        MessageRequest::FileContainingSymbol(SERVER_REFLECTION_V1_SERVICE_NAME.into()),
    )
    .await;
    match resp {
        MessageResponse::FileDescriptorResponse(fdr) => {
            assert_eq!(
                fdr.file_descriptor_proto.len(),
                1,
                "expected exactly one FDP, got {}",
                fdr.file_descriptor_proto.len()
            );
            assert!(
                !fdr.file_descriptor_proto[0].is_empty(),
                "FDP bytes must be non-empty"
            );
        }
        other => panic!("expected FileDescriptorResponse, got {other:?}"),
    }
}

#[tokio::test]
async fn file_by_filename_resolves_reflection_proto() {
    let client = spawn_server().await;
    let resp = round_trip(
        &client,
        MessageRequest::FileByFilename("grpc/reflection/v1/reflection.proto".into()),
    )
    .await;
    assert!(matches!(resp, MessageResponse::FileDescriptorResponse(_)));
}

#[tokio::test]
async fn file_by_filename_missing_returns_in_stream_error() {
    let client = spawn_server().await;
    let resp = round_trip(
        &client,
        MessageRequest::FileByFilename("no/such/file.proto".into()),
    )
    .await;
    match resp {
        MessageResponse::ErrorResponse(err) => {
            // Assert the **literal gRPC status code**, not
            // `ErrorCode as i32` — the latter would happily emit
            // Rust enum discriminants and miss a regression where we
            // accidentally serialize the wrong wire value.
            // gRPC NOT_FOUND = 5.
            assert_eq!(err.error_code, 5, "must emit gRPC NotFound (5) on the wire");
            assert!(err.error_message.contains("no/such/file.proto"));
        }
        other => panic!("expected ErrorResponse, got {other:?}"),
    }
}

#[tokio::test]
async fn all_extension_numbers_returns_empty() {
    let client = spawn_server().await;
    let resp = round_trip(
        &client,
        MessageRequest::AllExtensionNumbersOfType("grpc.reflection.v1.ServiceResponse".into()),
    )
    .await;
    match resp {
        MessageResponse::AllExtensionNumbersResponse(ext) => {
            assert!(ext.extension_number.is_empty(), "stubbed to empty");
        }
        other => panic!("expected AllExtensionNumbersResponse, got {other:?}"),
    }
}

/// `self_describing(false)` + a user-supplied FDS must advertise the
/// user's services and **only** those — confirms the self-describing
/// path doesn't leak in unconditionally.
#[tokio::test]
async fn opt_out_of_self_describing_with_user_fds_advertises_only_user_services() {
    use buffa::Message as _;
    use buffa_descriptor::generated::descriptor::{
        FileDescriptorProto, FileDescriptorSet, ServiceDescriptorProto,
    };

    // A tiny FDS with one service.
    let user_fds = FileDescriptorSet {
        file: vec![FileDescriptorProto {
            name: Some("user.proto".into()),
            package: Some("acme.user.v1".into()),
            service: vec![ServiceDescriptorProto {
                name: Some("UserService".into()),
                ..Default::default()
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let user_bytes = user_fds.encode_to_vec();

    let svc = ReflectionService::builder()
        .self_describing(false)
        .register_encoded_file_descriptor_set(&user_bytes)
        .build()
        .unwrap();
    let router = svc.into_router(Router::new());
    let app = router.into_axum_router();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let config = ClientConfig::new(format!("http://{addr}").parse().unwrap());
    let client: ServerReflectionClient<HttpClient> =
        ServerReflectionClient::new(HttpClient::plaintext(), config);

    let resp = round_trip(&client, MessageRequest::ListServices(String::new())).await;
    match resp {
        MessageResponse::ListServicesResponse(list) => {
            let names: Vec<&str> = list.service.iter().map(|s| s.name.as_str()).collect();
            assert_eq!(
                names,
                vec!["acme.user.v1.UserService"],
                "must advertise the user's service and ONLY it — no v1/v1alpha reflection leakage"
            );
        }
        other => panic!("expected ListServicesResponse, got {other:?}"),
    }
}

#[tokio::test]
async fn opt_out_of_self_describing() {
    let svc = ReflectionService::builder()
        .self_describing(false)
        .build()
        .unwrap();
    let router = svc.into_router(Router::new());
    let app = router.into_axum_router();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let config = ClientConfig::new(format!("http://{addr}").parse().unwrap());
    let client: ServerReflectionClient<HttpClient> =
        ServerReflectionClient::new(HttpClient::plaintext(), config);
    let resp = round_trip(&client, MessageRequest::ListServices(String::new())).await;
    match resp {
        MessageResponse::ListServicesResponse(list) => {
            assert!(
                list.service.is_empty(),
                "no FDSes registered + no self-describing → empty service list, got {:?}",
                list.service
            );
        }
        other => panic!("expected ListServicesResponse, got {other:?}"),
    }
}

// ---------------------------------------------------------------------
// v1alpha — same server, different package path. The wire format is
// identical so we just point a v1alpha client at the same address.
// ---------------------------------------------------------------------

/// Drive the full request-variant matrix through the v1alpha path so
/// the conversion functions (`to_reflect_request` / `to_message_response`)
/// and `build_response` are exercised end-to-end on both versions.
#[tokio::test]
async fn v1alpha_dispatches_every_request_variant() {
    use connectrpc_reflection::wire::v1alpha::{
        MessageRequest as V1AlphaReq, MessageResponse as V1AlphaResp,
        ServerReflectionClient as V1AlphaClient, ServerReflectionRequest as V1AlphaRequest,
    };

    let svc = ReflectionService::builder().build().unwrap();
    let router = svc.into_router(Router::new());
    let app = router.into_axum_router();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let config = ClientConfig::new(format!("http://{addr}").parse().unwrap());

    // Helper: one bidi round-trip per variant.
    async fn rt(addr: std::net::SocketAddr, req: V1AlphaReq) -> V1AlphaResp {
        let config = ClientConfig::new(format!("http://{addr}").parse().unwrap());
        let client: V1AlphaClient<HttpClient> = V1AlphaClient::new(HttpClient::plaintext(), config);
        let mut stream = client.server_reflection_info().await.unwrap();
        stream
            .send(V1AlphaRequest {
                host: String::new(),
                message_request: Some(req),
                ..Default::default()
            })
            .await
            .unwrap();
        stream.close_send();
        stream
            .message()
            .await
            .unwrap()
            .expect("response present")
            .to_owned_message()
            .message_response
            .expect("oneof set")
    }

    // ListServices
    assert!(matches!(
        rt(addr, V1AlphaReq::ListServices(String::new())).await,
        V1AlphaResp::ListServicesResponse(_)
    ));
    // FileContainingSymbol — hit
    assert!(matches!(
        rt(
            addr,
            V1AlphaReq::FileContainingSymbol(SERVER_REFLECTION_V1ALPHA_SERVICE_NAME.into())
        )
        .await,
        V1AlphaResp::FileDescriptorResponse(_)
    ));
    // FileByFilename — hit
    assert!(matches!(
        rt(
            addr,
            V1AlphaReq::FileByFilename("grpc/reflection/v1alpha/reflection.proto".into())
        )
        .await,
        V1AlphaResp::FileDescriptorResponse(_)
    ));
    // FileByFilename — miss
    assert!(matches!(
        rt(addr, V1AlphaReq::FileByFilename("nope.proto".into())).await,
        V1AlphaResp::ErrorResponse(_)
    ));
    // AllExtensionNumbersOfType — stubbed-empty
    assert!(matches!(
        rt(addr, V1AlphaReq::AllExtensionNumbersOfType("pkg.T".into())).await,
        V1AlphaResp::AllExtensionNumbersResponse(_)
    ));
    // FileContainingExtension — stubbed to NotFound
    use connectrpc_reflection::wire::v1alpha::ExtensionRequest;
    assert!(matches!(
        rt(
            addr,
            V1AlphaReq::FileContainingExtension(Box::new(ExtensionRequest {
                containing_type: "pkg.T".into(),
                extension_number: 42,
                ..Default::default()
            }))
        )
        .await,
        V1AlphaResp::ErrorResponse(_)
    ));

    // Suppress unused-warning on the outer `config` variable — kept
    // for symmetry with the v1 helper, even though `rt` builds its
    // own per-call to keep each round-trip on its own stream.
    let _ = config;
}

#[tokio::test]
async fn v1alpha_path_serves_same_state() {
    use connectrpc_reflection::wire::v1alpha::{
        MessageRequest as V1AlphaReq, MessageResponse as V1AlphaResp,
        ServerReflectionClient as V1AlphaClient, ServerReflectionRequest as V1AlphaRequest,
    };

    let svc = ReflectionService::builder().build().unwrap();
    let router = svc.into_router(Router::new());
    let app = router.into_axum_router();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let config = ClientConfig::new(format!("http://{addr}").parse().unwrap());
    let client: V1AlphaClient<HttpClient> = V1AlphaClient::new(HttpClient::plaintext(), config);

    let mut stream = client.server_reflection_info().await.unwrap();
    stream
        .send(V1AlphaRequest {
            host: String::new(),
            message_request: Some(V1AlphaReq::ListServices(String::new())),
            ..Default::default()
        })
        .await
        .unwrap();
    stream.close_send();

    let view = stream.message().await.unwrap().expect("response present");
    let resp = view.to_owned_message().message_response.unwrap();

    match resp {
        V1AlphaResp::ListServicesResponse(list) => {
            let names: Vec<&str> = list.service.iter().map(|s| s.name.as_str()).collect();
            assert!(
                names.contains(&SERVER_REFLECTION_V1ALPHA_SERVICE_NAME),
                "v1alpha self-describing list must include v1alpha service: {names:?}"
            );
        }
        other => panic!("expected ListServicesResponse, got {other:?}"),
    }
}

/// A v1-only router must NOT expose the v1alpha path. The test drives
/// a real round-trip and asserts at least one of:
///   - the call setup fails,
///   - the send fails,
///   - the stream yields no response, or
///   - the response is a clean error / empty payload.
/// A populated `ListServicesResponse` would be a regression: the
/// v1alpha service leaked through a v1-only router.
#[tokio::test]
async fn v1_only_router_omits_v1alpha_path() {
    use connectrpc_reflection::wire::v1alpha::{
        MessageRequest as V1AlphaReq, MessageResponse as V1AlphaResp,
        ServerReflectionClient as V1AlphaClient, ServerReflectionRequest as V1AlphaRequest,
    };

    let svc = ReflectionService::builder().build().unwrap();
    let router = svc.v1_only().into_router(Router::new());
    let app = router.into_axum_router();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let config = ClientConfig::new(format!("http://{addr}").parse().unwrap());
    let client: V1AlphaClient<HttpClient> = V1AlphaClient::new(HttpClient::plaintext(), config);

    // Track that *something* prevented a populated reply — if we get
    // all the way through without observing one of the acceptable
    // failure modes, that's a leak.
    let mut stream = match client.server_reflection_info().await {
        Ok(s) => s,
        Err(_) => return, // call setup failed — pass
    };
    let send_result = stream
        .send(V1AlphaRequest {
            host: String::new(),
            message_request: Some(V1AlphaReq::ListServices(String::new())),
            ..Default::default()
        })
        .await;
    stream.close_send();

    if send_result.is_err() {
        return; // send failed — pass
    }
    let view = match stream.message().await {
        Ok(Some(v)) => v,
        Ok(None) | Err(_) => return, // no response / stream error — pass
    };
    let resp = view.to_owned_message().message_response;
    match resp {
        None => {}                                // no oneof set — pass
        Some(V1AlphaResp::ErrorResponse(_)) => {} // error payload — pass
        Some(V1AlphaResp::ListServicesResponse(list)) => {
            // Only acceptable if the list is empty. A non-empty list
            // is a regression.
            assert!(
                list.service.is_empty(),
                "v1alpha leaked through a v1-only router: {:?}",
                list.service.iter().map(|s| &s.name).collect::<Vec<_>>()
            );
        }
        Some(other) => {
            panic!("v1alpha leaked through a v1-only router with unexpected response: {other:?}")
        }
    }
}

/// Cross-request dedup: asking for the same file twice in one stream
/// returns it once, then an empty file list on the second hit.
#[tokio::test]
async fn second_request_for_same_file_is_deduped() {
    let client = spawn_server().await;
    let mut stream = client.server_reflection_info().await.unwrap();

    for _ in 0..2 {
        stream
            .send(ServerReflectionRequest {
                host: String::new(),
                message_request: Some(MessageRequest::FileByFilename(
                    "grpc/reflection/v1/reflection.proto".into(),
                )),
                ..Default::default()
            })
            .await
            .unwrap();
    }
    stream.close_send();

    let first = stream.message().await.unwrap().unwrap().to_owned_message();
    let second = stream.message().await.unwrap().unwrap().to_owned_message();

    match (first.message_response, second.message_response) {
        (
            Some(MessageResponse::FileDescriptorResponse(a)),
            Some(MessageResponse::FileDescriptorResponse(b)),
        ) => {
            assert_eq!(a.file_descriptor_proto.len(), 1);
            assert!(
                b.file_descriptor_proto.is_empty(),
                "repeat request must dedup to empty file list"
            );
        }
        (a, b) => panic!("expected two FileDescriptorResponses, got {a:?} / {b:?}"),
    }
}
