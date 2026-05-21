//! Trait impl for `grpc.reflection.v1.ServerReflection`.
//!
//! Decodes each `ServerReflectionRequest` view to its owned form,
//! converts to the normalized [`ReflectRequest`], dispatches, and
//! converts the response back to v1's `ServerReflectionResponse`.

use std::sync::Arc;

use buffa::view::OwnedView;
use connectrpc::{ConnectError, RequestContext, Response, ServiceResult, ServiceStream};
use futures::StreamExt as _;

use crate::connect::grpc::reflection::v1::ServerReflection;
use crate::dispatch::{ReflectRequest, ReflectResponse, StreamDedup, dispatch};
use crate::proto::grpc::reflection::v1::__buffa::oneof::server_reflection_request::MessageRequest;
use crate::proto::grpc::reflection::v1::__buffa::oneof::server_reflection_response::MessageResponse;
use crate::proto::grpc::reflection::v1::ServerReflectionRequestView;
use crate::proto::grpc::reflection::v1::{
    ExtensionNumberResponse, FileDescriptorResponse, ListServiceResponse, ServerReflectionRequest,
    ServerReflectionResponse, ServiceResponse,
};
use crate::state::ReflectionState;

pub(crate) struct ServiceImpl {
    state: Arc<ReflectionState>,
}

impl ServiceImpl {
    pub(crate) fn new(state: Arc<ReflectionState>) -> Self {
        Self { state }
    }
}

impl ServerReflection for ServiceImpl {
    async fn server_reflection_info(
        &self,
        _ctx: RequestContext,
        requests: ServiceStream<OwnedView<ServerReflectionRequestView<'static>>>,
    ) -> ServiceResult<ServiceStream<ServerReflectionResponse>> {
        let state = Arc::clone(&self.state);
        let dedup = StreamDedup::new();

        let stream = futures::stream::unfold(Some((requests, state, dedup)), |slot| async move {
            let (mut requests, state, mut dedup) = slot?;
            match requests.next().await {
                None => None,
                Some(Err(e)) => {
                    // Surface the request-side error once, then end
                    // the response stream. Leaving `slot = None` on
                    // the next iteration short-circuits via the `?`
                    // above, so the stream terminates even if the
                    // underlying `requests` stream keeps yielding.
                    Some((Err(e), None))
                }
                Some(Ok(req_view)) => {
                    // `to_owned_message()` allocates the request once.
                    // The view's borrow into the decoded buffer is
                    // released here, before the next `.next().await`.
                    let owned = req_view.to_owned_message();
                    match build_response(&state, owned, &mut dedup) {
                        Ok(resp) => Some((Ok(resp), Some((requests, state, dedup)))),
                        // Protocol-level error (e.g. malformed request
                        // with no oneof variant set). Match grpc-go:
                        // close the stream with a gRPC error rather
                        // than emit an in-stream ErrorResponse.
                        Err(e) => Some((Err(e), None)),
                    }
                }
            }
        });

        Response::stream_ok(stream)
    }
}

/// Build a full `ServerReflectionResponse` from one incoming request.
/// The spec requires us to echo back `valid_host` and the original
/// request so clients can pipeline.
///
/// Returns `Err(ConnectError::invalid_argument)` when the request has
/// no oneof variant set — that's a malformed request, and grpc-go
/// terminates the stream with `codes.InvalidArgument` rather than
/// emitting an in-stream `ErrorResponse`. We follow.
fn build_response(
    state: &Arc<ReflectionState>,
    req: ServerReflectionRequest,
    dedup: &mut StreamDedup,
) -> Result<ServerReflectionResponse, ConnectError> {
    // The spec requires us to echo `original_request` verbatim, so
    // `req` is moved into the response intact. The host and oneof
    // are cloned out to feed the dispatcher; mutating `req` to dodge
    // the clones would empty fields the wire echo must preserve.
    let reflect_req = match req.message_request.clone() {
        Some(mr) => to_reflect_request(mr),
        None => {
            return Err(ConnectError::invalid_argument(
                "ServerReflectionRequest.message_request must be set",
            ));
        }
    };
    let host = req.host.clone();
    let resp = dispatch(state, reflect_req, dedup);
    Ok(ServerReflectionResponse {
        valid_host: host,
        original_request: req.into(),
        message_response: Some(to_message_response(resp)),
        ..Default::default()
    })
}

fn to_reflect_request(mr: MessageRequest) -> ReflectRequest {
    match mr {
        MessageRequest::FileByFilename(s) => ReflectRequest::FileByFilename(s),
        MessageRequest::FileContainingSymbol(s) => ReflectRequest::FileContainingSymbol(s),
        MessageRequest::FileContainingExtension(ext) => ReflectRequest::FileContainingExtension {
            containing_type: ext.containing_type,
            extension_number: ext.extension_number,
        },
        MessageRequest::AllExtensionNumbersOfType(s) => {
            ReflectRequest::AllExtensionNumbersOfType(s)
        }
        MessageRequest::ListServices(_) => ReflectRequest::ListServices,
    }
}

fn to_message_response(resp: ReflectResponse) -> MessageResponse {
    match resp {
        ReflectResponse::FileDescriptor { encoded_files } => {
            MessageResponse::FileDescriptorResponse(Box::new(FileDescriptorResponse {
                file_descriptor_proto: encoded_files,
                ..Default::default()
            }))
        }
        ReflectResponse::ExtensionNumbers {
            base_type_name,
            numbers,
        } => MessageResponse::AllExtensionNumbersResponse(Box::new(ExtensionNumberResponse {
            base_type_name,
            extension_number: numbers,
            ..Default::default()
        })),
        ReflectResponse::ListServices(names) => {
            MessageResponse::ListServicesResponse(Box::new(ListServiceResponse {
                service: names
                    .into_iter()
                    .map(|name| ServiceResponse {
                        name,
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            }))
        }
        ReflectResponse::Error { code, message } => MessageResponse::ErrorResponse(Box::new(
            crate::proto::grpc::reflection::v1::ErrorResponse {
                error_code: code,
                error_message: message,
                ..Default::default()
            },
        )),
    }
}
