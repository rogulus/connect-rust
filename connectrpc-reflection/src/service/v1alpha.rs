//! Trait impl for `grpc.reflection.v1alpha.ServerReflection`.
//!
//! v1alpha and v1 are wire-compatible (same field numbers, same
//! oneof shapes, only the proto `package` name differs). Their
//! generated Rust types are distinct module paths, so we cannot share
//! the trait impl directly without a trait abstraction.
//!
//! The internal [`dispatch`](crate::dispatch) routine is package-
//! agnostic; this module owns the v1alpha-specific encode/decode at
//! the seam. The shape mirrors [`super::v1`] exactly — keep them in
//! sync.

use std::sync::Arc;

use buffa::view::OwnedView;
use connectrpc::{ConnectError, RequestContext, Response, ServiceResult, ServiceStream};
use futures::StreamExt as _;

use crate::connect::grpc::reflection::v1alpha::ServerReflection;
use crate::dispatch::{ReflectRequest, ReflectResponse, StreamDedup, dispatch};
use crate::proto::grpc::reflection::v1alpha::__buffa::oneof::server_reflection_request::MessageRequest;
use crate::proto::grpc::reflection::v1alpha::__buffa::oneof::server_reflection_response::MessageResponse;
use crate::proto::grpc::reflection::v1alpha::ServerReflectionRequestView;
use crate::proto::grpc::reflection::v1alpha::{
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
                Some(Err(e)) => Some((Err(e), None)),
                Some(Ok(req_view)) => {
                    let owned = req_view.to_owned_message();
                    match build_response(&state, owned, &mut dedup) {
                        Ok(resp) => Some((Ok(resp), Some((requests, state, dedup)))),
                        Err(e) => Some((Err(e), None)),
                    }
                }
            }
        });

        Response::stream_ok(stream)
    }
}

fn build_response(
    state: &Arc<ReflectionState>,
    req: ServerReflectionRequest,
    dedup: &mut StreamDedup,
) -> Result<ServerReflectionResponse, ConnectError> {
    // See v1::build_response for the ownership rationale.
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
            crate::proto::grpc::reflection::v1alpha::ErrorResponse {
                error_code: code,
                error_message: message,
                ..Default::default()
            },
        )),
    }
}
