use std::net::SocketAddr;
use std::sync::Arc;

use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::header::{ALLOW, AUTHORIZATION, CONTENT_TYPE};
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::handshake::server::create_response_with_body;
use tokio_tungstenite::tungstenite::protocol::Role;
use tracing::{debug, warn};

use crate::bridge::mcp;
use crate::bridge::server::{Bridge, ProactiveCallError, verify_bearer_header};

pub(crate) const MAX_HTTP_BODY_BYTES: usize = 64 * 1024;

type HttpResponse = Response<Full<Bytes>>;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct StartCallRequest {
    device_id: String,
    prompt: Option<String>,
}

pub(crate) async fn serve_connection(
    stream: TcpStream,
    peer_addr: SocketAddr,
    bridge: Arc<Bridge>,
) {
    let service = service_fn(move |req| tokio::spawn(route(req, peer_addr, Arc::clone(&bridge))));
    if let Err(err) = hyper::server::conn::http1::Builder::new()
        .serve_connection(TokioIo::new(stream), service)
        .with_upgrades()
        .await
    {
        debug!(%peer_addr, %err, "HTTP connection ended with error");
    }
}

async fn route(req: Request<Incoming>, peer_addr: SocketAddr, bridge: Arc<Bridge>) -> HttpResponse {
    if req.uri().path() == "/mcp" && !bridge.mcp_enabled() {
        return not_found();
    }
    let auth = req
        .headers()
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok());
    if !verify_bearer_header(auth, bridge.token()) {
        warn!(%peer_addr, path = req.uri().path(), "Rejected request with missing or invalid Bearer token");
        return error_response(StatusCode::UNAUTHORIZED, "unauthorized", "unauthorized");
    }

    let path = req.uri().path();
    if path == "/api" || path.starts_with("/api/") {
        return api(req, &bridge).await;
    }
    if path == "/mcp" {
        return mcp_endpoint(req, &bridge).await;
    }
    upgrade_websocket(req, peer_addr, bridge)
}

async fn api(req: Request<Incoming>, bridge: &Bridge) -> HttpResponse {
    match (req.method(), req.uri().path()) {
        (&Method::GET, "/api/devices") => {
            json_response(StatusCode::OK, json!({ "devices": bridge.list_devices() }))
        }
        (&Method::POST, "/api/calls") => start_call(req, bridge).await,
        (&Method::POST, "/api/calls/stop") => {
            let status = if bridge.stop_active_call("http_stop").await {
                "stopped"
            } else {
                "idle"
            };
            json_response(StatusCode::OK, json!({ "status": status }))
        }
        _ => not_found(),
    }
}

async fn mcp_endpoint(req: Request<Incoming>, bridge: &Bridge) -> HttpResponse {
    if req.method() != Method::POST {
        return Response::builder()
            .status(StatusCode::METHOD_NOT_ALLOWED)
            .header(ALLOW, "POST")
            .body(Full::default())
            .expect("valid 405 response");
    }
    let body = match read_body(req).await {
        Ok(body) => body,
        Err(resp) => return resp,
    };
    match mcp::handle_request(&body, bridge).await {
        Some(reply) => json_response(StatusCode::OK, reply),
        None => Response::builder()
            .status(StatusCode::ACCEPTED)
            .body(Full::default())
            .expect("valid 202 response"),
    }
}

async fn read_body(req: Request<Incoming>) -> Result<Bytes, HttpResponse> {
    match Limited::new(req.into_body(), MAX_HTTP_BODY_BYTES)
        .collect()
        .await
    {
        Ok(collected) => Ok(collected.to_bytes()),
        Err(err) if err.is::<LengthLimitError>() => Err(error_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            "payload_too_large",
            &format!("request body exceeds {MAX_HTTP_BODY_BYTES} bytes"),
        )),
        Err(err) => Err(error_response(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            &err.to_string(),
        )),
    }
}

async fn start_call(req: Request<Incoming>, bridge: &Bridge) -> HttpResponse {
    let body = match read_body(req).await {
        Ok(body) => body,
        Err(resp) => return resp,
    };
    let request: StartCallRequest = match serde_json::from_slice(&body) {
        Ok(request) => request,
        Err(err) => {
            return error_response(StatusCode::BAD_REQUEST, "invalid_request", &err.to_string());
        }
    };
    if request.device_id.trim().is_empty() {
        return error_response(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "device_id must not be empty",
        );
    }

    match bridge
        .start_proactive_call(&request.device_id, request.prompt)
        .await
    {
        Ok(call_id) => json_response(
            StatusCode::OK,
            json!({ "status": "started", "device_id": request.device_id, "call_id": call_id }),
        ),
        Err(err) => error_response(proactive_error_status(&err), err.code(), &err.to_string()),
    }
}

fn proactive_error_status(err: &ProactiveCallError) -> StatusCode {
    match err {
        ProactiveCallError::UnsupportedPrompt => StatusCode::BAD_REQUEST,
        ProactiveCallError::DeviceOffline(_) => StatusCode::NOT_FOUND,
        ProactiveCallError::DeviceMuted(_) | ProactiveCallError::Busy => StatusCode::CONFLICT,
        ProactiveCallError::OptedOut(_) | ProactiveCallError::Rejected { .. } => {
            StatusCode::FORBIDDEN
        }
        ProactiveCallError::Backend(crate::backends::BackendError::Auth(_)) => {
            StatusCode::UNAUTHORIZED
        }
        ProactiveCallError::Backend(_) => StatusCode::BAD_GATEWAY,
    }
}

fn upgrade_websocket(
    mut req: Request<Incoming>,
    peer_addr: SocketAddr,
    bridge: Arc<Bridge>,
) -> HttpResponse {
    let Ok(response) = create_response_with_body(&req, Full::default) else {
        return error_response(
            StatusCode::BAD_REQUEST,
            "websocket_upgrade_required",
            "expected a WebSocket upgrade or an /api endpoint",
        );
    };
    let on_upgrade = hyper::upgrade::on(&mut req);
    tokio::spawn(async move {
        match on_upgrade.await {
            Ok(upgraded) => {
                let ws =
                    WebSocketStream::from_raw_socket(TokioIo::new(upgraded), Role::Server, None)
                        .await;
                bridge.serve_satellite(ws, peer_addr).await;
            }
            Err(err) => debug!(%peer_addr, %err, "WebSocket upgrade failed"),
        }
    });

    response
}

fn json_response(status: StatusCode, body: Value) -> HttpResponse {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(body.to_string())))
        .expect("valid JSON response")
}

fn not_found() -> HttpResponse {
    error_response(StatusCode::NOT_FOUND, "not_found", "unknown endpoint")
}

fn error_response(status: StatusCode, code: &str, message: &str) -> HttpResponse {
    json_response(status, json!({ "error": code, "message": message }))
}
