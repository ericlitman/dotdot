use axum::{
    Json, Router,
    extract::{Form, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

#[derive(Clone)]
pub struct Fake {
    pub base: String,
    pub calls: Arc<Mutex<Vec<Value>>>,
    pub reply: Arc<Mutex<Value>>,
}

impl Fake {
    pub async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let fake = Self {
            base: base.clone(),
            calls: Default::default(),
            reply: Arc::new(Mutex::new(
                json!({"threadId":"thread","projectId":"second","runId":"run","status":"queued"}),
            )),
        };
        let router = Router::new()
            .route("/.well-known/oauth-protected-resource/mcp", get(resource))
            .route("/.well-known/oauth-authorization-server", get(metadata))
            .route("/register", post(register))
            .route("/token", post(token))
            .route("/mcp", post(mcp))
            .with_state(fake.clone());
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        fake
    }
}

async fn resource(State(fake): State<Fake>) -> Json<Value> {
    Json(json!({
        "resource": format!("{}/mcp",fake.base),
        "authorization_servers":[fake.base],
        "scopes_supported":["orchestration:read","orchestration:operate"]
    }))
}

async fn metadata(State(fake): State<Fake>) -> Json<Value> {
    let issuer = fake.base;
    Json(json!({
        "issuer":issuer,
        "registration_endpoint":format!("{issuer}/register"),
        "authorization_endpoint":format!("{issuer}/authorize"),
        "token_endpoint":format!("{issuer}/token"),
        "authorization_response_iss_parameter_supported":true,
        "code_challenge_methods_supported":["S256"],
        "response_types_supported":["code"],
        "grant_types_supported":["authorization_code"]
    }))
}

async fn register(Json(req): Json<Value>) -> Json<Value> {
    Json(json!({
        "client_id":"fake-client",
        "redirect_uris":req["redirect_uris"],
        "token_endpoint_auth_method":"none"
    }))
}

async fn token(
    State(fake): State<Fake>,
    Form(params): Form<HashMap<String, String>>,
) -> Json<Value> {
    assert_eq!(params["resource"], format!("{}/mcp", fake.base));
    assert!(params.contains_key("code_verifier"));
    let scope = if params["code"] == "readonly" {
        "orchestration:read"
    } else {
        "orchestration:read orchestration:operate"
    };
    Json(json!({"token_type":"Bearer","access_token":"fake-grant","scope":scope,"expires_in":3600}))
}

async fn mcp(State(fake): State<Fake>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    if headers.get("authorization").and_then(|v| v.to_str().ok()) != Some("Bearer fake-grant") {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let result = match body["method"].as_str().unwrap() {
        "initialize" => {
            json!({"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"fixture","version":"1"}})
        }
        "notifications/initialized" => return StatusCode::ACCEPTED.into_response(),
        "tools/list" => {
            json!({"tools":[{
                "name":"t3_thread_launch",
                "inputSchema":{"type":"object","properties":{
                    "projectId":{},"message":{},"title":{},"runtimeMode":{},"clientRequestId":{}
                }}
            }]})
        }
        "tools/call" => {
            let params = &body["params"];
            fake.calls.lock().unwrap().push(params.clone());
            let id = if params["arguments"]["cursor"] == 0 {
                "first"
            } else {
                "second"
            };
            let data = match params["name"].as_str().unwrap() {
                "t3_project_list" => {
                    json!({"projects":[{"id":id,"title":"Same name","workspaceRoot":format!("/{id}")}],"nextCursor":if id=="first"{Some(1)}else{None}})
                }
                "t3_project_read" => {
                    json!({"id":"second","title":"Same name","workspaceRoot":"/second","defaultModelSelection":null})
                }
                "t3_thread_launch" => fake.reply.lock().unwrap().clone(),
                other => panic!("unexpected tool {other}"),
            };
            if data["drop"] == true {
                return StatusCode::BAD_GATEWAY.into_response();
            }
            json!({"structuredContent":data,"content":[],"isError":data["error"]==true})
        }
        _ => return StatusCode::BAD_REQUEST.into_response(),
    };
    Json(json!({"jsonrpc":"2.0","id":body["id"],"result":result})).into_response()
}
