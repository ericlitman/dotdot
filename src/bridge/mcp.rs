use serde::Deserialize;
use serde_json::{Value, json};

use crate::bridge::server::Bridge;

const PROTOCOL_VERSIONS: [&str; 3] = ["2025-06-18", "2025-03-26", "2024-11-05"];

const PARSE_ERROR: i64 = -32700;
const INVALID_REQUEST: i64 = -32600;
const METHOD_NOT_FOUND: i64 = -32601;
const INVALID_PARAMS: i64 = -32602;

type RpcError = (i64, String);

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CallEchoDotArgs {
    device_id: String,
    message: Option<String>,
}

pub(crate) async fn handle_request(body: &[u8], bridge: &Bridge) -> Option<Value> {
    let request: Value = match serde_json::from_slice(body) {
        Ok(request) => request,
        Err(err) => return Some(error_reply(Value::Null, PARSE_ERROR, err.to_string())),
    };
    let id = request.get("id").cloned();
    let (Some("2.0"), Some(method)) = (request["jsonrpc"].as_str(), request["method"].as_str())
    else {
        return Some(error_reply(
            id.unwrap_or_default(),
            INVALID_REQUEST,
            "expected a JSON-RPC 2.0 request".to_string(),
        ));
    };
    let id = id?;
    let params = &request["params"];
    let result = match method {
        "initialize" => Ok(initialize(params)),
        "ping" => Ok(json!({})),
        "tools/list" => Ok(json!({ "tools": tools() })),
        "tools/call" => call_tool(params, bridge).await,
        _ => Err((METHOD_NOT_FOUND, format!("unknown method `{method}`"))),
    };
    Some(match result {
        Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
        Err((code, message)) => error_reply(id, code, message),
    })
}

fn initialize(params: &Value) -> Value {
    let requested = params["protocolVersion"].as_str();
    let version = PROTOCOL_VERSIONS
        .into_iter()
        .find(|v| Some(*v) == requested)
        .unwrap_or(PROTOCOL_VERSIONS[0]);
    json!({
        "protocolVersion": version,
        "capabilities": { "tools": {} },
        "serverInfo": { "name": "dotdot-bridge", "version": env!("CARGO_PKG_VERSION") },
    })
}

fn tools() -> Value {
    json!([
        {
            "name": "list_echo_dots",
            "description": "List the Echo Dots connected to the dotdot bridge, with whether each is online, muted, in a call, and accepts server-initiated calls.",
            "inputSchema": { "type": "object", "properties": {}, "additionalProperties": false },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false,
            },
        },
        {
            "name": "call_echo_dot",
            "description": "Start a voice call between the assistant and one Echo Dot. The device chimes before it opens its microphone. Fails if the device is offline, muted, already in a call, or does not accept server-initiated calls.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "device_id": {
                        "type": "string",
                        "description": "Exact device_id of the target Echo Dot from list_echo_dots",
                    },
                    "message": {
                        "type": "string",
                        "description": "Optional brief spoken update or context for the call",
                    },
                },
                "required": ["device_id"],
                "additionalProperties": false,
            },
            "annotations": {
                "readOnlyHint": false,
                "destructiveHint": false,
                "idempotentHint": false,
                "openWorldHint": false,
            },
        },
    ])
}

async fn call_tool(params: &Value, bridge: &Bridge) -> Result<Value, RpcError> {
    match params["name"].as_str() {
        Some("list_echo_dots") => Ok(tool_result(
            false,
            json!({ "devices": bridge.list_devices() }),
        )),
        Some("call_echo_dot") => {
            let args = CallEchoDotArgs::deserialize(&params["arguments"])
                .map_err(|err| (INVALID_PARAMS, err.to_string()))?;
            if args.device_id.trim().is_empty() {
                return Err((INVALID_PARAMS, "device_id must not be empty".to_string()));
            }
            Ok(
                match bridge
                    .start_proactive_call(&args.device_id, args.message)
                    .await
                {
                    Ok(call_id) => tool_result(
                        false,
                        json!({ "status": "started", "device_id": args.device_id, "call_id": call_id }),
                    ),
                    Err(err) => tool_result(
                        true,
                        json!({ "error": err.code(), "message": err.to_string() }),
                    ),
                },
            )
        }
        _ => Err((INVALID_PARAMS, format!("unknown tool {}", params["name"]))),
    }
}

fn tool_result(is_error: bool, structured: Value) -> Value {
    json!({
        "isError": is_error,
        "content": [{ "type": "text", "text": structured.to_string() }],
        "structuredContent": structured,
    })
}

fn error_reply(id: Value, code: i64, message: String) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::time::Duration;

    use futures_util::{SinkExt, StreamExt};
    use serde_json::{Value, json};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::{mpsc, oneshot};
    use tokio::task::JoinHandle;
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

    use crate::backends::{BackendError, BackendEvent, BoxFuture, VoiceBackend};
    use crate::bridge::server::BridgeServer;
    use crate::config::AppConfig;
    use crate::protocol::{AudioFormat, ControlMessage, PROTOCOL_VERSION};

    const TOKEN: &str = "test-secret-token-12345";

    type Satellite = WebSocketStream<MaybeTlsStream<TcpStream>>;

    struct NoopBackend;

    impl VoiceBackend for NoopBackend {
        fn name(&self) -> &'static str {
            "noop"
        }
        fn start(&self, _: mpsc::Sender<BackendEvent>) -> BoxFuture<'_, Result<(), BackendError>> {
            Box::pin(async { Ok(()) })
        }
        fn start_call(&self) -> BoxFuture<'_, Result<(), BackendError>> {
            Box::pin(async { Ok(()) })
        }
        fn stop_call(&self, _: String) -> BoxFuture<'_, Result<(), BackendError>> {
            Box::pin(async { Ok(()) })
        }
        fn send_uplink_pcm(&self, _: Vec<u8>) -> BoxFuture<'_, Result<bool, BackendError>> {
            Box::pin(async { Ok(false) })
        }
        fn set_muted(&self, _: bool) -> BoxFuture<'_, Result<(), BackendError>> {
            Box::pin(async { Ok(()) })
        }
        fn shutdown(&self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    struct TestBridge {
        addr: SocketAddr,
        http: reqwest::Client,
        shutdown: oneshot::Sender<()>,
        task: JoinHandle<()>,
    }

    impl TestBridge {
        async fn start(enable_mcp: bool) -> Self {
            let mut config = AppConfig::default();
            config.bridge.enable_mcp = enable_mcp;
            let server = BridgeServer::new(config, TOKEN.to_string(), Arc::new(NoopBackend));
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (shutdown, shutdown_rx) = oneshot::channel::<()>();
            let task = tokio::spawn(async move {
                server
                    .run_with_listener(listener, async {
                        let _ = shutdown_rx.await;
                    })
                    .await
                    .unwrap();
            });
            Self {
                addr,
                http: reqwest::Client::new(),
                shutdown,
                task,
            }
        }

        fn post(&self, token: Option<&str>, body: &Value) -> reqwest::RequestBuilder {
            let req = self
                .http
                .post(format!("http://{}/mcp", self.addr))
                .json(body);
            match token {
                Some(token) => req.bearer_auth(token),
                None => req,
            }
        }

        async fn rpc(&self, method: &str, params: Value) -> Value {
            let resp = self
                .post(
                    Some(TOKEN),
                    &json!({ "jsonrpc": "2.0", "id": 7, "method": method, "params": params }),
                )
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 200);
            let reply: Value = resp.json().await.unwrap();
            assert_eq!(reply["id"], 7);
            reply
        }

        async fn call_tool(&self, name: &str, arguments: Value) -> Value {
            self.rpc(
                "tools/call",
                json!({ "name": name, "arguments": arguments }),
            )
            .await
        }

        async fn connect(&self, device_id: &str, allow: bool, muted: bool) -> Satellite {
            let mut req = format!("ws://{}/ws", self.addr)
                .into_client_request()
                .unwrap();
            req.headers_mut().insert(
                ::http::header::AUTHORIZATION,
                ::http::HeaderValue::from_str(&format!("Bearer {TOKEN}")).unwrap(),
            );
            let (mut ws, _) = connect_async(req).await.unwrap();
            send(
                &mut ws,
                ControlMessage::Hello {
                    protocol_version: PROTOCOL_VERSION,
                    device_id: device_id.to_string(),
                    muted,
                    audio_format: AudioFormat::default(),
                    allow_server_initiated_calls: allow,
                },
            )
            .await;
            assert!(matches!(
                next_control(&mut ws).await,
                ControlMessage::Welcome { .. }
            ));
            ws
        }

        async fn shutdown(self) {
            let _ = self.shutdown.send(());
            self.task.await.unwrap();
        }
    }

    async fn send(ws: &mut Satellite, msg: ControlMessage) {
        ws.send(Message::Text(msg.to_json().unwrap().into()))
            .await
            .unwrap();
    }

    async fn next_control(ws: &mut Satellite) -> ControlMessage {
        let msg = tokio::time::timeout(Duration::from_secs(2), ws.next())
            .await
            .expect("timed out waiting for bridge message")
            .unwrap()
            .unwrap();
        ControlMessage::from_json(msg.to_text().unwrap()).unwrap()
    }

    #[tokio::test]
    async fn disabled_mcp_is_not_found_with_or_without_auth() {
        let bridge = TestBridge::start(false).await;
        let ping = json!({ "jsonrpc": "2.0", "id": 1, "method": "ping" });
        for token in [None, Some(TOKEN)] {
            let resp = bridge.post(token, &ping).send().await.unwrap();
            assert_eq!(resp.status(), 404);
        }
        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn enabled_mcp_requires_auth_and_post() {
        let bridge = TestBridge::start(true).await;
        let ping = json!({ "jsonrpc": "2.0", "id": 1, "method": "ping" });
        for token in [None, Some("wrong")] {
            let resp = bridge.post(token, &ping).send().await.unwrap();
            assert_eq!(resp.status(), 401);
        }
        let get = bridge
            .http
            .get(format!("http://{}/mcp", bridge.addr))
            .bearer_auth(TOKEN)
            .send()
            .await
            .unwrap();
        assert_eq!(get.status(), 405);
        assert_eq!(get.headers()["allow"], "POST");
        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn json_rpc_session_lists_and_calls_echo_dots() {
        let bridge = TestBridge::start(true).await;

        let init = bridge
            .rpc("initialize", json!({ "protocolVersion": "2025-03-26" }))
            .await;
        assert_eq!(init["result"]["protocolVersion"], "2025-03-26");
        assert_eq!(init["result"]["capabilities"], json!({ "tools": {} }));
        assert_eq!(init["result"]["serverInfo"]["name"], "dotdot-bridge");
        let unknown_version = bridge
            .rpc("initialize", json!({ "protocolVersion": "1999-01-01" }))
            .await;
        assert_eq!(unknown_version["result"]["protocolVersion"], "2025-06-18");

        let initialized = bridge
            .post(
                Some(TOKEN),
                &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(initialized.status(), 202);
        assert!(initialized.bytes().await.unwrap().is_empty());

        assert_eq!(bridge.rpc("ping", json!({})).await["result"], json!({}));

        let tools = bridge.rpc("tools/list", json!({})).await;
        let annotations: Vec<(&str, &Value)> = tools["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| (t["name"].as_str().unwrap(), &t["annotations"]))
            .collect();
        let hints = |read_only: bool, idempotent: bool| {
            json!({
                "readOnlyHint": read_only,
                "destructiveHint": false,
                "idempotentHint": idempotent,
                "openWorldHint": false,
            })
        };
        assert_eq!(
            annotations,
            [
                ("list_echo_dots", &hints(true, true)),
                ("call_echo_dot", &hints(false, false)),
            ]
        );

        let mut kitchen = bridge.connect("kitchen", true, false).await;
        let _office = bridge.connect("office", true, false).await;
        let _muted = bridge.connect("muted", true, true).await;
        let _opted_out = bridge.connect("opted-out", false, false).await;

        let listed = bridge.call_tool("list_echo_dots", json!({})).await;
        let devices = &listed["result"]["structuredContent"]["devices"];
        assert_eq!(devices.as_array().unwrap().len(), 4);
        assert_eq!(
            devices[0],
            json!({
                "device_id": "kitchen",
                "online": true,
                "muted": false,
                "allow_server_initiated_calls": true,
                "in_call": false,
            })
        );
        let text = listed["result"]["content"][0]["text"].as_str().unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(text).unwrap(),
            listed["result"]["structuredContent"]
        );

        let call = tokio::spawn({
            let req = bridge.post(
                Some(TOKEN),
                &json!({
                    "jsonrpc": "2.0",
                    "id": 8,
                    "method": "tools/call",
                    "params": {
                        "name": "call_echo_dot",
                        "arguments": { "device_id": "kitchen", "message": "Dinner is ready" },
                    },
                }),
            );
            async move { req.send().await.unwrap().json::<Value>().await.unwrap() }
        });
        let ControlMessage::ProactiveStart { call_id } = next_control(&mut kitchen).await else {
            panic!("expected ProactiveStart");
        };
        send(
            &mut kitchen,
            ControlMessage::ProactiveAck {
                call_id,
                accepted: true,
                reason: None,
            },
        )
        .await;
        let started = call.await.unwrap()["result"].clone();
        assert_eq!(started["isError"], false);
        assert_eq!(
            started["structuredContent"],
            json!({ "status": "started", "device_id": "kitchen", "call_id": call_id })
        );

        for (device_id, code) in [
            ("ghost", "device_offline"),
            ("muted", "device_muted"),
            ("opted-out", "device_opted_out"),
            ("office", "bridge_busy"),
        ] {
            let result = bridge
                .call_tool("call_echo_dot", json!({ "device_id": device_id }))
                .await["result"]
                .clone();
            assert_eq!(result["isError"], true, "{device_id}");
            assert_eq!(result["structuredContent"]["error"], code);
        }

        for arguments in [
            json!({}),
            json!({ "device_id": "" }),
            json!({ "device_id": 5 }),
            json!({ "device_id": "kitchen", "extra": true }),
        ] {
            let reply = bridge.call_tool("call_echo_dot", arguments).await;
            assert_eq!(reply["error"]["code"], -32602);
        }
        assert_eq!(
            bridge.call_tool("no_such_tool", json!({})).await["error"]["code"],
            -32602
        );
        assert_eq!(
            bridge.rpc("resources/list", json!({})).await["error"]["code"],
            -32601
        );

        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn malformed_json_rpc_returns_protocol_errors() {
        let bridge = TestBridge::start(true).await;
        let raw = |body: &'static str| {
            bridge
                .http
                .post(format!("http://{}/mcp", bridge.addr))
                .bearer_auth(TOKEN)
                .body(body)
                .send()
        };
        let parse: Value = raw("{").await.unwrap().json().await.unwrap();
        assert_eq!(
            (parse["id"].clone(), parse["error"]["code"].clone()),
            (Value::Null, json!(-32700))
        );
        let invalid: Value = raw(r#"{"jsonrpc":"1.0","id":3,"method":"ping"}"#)
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            (invalid["id"].clone(), invalid["error"]["code"].clone()),
            (json!(3), json!(-32600))
        );
        bridge.shutdown().await;
    }
}
