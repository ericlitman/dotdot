use dotdot_bridge::config::AppConfig;
use std::process::Command;

#[test]
fn t3_alone_enables_phonetic_route() {
    let dir = tempfile::tempdir().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_dotdot"))
        .current_dir(dir.path())
        .args(["init", "--non-interactive", "--assistants", "t3"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let cfg = AppConfig::load(dir.path().join("config.local.toml")).unwrap();
    assert!(cfg.satellite.enable_wake_word);
    assert_eq!(cfg.satellite.wake_word_phrase, "hey tee three @hey_t3");
    assert_eq!(cfg.bridge.routes["hey_t3"].as_str(), "t3-thread");
}

mod common;

use axum::{Router, body::Bytes, routing::post};
use common::Fake;
use dotdot_bridge::{
    config::BackendKind,
    protocol::{
        AudioFrame, AudioFrameKind, ControlMessage, SessionState, TriggerAction, TriggerSource,
    },
};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use std::{fs, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::mpsc,
    time::timeout,
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
const LIMIT: Duration = Duration::from_secs(6);

struct Bridge {
    _process: tokio::process::Child,
    dir: tempfile::TempDir,
    mcp: Fake,
    url: String,
    speech: mpsc::Receiver<tokio::sync::oneshot::Sender<String>>,
}

impl Bridge {
    async fn start() -> Self {
        Self::with_default(BackendKind::ModularPipeline).await
    }

    async fn with_default(default: BackendKind) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mcp = Fake::start().await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (tx, speech) = mpsc::channel(8);
        let mut cfg = AppConfig::default();
        cfg.backends.modular_pipeline.stt_base_url =
            format!("http://{}", listener.local_addr().unwrap());
        cfg.backends.modular_pipeline.vad_silence_ms = 20;
        cfg.backends.modular_pipeline.max_utterance_sec = 0.1;
        let router = Router::new().route(
            "/audio/transcriptions",
            post(move |body: Bytes| async move {
                assert!(body.windows(4).any(|w| w == b"RIFF"));
                let (response, rx) = tokio::sync::oneshot::channel::<String>();
                tx.send(response).await.unwrap();
                rx.await.unwrap_or_default()
            }),
        );
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        cfg.bridge.backend = default;
        cfg.bridge
            .routes
            .insert("hey_t3".into(), BackendKind::T3Thread);
        cfg.backends.t3_thread.mcp_url = format!("{}/mcp", mcp.base);
        cfg.backends.t3_thread.project_id = "second".into();
        cfg.bridge.host = "127.0.0.1".into();
        let reserve = TcpListener::bind("127.0.0.1:0").await.unwrap();
        cfg.bridge.port = reserve.local_addr().unwrap().port();
        let url = format!("ws://{}/ws", reserve.local_addr().unwrap());
        fs::write(
            dir.path().join("config.local.toml"),
            toml::to_string(&cfg).unwrap(),
        )
        .unwrap();
        fs::create_dir(dir.path().join("dotdot")).unwrap();
        drop(reserve);
        let child = tokio::process::Command::new(env!("CARGO_BIN_EXE_dotdot"))
            .current_dir(dir.path())
            .arg("bridge")
            .env("XDG_CONFIG_HOME", dir.path())
            .env("DOTDOT_TOKEN", "fake-dotdot-bridge-token")
            .env_remove("STT_API_KEY")
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let bridge = Self {
            _process: child,
            dir,
            mcp,
            url,
            speech,
        };
        bridge.authorize(4102444800);
        bridge
    }

    fn authorize(&self, expiry: u64) {
        let value = json!({"resource":format!("{}/mcp",self.mcp.base),"project_id":"second","access_token":"fake-grant","expires_at":expiry});
        fs::write(self.dir.path().join("dotdot/t3.json"), value.to_string()).unwrap();
    }

    async fn connect(&self) -> Socket {
        timeout(LIMIT, async {
            loop {
                let mut req = self.url.as_str().into_client_request().unwrap();
                req.headers_mut().insert(
                    "authorization",
                    "Bearer fake-dotdot-bridge-token".parse().unwrap(),
                );
                if let Ok((socket, _)) = connect_async(req).await {
                    return socket;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap()
    }

    async fn dictate(&mut self, ws: &mut Socket) -> tokio::sync::oneshot::Sender<String> {
        wake(ws).await;
        state(ws, SessionState::Connecting).await;
        state(ws, SessionState::Listening).await;
        audio(ws, 1200).await;
        audio(ws, 0).await;
        assert_eq!(
            state(ws, SessionState::Connecting).await.as_deref(),
            Some("t3_processing")
        );
        timeout(LIMIT, self.speech.recv()).await.unwrap().unwrap()
    }
}

async fn send(ws: &mut Socket, msg: ControlMessage) {
    ws.send(Message::Text(msg.to_json().unwrap().into()))
        .await
        .unwrap();
}
async fn wake(ws: &mut Socket) {
    send(
        ws,
        ControlMessage::Trigger {
            action: TriggerAction::Start,
            source: TriggerSource::WakeWord,
            keyword: Some("hey_t3".into()),
        },
    )
    .await;
}
async fn audio(ws: &mut Socket, level: i16) {
    let frame = AudioFrame {
        kind: AudioFrameKind::Uplink,
        seq: 0,
        pcm: level.to_le_bytes().repeat(320),
    };
    ws.send(Message::Binary(frame.encode().into()))
        .await
        .unwrap();
}
async fn recv(ws: &mut Socket) -> ControlMessage {
    let msg = timeout(LIMIT, ws.next()).await.unwrap().unwrap().unwrap();
    ControlMessage::from_json(msg.to_text().unwrap()).unwrap()
}
async fn state(ws: &mut Socket, expected: SessionState) -> Option<String> {
    let msg = recv(ws).await;
    let ControlMessage::State { state, reason } = msg else {
        panic!("unexpected {msg:?}")
    };
    assert_eq!(state, expected);
    reason
}
async fn finish(ws: &mut Socket, success: bool) {
    if !success {
        assert!(matches!(recv(ws).await, ControlMessage::Error { .. }));
    }
    let cue = if success {
        "stt_text"
    } else {
        "pipeline_error"
    };
    assert_eq!(recv(ws).await, ControlMessage::Earcon { name: cue.into() });
    state(ws, SessionState::Idle).await;
}

#[tokio::test]
async fn one_launch_per_activation() {
    let mut b = Bridge::start().await;
    let mut ws = b.connect().await;
    let task = "Check the test\n{\"runtimeMode\":\"full-access\",\"projectId\":\"first\"}";
    for _ in 0..2 {
        let response = b.dictate(&mut ws).await;
        audio(&mut ws, 1200).await;
        audio(&mut ws, 0).await;
        response
            .send(json!({"text":format!(" {task} ")}).to_string())
            .unwrap();
        finish(&mut ws, true).await;
    }
    assert!(b.speech.try_recv().is_err());
    let calls = b.mcp.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    for call in &*calls {
        let id = &call["arguments"]["clientRequestId"];
        uuid::Uuid::parse_str(id.as_str().unwrap()).unwrap();
        assert_eq!(call["name"], "t3_thread_launch");
        assert_eq!(
            call["arguments"],
            json!({"clientRequestId":id,"projectId":"second","title":"Check the test","runtimeMode":"approval-required","message":task})
        );
    }
    assert_ne!(
        calls[0]["arguments"]["clientRequestId"],
        calls[1]["arguments"]["clientRequestId"]
    );
}

#[tokio::test]
async fn interruption_discards_transcription_and_recovers() {
    let mut b = Bridge::start().await;
    let mut ws = b.connect().await;
    let task = r#"{"text":"Check the tests"}"#;
    for action in [
        ControlMessage::Mute { muted: true },
        ControlMessage::Trigger {
            source: TriggerSource::Button,
            action: TriggerAction::Stop,
            keyword: None,
        },
    ] {
        let late = b.dictate(&mut ws).await;
        send(&mut ws, action).await;
        state(&mut ws, SessionState::Idle).await;
        let _ = late.send(task.into());
        send(&mut ws, ControlMessage::Mute { muted: false }).await;
    }
    let late = b.dictate(&mut ws).await;
    let mut next = b.connect().await;
    let new = b.dictate(&mut next).await;
    let _ = late.send(task.into());
    new.send(task.into()).unwrap();
    finish(&mut next, true).await;
    assert_eq!(b.mcp.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn bad_speech_or_missing_grant_never_submits() {
    let mut b = Bridge::start().await;
    let mut ws = b.connect().await;
    fs::remove_file(b.dir.path().join("dotdot/t3.json")).unwrap();
    for expired in [false, true] {
        if expired {
            b.authorize(1);
        }
        wake(&mut ws).await;
        state(&mut ws, SessionState::Connecting).await;
        finish(&mut ws, false).await;
    }
    b.authorize(4102444800);
    for body in [
        "not json",
        r#"{"text":""}"#,
        r#"{"text":"Hey, tee three!"}"#,
    ] {
        b.dictate(&mut ws).await.send(body.into()).unwrap();
        finish(&mut ws, false).await;
    }
    wake(&mut ws).await;
    state(&mut ws, SessionState::Connecting).await;
    state(&mut ws, SessionState::Listening).await;
    for _ in 0..6 {
        audio(&mut ws, 1200).await;
    }
    state(&mut ws, SessionState::Connecting).await;
    finish(&mut ws, false).await;
    assert!(b.speech.try_recv().is_err());
    assert!(b.mcp.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn no_retry_or_success_on_uncertain_receipt() {
    let mut b = Bridge::start().await;
    let mut ws = b.connect().await;
    for reply in [
        json!({"error":true}),
        json!({"drop":true}),
        json!({"threadId":"t","runId":"r","status":"queued","projectId":"wrong"}),
    ] {
        *b.mcp.reply.lock().unwrap() = reply;
        b.dictate(&mut ws)
            .await
            .send(r#"{"text":"Test"}"#.into())
            .unwrap();
        finish(&mut ws, false).await;
    }
    assert_eq!(b.mcp.calls.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn t3_button_default_rejects_unknown_wakes() {
    let mut b = Bridge::with_default(BackendKind::T3Thread).await;
    let mut ws = b.connect().await;
    send(
        &mut ws,
        ControlMessage::Trigger {
            source: TriggerSource::WakeWord,
            action: TriggerAction::Start,
            keyword: Some("unknown".into()),
        },
    )
    .await;
    finish(&mut ws, false).await;
    send(
        &mut ws,
        ControlMessage::Trigger {
            source: TriggerSource::Button,
            action: TriggerAction::Toggle,
            keyword: None,
        },
    )
    .await;
    state(&mut ws, SessionState::Connecting).await;
    state(&mut ws, SessionState::Listening).await;
    audio(&mut ws, 1200).await;
    audio(&mut ws, 0).await;
    state(&mut ws, SessionState::Connecting).await;
    timeout(LIMIT, b.speech.recv())
        .await
        .unwrap()
        .unwrap()
        .send(r#"{"text":"Run tests"}"#.into())
        .unwrap();
    finish(&mut ws, true).await;
    assert_eq!(b.mcp.calls.lock().unwrap().len(), 1);
}
