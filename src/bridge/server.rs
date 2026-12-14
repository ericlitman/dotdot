use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use subtle::ConstantTimeEq;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, mpsc};
use tokio_tungstenite::accept_hdr_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::backends::{BackendError, BackendEvent, VoiceBackend};
use crate::config::{AppConfig, BackendKind};
use crate::protocol::{
    AudioFormat, AudioFrame, AudioFrameKind, ControlMessage, PROTOCOL_VERSION, SessionState,
    TriggerAction, TriggerSource, compute_pcm16_rms,
};

const ACTIVITY_RMS_THRESHOLD: f64 = 150.0;
const CLIENT_OUTBOUND_CAPACITY: usize = 256;
const BACKEND_EVENT_CAPACITY: usize = 256;

/// Constant-time check of `Authorization: Bearer <token>`. Never logs token bytes.
pub fn verify_bearer_header(header_value: Option<&str>, expected_token: &str) -> bool {
    let Some(raw) = header_value else {
        return false;
    };
    let Some(provided) = raw.strip_prefix("Bearer ") else {
        return false;
    };
    let a = provided.as_bytes();
    let b = expected_token.as_bytes();
    if a.is_empty() || b.is_empty() {
        return false;
    }
    bool::from(a.ct_eq(b))
}

struct ActiveClient {
    id: u64,
    tx: mpsc::Sender<Message>,
}

struct CallTracking {
    call_id: Uuid,
    call_active: bool,
    active_backend: Option<BackendKind>,
    session_state: SessionState,
    call_started_at: Option<Instant>,
    last_activity_at: Instant,
}

struct SharedState {
    config: AppConfig,
    default_backend_kind: BackendKind,
    backends: HashMap<BackendKind, Arc<dyn VoiceBackend>>,
    /// Single-call mutex serializing start_call / stop_call transitions.
    call_mutex: Mutex<()>,
    tracking: Mutex<CallTracking>,
    active_client: Mutex<Option<ActiveClient>>,
    next_client_id: AtomicU64,
}

impl SharedState {
    fn audio_format(&self) -> AudioFormat {
        AudioFormat {
            encoding: "pcm_s16le".to_string(),
            sample_rate: self.config.pipewire.sample_rate,
            channels: self.config.pipewire.channels,
            frame_ms: self.config.pipewire.frame_ms,
        }
    }

    fn backend_for_kind(&self, kind: BackendKind) -> Arc<dyn VoiceBackend> {
        self.backends
            .get(&kind)
            .or_else(|| self.backends.get(&self.default_backend_kind))
            .or_else(|| self.backends.values().next())
            .expect("BridgeServer must have at least one backend")
            .clone()
    }

    fn default_backend_name(&self) -> &'static str {
        self.backend_for_kind(self.default_backend_kind).name()
    }

    async fn send_to_active_client(&self, msg: Message) {
        let tx = {
            let guard = self.active_client.lock().await;
            guard.as_ref().map(|c| c.tx.clone())
        };
        if let Some(tx) = tx
            && let Err(err) = tx.try_send(msg)
        {
            debug!(%err, "Dropping outbound frame to slow or closed satellite");
        }
    }

    async fn send_control_to_active(&self, msg: ControlMessage) {
        match msg.to_json() {
            Ok(json) => self.send_to_active_client(Message::Text(json.into())).await,
            Err(err) => warn!(%err, "Failed to serialize control message"),
        }
    }

    async fn is_current_client(&self, id: u64) -> bool {
        self.active_client
            .lock()
            .await
            .as_ref()
            .is_some_and(|c| c.id == id)
    }

    async fn sync_mute(&self, id: u64, muted: bool) -> bool {
        let _guard = self.call_mutex.lock().await;
        if !self.is_current_client(id).await {
            return false;
        }
        if muted {
            self.stop_task_locked("muted").await;
        }
        for backend in self.backends.values() {
            if let Err(err) = backend.set_muted(muted).await {
                warn!(%err, backend = backend.name(), "Failed to forward mute state");
            }
        }
        true
    }

    async fn touch_activity(&self) {
        let mut tracking = self.tracking.lock().await;
        tracking.last_activity_at = Instant::now();
    }

    async fn start_call_locked(&self, source: TriggerSource, keyword: Option<&str>) {
        let route = self.config.bridge.routed_backend(keyword);
        let target_kind = route.unwrap_or(self.default_backend_kind);
        let unknown_wake = source == TriggerSource::WakeWord && route.is_none();
        let stale_label = keyword
            .is_some_and(|k| crate::config::normalize_route_key(k) == "hey_t3")
            && route.is_none();
        if !self.backends.contains_key(&target_kind)
            || stale_label
            || (unknown_wake && target_kind == BackendKind::T3Thread)
        {
            if !self.tracking.lock().await.call_active {
                self.task_error("No matching assistant route. Check dotdot setup".into())
                    .await;
                self.send_idle("t3_error").await;
            }
            return;
        }
        let backend = self.backend_for_kind(target_kind);
        let call_id = Uuid::new_v4();

        {
            let mut tracking = self.tracking.lock().await;
            if tracking.call_active {
                debug!(
                    ?source,
                    keyword = keyword.unwrap_or(""),
                    "Call already active; ignoring start"
                );
                return;
            }
            tracking.call_id = call_id;
            tracking.active_backend = Some(target_kind);
            tracking.session_state = SessionState::Connecting;
            tracking.last_activity_at = Instant::now();
        }

        self.send_control_to_active(ControlMessage::State {
            state: SessionState::Connecting,
            reason: None,
        })
        .await;

        match backend.start_call_with_id(call_id).await {
            Ok(()) => {
                let mut tracking = self.tracking.lock().await;
                tracking.call_active = true;
                tracking.active_backend = Some(target_kind);
                tracking.call_started_at = Some(Instant::now());
                tracking.last_activity_at = Instant::now();
                if tracking.session_state == SessionState::Connecting {
                    tracking.session_state = SessionState::Listening;
                }
                drop(tracking);
                if target_kind == BackendKind::T3Thread {
                    self.send_control_to_active(ControlMessage::State {
                        state: SessionState::Listening,
                        reason: None,
                    })
                    .await;
                }
                info!(
                    ?source,
                    keyword = keyword.unwrap_or(""),
                    backend = backend.name(),
                    "Voice call started"
                );
            }
            Err(err) => {
                warn!(
                    %err,
                    ?source,
                    keyword = keyword.unwrap_or(""),
                    backend = backend.name(),
                    "Failed to start call"
                );
                let code = match &err {
                    BackendError::Auth(_) => "auth_required",
                    BackendError::Unavailable(_) => "backend_unavailable",
                    BackendError::Runtime(_) => "backend_error",
                };
                {
                    let mut tracking = self.tracking.lock().await;
                    tracking.call_active = false;
                    tracking.active_backend = None;
                    tracking.call_started_at = None;
                    tracking.session_state = SessionState::Idle;
                }
                if target_kind == BackendKind::T3Thread {
                    self.task_error(err.to_string()).await;
                    self.send_idle("t3_error").await;
                    return;
                }
                self.send_control_to_active(ControlMessage::Error {
                    code: code.to_string(),
                    message: err.to_string(),
                })
                .await;
                self.send_control_to_active(ControlMessage::State {
                    state: SessionState::Idle,
                    reason: Some("start_failed".to_string()),
                })
                .await;
            }
        }
    }

    async fn send_idle(&self, reason: &str) {
        self.send_control_to_active(ControlMessage::State {
            state: SessionState::Idle,
            reason: Some(reason.into()),
        })
        .await;
    }

    async fn task_error(&self, message: String) {
        warn!(%message, "Voice task failed");
        self.send_control_to_active(ControlMessage::Error {
            code: "t3_error".into(),
            message,
        })
        .await;
        self.send_control_to_active(ControlMessage::Earcon {
            name: "pipeline_error".into(),
        })
        .await;
    }

    async fn stop_task_locked(&self, reason: &str) {
        if self.tracking.lock().await.active_backend == Some(BackendKind::T3Thread) {
            self.stop_call_locked(reason.into()).await;
        }
    }

    async fn stop_call_locked(&self, reason: String) {
        let (was_active, active_kind) = {
            let tracking = self.tracking.lock().await;
            (
                tracking.call_active || tracking.session_state.is_active(),
                tracking.active_backend.unwrap_or(self.default_backend_kind),
            )
        };
        if !was_active {
            return;
        }
        let backend = self.backend_for_kind(active_kind);
        if let Err(err) = backend.stop_call(reason.clone()).await {
            warn!(%err, %reason, backend = backend.name(), "Error stopping call");
        }
        let mut tracking = self.tracking.lock().await;
        tracking.call_active = false;
        tracking.active_backend = None;
        tracking.call_started_at = None;
        tracking.session_state = SessionState::Idle;
        drop(tracking);
        if active_kind == BackendKind::T3Thread {
            self.send_idle(&reason).await;
        }
        info!(%reason, backend = backend.name(), "Voice call stopped");
    }

    async fn handle_trigger(
        &self,
        client_id: u64,
        action: TriggerAction,
        source: TriggerSource,
        keyword: Option<&str>,
    ) {
        let _guard = self.call_mutex.lock().await;
        if !self.is_current_client(client_id).await {
            return;
        }
        let is_active = {
            let tracking = self.tracking.lock().await;
            tracking.call_active
        };
        let source_label = format!("{source:?}").to_ascii_lowercase();
        match action {
            TriggerAction::Start => {
                self.start_call_locked(source, keyword).await;
            }
            TriggerAction::Stop => {
                self.stop_call_locked(format!("trigger_stop:{source_label}"))
                    .await;
            }
            TriggerAction::Toggle => {
                if is_active {
                    self.stop_call_locked(format!("trigger_toggle:{source_label}"))
                        .await;
                } else {
                    self.start_call_locked(source, keyword).await;
                }
            }
        }
    }
}

pub struct BridgeServer {
    config: AppConfig,
    token: String,
    backends: HashMap<BackendKind, Arc<dyn VoiceBackend>>,
}

impl BridgeServer {
    pub fn new(config: AppConfig, token: String, backend: Arc<dyn VoiceBackend>) -> Self {
        let mut backends = HashMap::new();
        backends.insert(config.bridge.backend, backend);
        Self {
            config,
            token,
            backends,
        }
    }

    pub fn new_routed(
        config: AppConfig,
        token: String,
        backends: HashMap<BackendKind, Arc<dyn VoiceBackend>>,
    ) -> Self {
        Self {
            config,
            token,
            backends,
        }
    }

    pub async fn bind(&self) -> Result<TcpListener> {
        let addr = format!("{}:{}", self.config.bridge.host, self.config.bridge.port);
        TcpListener::bind(&addr)
            .await
            .with_context(|| format!("failed to bind bridge listener on {addr}"))
    }

    pub async fn run(self) -> Result<()> {
        let listener = self.bind().await?;
        let shutdown = async {
            let ctrl_c = tokio::signal::ctrl_c();
            #[cfg(unix)]
            {
                let mut sigterm =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                        .expect("install SIGTERM handler");
                tokio::select! {
                    _ = ctrl_c => info!("Received SIGINT; stopping bridge"),
                    _ = sigterm.recv() => info!("Received SIGTERM; stopping bridge"),
                }
            }
            #[cfg(not(unix))]
            {
                let _ = ctrl_c.await;
                info!("Received shutdown signal; stopping bridge");
            }
        };
        self.run_with_listener(listener, shutdown).await
    }

    pub async fn run_with_listener(
        self,
        listener: TcpListener,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<()> {
        let local_addr = listener.local_addr()?;
        let (tagged_tx, mut tagged_rx) =
            mpsc::channel::<(BackendKind, BackendEvent)>(BACKEND_EVENT_CAPACITY);
        let mut forward_tasks = Vec::new();

        let mut started_names = Vec::new();
        for (&kind, backend) in &self.backends {
            let (tx, mut rx) = mpsc::channel::<BackendEvent>(BACKEND_EVENT_CAPACITY);
            backend
                .start(tx)
                .await
                .with_context(|| format!("failed to start voice backend `{}`", backend.name()))?;
            started_names.push(backend.name());
            let tagged_tx_clone = tagged_tx.clone();
            forward_tasks.push(tokio::spawn(async move {
                while let Some(ev) = rx.recv().await {
                    if tagged_tx_clone.send((kind, ev)).await.is_err() {
                        break;
                    }
                }
            }));
        }
        drop(tagged_tx);
        started_names.sort_unstable();

        info!(
            addr = %local_addr,
            default_backend = self.config.bridge.backend.as_str(),
            backends = ?started_names,
            routes = ?self.config.bridge.routes,
            "dotdot bridge listening for satellite WebSocket connections"
        );

        let default_backend_kind = self.config.bridge.backend;
        let shared = Arc::new(SharedState {
            config: self.config.clone(),
            default_backend_kind,
            backends: self.backends.clone(),
            call_mutex: Mutex::new(()),
            tracking: Mutex::new(CallTracking {
                call_id: Uuid::nil(),
                call_active: false,
                active_backend: None,
                session_state: SessionState::Idle,
                call_started_at: None,
                last_activity_at: Instant::now(),
            }),
            active_client: Mutex::new(None),
            next_client_id: AtomicU64::new(1),
        });

        // Backend event router -> active satellite client.
        let event_shared = Arc::clone(&shared);
        let event_task = tokio::spawn(async move {
            let mut downlink_seq: u32 = 0;
            while let Some((origin_kind, ev)) = tagged_rx.recv().await {
                match ev {
                    BackendEvent::TaskProcessing(call_id)
                    | BackendEvent::TaskFinished { call_id, .. } => {
                        let _guard = event_shared.call_mutex.lock().await;
                        let mut tracking = event_shared.tracking.lock().await;
                        if tracking.active_backend != Some(BackendKind::T3Thread)
                            || tracking.call_id != call_id
                        {
                            continue;
                        }
                        if let BackendEvent::TaskFinished { result, .. } = ev {
                            drop(tracking);
                            let reason = match result {
                                Ok(()) => {
                                    event_shared
                                        .send_control_to_active(ControlMessage::Earcon {
                                            name: "stt_text".into(),
                                        })
                                        .await;
                                    "t3_accepted"
                                }
                                Err(message) => {
                                    event_shared.task_error(message).await;
                                    "t3_error"
                                }
                            };
                            event_shared.stop_call_locked(reason.into()).await;
                        } else {
                            tracking.session_state = SessionState::Connecting;
                            drop(tracking);
                            event_shared
                                .send_control_to_active(ControlMessage::State {
                                    state: SessionState::Connecting,
                                    reason: Some("t3_processing".into()),
                                })
                                .await;
                        }
                    }
                    BackendEvent::DownlinkPcm(pcm) => {
                        let is_origin_active = {
                            let tracking = event_shared.tracking.lock().await;
                            tracking.active_backend == Some(origin_kind)
                        };
                        if !is_origin_active {
                            continue;
                        }
                        if compute_pcm16_rms(&pcm) >= ACTIVITY_RMS_THRESHOLD {
                            event_shared.touch_activity().await;
                        }
                        let frame = AudioFrame {
                            kind: AudioFrameKind::Downlink,
                            seq: downlink_seq,
                            pcm,
                        };
                        downlink_seq = downlink_seq.wrapping_add(1);
                        event_shared
                            .send_to_active_client(Message::Binary(frame.encode().into()))
                            .await;
                    }
                    BackendEvent::State { state, reason } => {
                        let should_forward = {
                            let mut tracking = event_shared.tracking.lock().await;
                            let matches_active = tracking.active_backend == Some(origin_kind)
                                || (state == SessionState::Idle
                                    && tracking.active_backend.is_none());
                            if matches_active {
                                tracking.session_state = state;
                                if state == SessionState::Idle {
                                    tracking.call_active = false;
                                    tracking.active_backend = None;
                                    tracking.call_started_at = None;
                                } else if state == SessionState::Speaking {
                                    tracking.last_activity_at = Instant::now();
                                }
                            }
                            matches_active
                        };
                        if should_forward {
                            event_shared
                                .send_control_to_active(ControlMessage::State { state, reason })
                                .await;
                        }
                    }
                    BackendEvent::Earcon(name) => {
                        event_shared
                            .send_control_to_active(ControlMessage::Earcon { name })
                            .await;
                    }
                    BackendEvent::Error { code, message } => {
                        event_shared
                            .send_control_to_active(ControlMessage::Error { code, message })
                            .await;
                    }
                }
            }
        });

        // Idle silence and hard max call duration watchdog.
        let watchdog_shared = Arc::clone(&shared);
        let idle_timeout = Duration::from_secs(self.config.bridge.idle_timeout_sec);
        let max_call_duration = Duration::from_secs(self.config.bridge.max_call_duration_sec);
        let watchdog_task = tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(1));
            loop {
                tick.tick().await;
                let _guard = watchdog_shared.call_mutex.lock().await;
                let stop_reason = {
                    let tracking = watchdog_shared.tracking.lock().await;
                    if tracking.call_active {
                        if let Some(started) = tracking.call_started_at
                            && started.elapsed() >= max_call_duration
                        {
                            Some("max_call_duration".to_string())
                        } else if tracking.last_activity_at.elapsed() >= idle_timeout {
                            Some("idle_timeout".to_string())
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                };
                if let Some(reason) = stop_reason {
                    warn!(%reason, "Watchdog ending active call");
                    watchdog_shared.stop_call_locked(reason).await;
                }
            }
        });

        let expected_token = Arc::new(self.token);
        tokio::pin!(shutdown);

        loop {
            tokio::select! {
                _ = &mut shutdown => {
                    break;
                }
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, peer_addr)) => {
                            let conn_shared = Arc::clone(&shared);
                            let token = Arc::clone(&expected_token);
                            tokio::spawn(async move {
                                handle_connection(stream, peer_addr, token, conn_shared).await;
                            });
                        }
                        Err(err) => {
                            warn!(%err, "TCP accept error");
                        }
                    }
                }
            }
        }

        watchdog_task.abort();
        let _guard = shared.call_mutex.lock().await;
        shared.stop_call_locked("bridge_shutdown".to_string()).await;
        shared.active_client.lock().await.take();
        for backend in self.backends.values() {
            backend.shutdown().await;
        }
        for handle in forward_tasks {
            handle.abort();
        }
        event_task.abort();
        Ok(())
    }
}

async fn handle_connection(
    stream: TcpStream,
    peer_addr: SocketAddr,
    expected_token: Arc<String>,
    shared: Arc<SharedState>,
) {
    let ws_stream = match accept_hdr_async(stream, |req: &Request, resp: Response| {
        let auth = req
            .headers()
            .get(http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok());
        if !verify_bearer_header(auth, &expected_token) {
            warn!(%peer_addr, "Rejected WebSocket connection with missing or invalid Bearer token");
            let err_resp: ErrorResponse = http::Response::builder()
                .status(http::StatusCode::UNAUTHORIZED)
                .body(Some("unauthorized".to_string()))
                .expect("valid 401 response");
            return Err(err_resp);
        }
        Ok(resp)
    })
    .await
    {
        Ok(ws) => ws,
        Err(err) => {
            debug!(%peer_addr, %err, "WebSocket handshake failed");
            return;
        }
    };

    let client_id = shared.next_client_id.fetch_add(1, Ordering::Relaxed);
    info!(%peer_addr, client_id, "Authenticated satellite WebSocket connected");

    let (mut ws_sink, mut ws_read) = ws_stream.split();
    let (out_tx, mut out_rx) = mpsc::channel::<Message>(CLIENT_OUTBOUND_CAPACITY);

    // Register as the single active satellite session (superseding any stale previous session).
    {
        let _guard = shared.call_mutex.lock().await;
        shared.stop_task_locked("satellite_replaced").await;
        let mut active = shared.active_client.lock().await;
        if let Some(prev) = active.replace(ActiveClient {
            id: client_id,
            tx: out_tx.clone(),
        }) {
            info!(
                previous_client_id = prev.id,
                client_id, "Replaced previous active satellite session"
            );
        }
    }

    let writer_task = tokio::spawn(async move {
        while let Some(msg) = out_rx.recv().await {
            if ws_sink.send(msg).await.is_err() {
                break;
            }
        }
        let _ = ws_sink.close().await;
    });

    while let Some(incoming) = ws_read.next().await {
        // Exit immediately if a newer satellite superseded this session.
        if !shared.is_current_client(client_id).await {
            break;
        }

        match incoming {
            Ok(Message::Text(raw)) => match ControlMessage::from_json(&raw) {
                Ok(ControlMessage::Hello {
                    protocol_version,
                    device_id,
                    muted,
                    ..
                }) => {
                    info!(
                        %peer_addr,
                        client_id,
                        %device_id,
                        protocol_version,
                        muted,
                        "Satellite Hello received"
                    );
                    if !shared.sync_mute(client_id, muted).await {
                        break;
                    }
                    let session_state = shared.tracking.lock().await.session_state;
                    let welcome = ControlMessage::Welcome {
                        protocol_version: PROTOCOL_VERSION,
                        backend: shared.default_backend_name().to_string(),
                        session_state,
                        audio_format: shared.audio_format(),
                    };
                    if let Ok(json) = welcome.to_json() {
                        let _ = out_tx.send(Message::Text(json.into())).await;
                    }
                }
                Ok(ControlMessage::Trigger {
                    action,
                    source,
                    keyword,
                }) => {
                    let shared_clone = Arc::clone(&shared);
                    let task = shared
                        .config
                        .bridge
                        .resolve_backend_for_keyword(keyword.as_deref())
                        == BackendKind::T3Thread
                        || shared.tracking.lock().await.active_backend
                            == Some(BackendKind::T3Thread);
                    let trigger = async move {
                        shared_clone
                            .handle_trigger(client_id, action, source, keyword.as_deref())
                            .await;
                    };
                    // T3 starts locally. Keep its start, audio and stop frames in wire order.
                    if task {
                        trigger.await;
                    } else {
                        tokio::spawn(trigger);
                    }
                }
                Ok(ControlMessage::Mute { muted }) => {
                    debug!(client_id, muted, "Forwarding mute update to backends");
                    if !shared.sync_mute(client_id, muted).await {
                        break;
                    }
                }
                Ok(ControlMessage::Ping { ts }) => {
                    if let Ok(json) = (ControlMessage::Pong { ts }).to_json() {
                        let _ = out_tx.send(Message::Text(json.into())).await;
                    }
                }
                Ok(other) => {
                    debug!(
                        client_id,
                        ?other,
                        "Ignoring unexpected client control message"
                    );
                }
                Err(err) => {
                    warn!(client_id, %err, "Invalid JSON control frame from satellite");
                    if let Ok(json) = (ControlMessage::Error {
                        code: "invalid_message".to_string(),
                        message: err.to_string(),
                    })
                    .to_json()
                    {
                        let _ = out_tx.send(Message::Text(json.into())).await;
                    }
                }
            },
            Ok(Message::Binary(bytes)) => match AudioFrame::decode(&bytes) {
                Ok(frame) if frame.kind == AudioFrameKind::Uplink => {
                    if compute_pcm16_rms(&frame.pcm) >= ACTIVITY_RMS_THRESHOLD {
                        shared.touch_activity().await;
                    }
                    let active_kind = {
                        let tracking = shared.tracking.lock().await;
                        tracking.active_backend
                    };
                    if let Some(kind) = active_kind {
                        let _guard = if kind == BackendKind::T3Thread {
                            let guard = shared.call_mutex.lock().await;
                            if !shared.is_current_client(client_id).await {
                                break;
                            }
                            Some(guard)
                        } else {
                            None
                        };
                        let backend = shared.backend_for_kind(kind);
                        if let Err(err) = backend.send_uplink_pcm(frame.pcm).await {
                            debug!(
                                client_id,
                                backend = backend.name(),
                                %err,
                                "Failed forwarding uplink PCM to backend"
                            );
                        }
                    }
                }
                Ok(frame) => {
                    debug!(client_id, kind = ?frame.kind, "Ignoring non-uplink binary audio frame");
                }
                Err(err) => {
                    warn!(client_id, %err, "Malformed binary audio frame");
                }
            },
            Ok(Message::Ping(payload)) => {
                let _ = out_tx.send(Message::Pong(payload)).await;
            }
            Ok(Message::Close(_)) => {
                info!(%peer_addr, client_id, "Satellite sent WebSocket close");
                break;
            }
            Ok(_) => {}
            Err(err) => {
                debug!(%peer_addr, client_id, %err, "WebSocket read error");
                break;
            }
        }
    }

    writer_task.abort();

    // Only clear active session and stop active call if we were NOT superseded by a newer client.
    let _guard = shared.call_mutex.lock().await;
    let was_active_client = {
        let mut active = shared.active_client.lock().await;
        if active.as_ref().is_some_and(|c| c.id == client_id) {
            active.take();
            true
        } else {
            false
        }
    };
    if was_active_client {
        info!(%peer_addr, client_id, "Active satellite disconnected");
        shared
            .stop_call_locked("satellite_disconnected".to_string())
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
    use tokio::sync::oneshot;
    use tokio_tungstenite::connect_async;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;

    use crate::backends::BoxFuture;
    use crate::protocol::TriggerSource;

    struct FakeBackend {
        events: Mutex<Option<mpsc::Sender<BackendEvent>>>,
        call_active: AtomicBool,
        muted: AtomicBool,
    }

    impl FakeBackend {
        fn new() -> Self {
            Self {
                events: Mutex::new(None),
                call_active: AtomicBool::new(false),
                muted: AtomicBool::new(false),
            }
        }
    }

    impl VoiceBackend for FakeBackend {
        fn name(&self) -> &'static str {
            "fake-backend"
        }

        fn start(
            &self,
            events: mpsc::Sender<BackendEvent>,
        ) -> BoxFuture<'_, Result<(), BackendError>> {
            Box::pin(async move {
                *self.events.lock().await = Some(events);
                Ok(())
            })
        }

        fn start_call(&self) -> BoxFuture<'_, Result<(), BackendError>> {
            Box::pin(async move {
                self.call_active.store(true, AtomicOrdering::SeqCst);
                if let Some(tx) = self.events.lock().await.as_ref() {
                    let _ = tx
                        .send(BackendEvent::State {
                            state: SessionState::Listening,
                            reason: None,
                        })
                        .await;
                }
                Ok(())
            })
        }

        fn stop_call(&self, reason: String) -> BoxFuture<'_, Result<(), BackendError>> {
            Box::pin(async move {
                self.call_active.store(false, AtomicOrdering::SeqCst);
                if let Some(tx) = self.events.lock().await.as_ref() {
                    let _ = tx
                        .send(BackendEvent::State {
                            state: SessionState::Idle,
                            reason: Some(reason),
                        })
                        .await;
                }
                Ok(())
            })
        }

        fn send_uplink_pcm(&self, pcm: Vec<u8>) -> BoxFuture<'_, Result<(), BackendError>> {
            Box::pin(async move {
                if self.call_active.load(AtomicOrdering::SeqCst)
                    && !self.muted.load(AtomicOrdering::SeqCst)
                    && let Some(tx) = self.events.lock().await.as_ref()
                {
                    let _ = tx.send(BackendEvent::DownlinkPcm(pcm)).await;
                }
                Ok(())
            })
        }

        fn set_muted(&self, muted: bool) -> BoxFuture<'_, Result<(), BackendError>> {
            Box::pin(async move {
                self.muted.store(muted, AtomicOrdering::SeqCst);
                Ok(())
            })
        }

        fn shutdown(&self) -> BoxFuture<'_, ()> {
            Box::pin(async move {
                self.call_active.store(false, AtomicOrdering::SeqCst);
            })
        }
    }

    #[test]
    fn bearer_verification_handles_valid_and_invalid_tokens() {
        assert!(verify_bearer_header(
            Some("Bearer super-secret"),
            "super-secret"
        ));
        assert!(!verify_bearer_header(Some("Bearer wrong"), "super-secret"));
        assert!(!verify_bearer_header(
            Some("Basic super-secret"),
            "super-secret"
        ));
        assert!(!verify_bearer_header(None, "super-secret"));
        assert!(!verify_bearer_header(Some("Bearer "), ""));
    }

    #[tokio::test]
    async fn bridge_server_auth_handshake_trigger_and_audio_roundtrip() {
        let mut cfg = AppConfig::default();
        cfg.bridge.host = "127.0.0.1".to_string();
        cfg.bridge.port = 0;

        let token = "test-secret-token-12345".to_string();
        let backend = Arc::new(FakeBackend::new());
        let server = BridgeServer::new(
            cfg,
            token.clone(),
            Arc::clone(&backend) as Arc<dyn VoiceBackend>,
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let url = format!("ws://{addr}/ws");

        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let server_task = tokio::spawn(async move {
            server
                .run_with_listener(listener, async {
                    let _ = shutdown_rx.await;
                })
                .await
                .unwrap();
        });

        // 1. Missing Authorization header -> HTTP 401.
        let unauth_err = connect_async(&url)
            .await
            .expect_err("missing auth must fail");
        match unauth_err {
            tokio_tungstenite::tungstenite::Error::Http(resp) => {
                assert_eq!(resp.status(), http::StatusCode::UNAUTHORIZED);
            }
            other => panic!("expected HTTP 401 error, got {other:?}"),
        }

        // 2. Wrong Bearer token -> HTTP 401.
        let mut bad_req = url.as_str().into_client_request().unwrap();
        bad_req.headers_mut().insert(
            http::header::AUTHORIZATION,
            http::HeaderValue::from_static("Bearer wrong-token"),
        );
        let bad_err = connect_async(bad_req)
            .await
            .expect_err("wrong auth must fail");
        match bad_err {
            tokio_tungstenite::tungstenite::Error::Http(resp) => {
                assert_eq!(resp.status(), http::StatusCode::UNAUTHORIZED);
            }
            other => panic!("expected HTTP 401 error, got {other:?}"),
        }

        // 3. Valid Bearer token handshake.
        let mut req = url.as_str().into_client_request().unwrap();
        req.headers_mut().insert(
            http::header::AUTHORIZATION,
            http::HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
        );
        let (mut ws, _) = connect_async(req).await.expect("valid token must connect");

        let hello = ControlMessage::Hello {
            protocol_version: PROTOCOL_VERSION,
            device_id: "echo-test".to_string(),
            muted: false,
            audio_format: AudioFormat::default(),
        };
        ws.send(Message::Text(hello.to_json().unwrap().into()))
            .await
            .unwrap();

        let welcome_raw = match ws.next().await.unwrap().unwrap() {
            Message::Text(t) => t,
            other => panic!("expected Welcome text frame, got {other:?}"),
        };
        match ControlMessage::from_json(&welcome_raw).unwrap() {
            ControlMessage::Welcome {
                protocol_version,
                backend: bname,
                session_state,
                ..
            } => {
                assert_eq!(protocol_version, PROTOCOL_VERSION);
                assert_eq!(bname, "fake-backend");
                assert_eq!(session_state, SessionState::Idle);
            }
            other => panic!("expected Welcome, got {other:?}"),
        }

        // 4. Ping -> Pong.
        ws.send(Message::Text(
            ControlMessage::Ping { ts: 42.5 }.to_json().unwrap().into(),
        ))
        .await
        .unwrap();
        let pong_raw = match ws.next().await.unwrap().unwrap() {
            Message::Text(t) => t,
            other => panic!("expected Pong text frame, got {other:?}"),
        };
        assert_eq!(
            ControlMessage::from_json(&pong_raw).unwrap(),
            ControlMessage::Pong { ts: 42.5 }
        );

        // 5. Trigger Start -> Connecting + Listening.
        ws.send(Message::Text(
            ControlMessage::Trigger {
                action: TriggerAction::Start,
                source: TriggerSource::Button,
                keyword: None,
            }
            .to_json()
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();

        let mut saw_listening = false;
        for _ in 0..4 {
            let msg = tokio::time::timeout(Duration::from_secs(2), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            if let Message::Text(t) = msg
                && let Ok(ControlMessage::State { state, .. }) = ControlMessage::from_json(&t)
                && state == SessionState::Listening
            {
                saw_listening = true;
                break;
            }
        }
        assert!(
            saw_listening,
            "expected Listening state after Trigger Start"
        );

        // 6. Binary uplink PCM -> echoed back as Downlink PCM frame.
        let payload = vec![0x11u8, 0x22, 0x33, 0x44, 0x55, 0x66];
        let uplink = AudioFrame {
            kind: AudioFrameKind::Uplink,
            seq: 7,
            pcm: payload.clone(),
        };
        ws.send(Message::Binary(uplink.encode().into()))
            .await
            .unwrap();

        let downlink_bytes = match tokio::time::timeout(Duration::from_secs(2), ws.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            Message::Binary(b) => b,
            other => panic!("expected binary downlink PCM, got {other:?}"),
        };
        let decoded = AudioFrame::decode(&downlink_bytes).unwrap();
        assert_eq!(decoded.kind, AudioFrameKind::Downlink);
        assert_eq!(decoded.pcm, payload);

        // 7. Trigger Stop -> Idle.
        ws.send(Message::Text(
            ControlMessage::Trigger {
                action: TriggerAction::Stop,
                source: TriggerSource::Button,
                keyword: None,
            }
            .to_json()
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();

        let stop_msg = tokio::time::timeout(Duration::from_secs(2), ws.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        match stop_msg {
            Message::Text(t) => match ControlMessage::from_json(&t).unwrap() {
                ControlMessage::State { state, .. } => assert_eq!(state, SessionState::Idle),
                other => panic!("expected Idle state, got {other:?}"),
            },
            other => panic!("expected text State frame, got {other:?}"),
        }

        let _ = ws.close(None).await;
        let _ = shutdown_tx.send(());
        server_task.await.unwrap();
    }

    #[tokio::test]
    async fn bridge_routes_triggers_by_wake_word_keyword() {
        let mut cfg = AppConfig::default();
        cfg.bridge.host = "127.0.0.1".to_string();
        cfg.bridge.port = 0;
        cfg.bridge.backend = BackendKind::ChatgptDotCall;
        cfg.bridge
            .routes
            .insert("hey_dot".to_string(), BackendKind::ChatgptDotCall);
        cfg.bridge
            .routes
            .insert("hey_muse".to_string(), BackendKind::MuseGadgetCall);

        // A configured but missing backend must not fall back to the button default.
        cfg.bridge
            .routes
            .insert("custom_task".into(), BackendKind::T3Thread);
        let dot_backend = Arc::new(FakeBackend::new());
        let muse_backend = Arc::new(FakeBackend::new());
        let mut backends: HashMap<BackendKind, Arc<dyn VoiceBackend>> = HashMap::new();
        backends.insert(BackendKind::ChatgptDotCall, dot_backend.clone());
        backends.insert(BackendKind::MuseGadgetCall, muse_backend.clone());

        let token = "route-test-token".to_string();
        let server = BridgeServer::new_routed(cfg, token.clone(), backends);
        let listener = server.bind().await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let server_task = tokio::spawn(async move {
            server
                .run_with_listener(listener, async move {
                    let _ = shutdown_rx.await;
                })
                .await
                .unwrap();
        });

        let mut req = format!("ws://{addr}/ws").into_client_request().unwrap();
        req.headers_mut().insert(
            http::header::AUTHORIZATION,
            http::HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
        );
        let (mut ws, _) = connect_async(req).await.unwrap();

        for label in ["custom_task", "hey_t3"] {
            let trigger = ControlMessage::Trigger {
                action: TriggerAction::Start,
                source: TriggerSource::WakeWord,
                keyword: Some(label.into()),
            };
            ws.send(Message::Text(trigger.to_json().unwrap().into()))
                .await
                .unwrap();
            for _ in 0..3 {
                let msg = tokio::time::timeout(Duration::from_secs(2), ws.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                let event = ControlMessage::from_json(msg.to_text().unwrap()).unwrap();
                assert!(matches!(
                    event,
                    ControlMessage::Error { .. }
                        | ControlMessage::Earcon { .. }
                        | ControlMessage::State {
                            state: SessionState::Idle,
                            ..
                        }
                ));
            }
            assert!(!dot_backend.call_active.load(AtomicOrdering::SeqCst));
            assert!(!muse_backend.call_active.load(AtomicOrdering::SeqCst));
        }
        // Trigger with keyword "hey_muse" -> activates Muse backend only.
        ws.send(Message::Text(
            ControlMessage::Trigger {
                action: TriggerAction::Start,
                source: TriggerSource::WakeWord,
                keyword: Some("hey_muse".to_string()),
            }
            .to_json()
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();

        for _ in 0..4 {
            let msg = tokio::time::timeout(Duration::from_secs(2), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            if let Message::Text(t) = msg
                && let Ok(ControlMessage::State { state, .. }) = ControlMessage::from_json(&t)
                && state == SessionState::Listening
            {
                break;
            }
        }
        assert!(muse_backend.call_active.load(AtomicOrdering::SeqCst));
        assert!(!dot_backend.call_active.load(AtomicOrdering::SeqCst));

        // Action button Toggle stops the active Muse call.
        ws.send(Message::Text(
            ControlMessage::Trigger {
                action: TriggerAction::Toggle,
                source: TriggerSource::Button,
                keyword: None,
            }
            .to_json()
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();
        let _ = tokio::time::timeout(Duration::from_secs(2), ws.next())
            .await
            .unwrap();
        assert!(!muse_backend.call_active.load(AtomicOrdering::SeqCst));

        let _ = ws.close(None).await;
        let _ = shutdown_tx.send(());
        server_task.await.unwrap();
    }
}
