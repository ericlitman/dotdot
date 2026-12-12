use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use subtle::ConstantTimeEq;
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Notify, mpsc, oneshot, watch};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};

use crate::backends::{BackendError, BackendEvent, BoxFuture, VoiceBackend};
use crate::config::{AppConfig, BackendKind, BridgeConfig};
use crate::protocol::{
    AudioFormat, AudioFrame, AudioFrameKind, ControlMessage, DEFAULT_SAMPLE_RATE, PROTOCOL_VERSION,
    SessionState, TriggerAction, TriggerSource, compute_pcm16_rms,
};

const DOWNLINK_RMS_THRESHOLD: f64 = 150.0;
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

#[derive(Debug, Error)]
pub(crate) enum ProactiveCallError {
    #[error("device `{0}` is not connected")]
    DeviceOffline(String),
    #[error("device `{0}` is muted")]
    DeviceMuted(String),
    #[error("device `{0}` does not allow server-initiated calls")]
    OptedOut(String),
    #[error("device `{device_id}` rejected the call: {reason}")]
    Rejected { device_id: String, reason: String },
    #[error("Muse voice calls do not support an opening prompt")]
    UnsupportedPrompt,
    #[error("another call is active")]
    Busy,
    #[error(transparent)]
    Backend(#[from] BackendError),
}

impl ProactiveCallError {
    pub(crate) fn code(&self) -> &'static str {
        match self {
            Self::DeviceOffline(_) => "device_offline",
            Self::DeviceMuted(_) => "device_muted",
            Self::OptedOut(_) => "device_opted_out",
            Self::Rejected { .. } => "device_rejected",
            Self::Busy => "bridge_busy",
            Self::UnsupportedPrompt => "unsupported_prompt",
            Self::Backend(err) => backend_error_code(err),
        }
    }
}

fn trigger_source_label(source: TriggerSource) -> &'static str {
    match source {
        TriggerSource::Button => "button",
        TriggerSource::WakeWord => "wakeword",
    }
}

fn backend_error_code(err: &BackendError) -> &'static str {
    match err {
        BackendError::Auth(_) => "auth_required",
        BackendError::Unavailable(_) => "backend_unavailable",
        BackendError::Runtime(_) => "backend_error",
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct DeviceStatus {
    pub device_id: String,
    pub online: bool,
    pub muted: bool,
    pub allow_server_initiated_calls: bool,
    pub in_call: bool,
}

type ProactiveAck = Result<(), String>;

struct ConnectedDevice {
    conn_id: u64,
    tx: mpsc::Sender<Message>,
    close: Arc<Notify>,
    muted: bool,
    allow_server_initiated_calls: bool,
    pending_ack: Option<(u64, oneshot::Sender<ProactiveAck>)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CallOrigin {
    Local,
    Proactive,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CallPhase {
    Starting,
    WaitingForSpeechStart { deadline: Instant },
    SpeakingOpening,
    WaitingForUserReply { deadline: Instant },
    Live,
    Stopping,
}

#[derive(Debug)]
struct ActiveCall {
    call_id: u64,
    device_id: String,
    conn_id: u64,
    backend: BackendKind,
    origin: CallOrigin,
    phase: CallPhase,
    started_at: Instant,
    last_activity_at: Instant,
    mic_activity_samples: u128,
    stop_audio: watch::Sender<()>,
}

impl ActiveCall {
    fn new(
        call_id: u64,
        device_id: String,
        conn_id: u64,
        backend: BackendKind,
        origin: CallOrigin,
        now: Instant,
    ) -> Self {
        Self {
            call_id,
            device_id,
            conn_id,
            backend,
            origin,
            phase: CallPhase::Starting,
            started_at: now,
            last_activity_at: now,
            mic_activity_samples: 0,
            stop_audio: watch::channel(()).0,
        }
    }

    fn on_started(&mut self, now: Instant, cfg: &BridgeConfig) {
        self.started_at = now;
        self.last_activity_at = now;
        if self.phase == CallPhase::Starting {
            self.phase = match self.origin {
                CallOrigin::Local => CallPhase::Live,
                CallOrigin::Proactive => CallPhase::WaitingForSpeechStart {
                    deadline: now + reply_timeout(cfg),
                },
            };
        }
    }

    fn on_backend_state(&mut self, state: SessionState, now: Instant, cfg: &BridgeConfig) {
        if state == SessionState::Speaking {
            self.last_activity_at = now;
        }
        self.phase = match (self.phase, state) {
            (CallPhase::Starting, SessionState::Speaking)
                if self.origin == CallOrigin::Proactive =>
            {
                CallPhase::SpeakingOpening
            }
            (
                CallPhase::WaitingForSpeechStart { .. } | CallPhase::WaitingForUserReply { .. },
                SessionState::Speaking,
            ) => CallPhase::SpeakingOpening,
            (CallPhase::SpeakingOpening, SessionState::Listening) => {
                CallPhase::WaitingForUserReply {
                    deadline: now + reply_timeout(cfg),
                }
            }
            (phase, _) => phase,
        };
    }

    fn on_owner_audio(&mut self, now: Instant, active_samples: usize, cfg: &BridgeConfig) {
        if active_samples == 0 {
            self.mic_activity_samples = 0;
            return;
        }
        self.mic_activity_samples = self
            .mic_activity_samples
            .saturating_add(active_samples as u128);
        let min_samples =
            u128::from(cfg.mic_activity_min_ms) * u128::from(DEFAULT_SAMPLE_RATE) / 1000;
        if self.mic_activity_samples >= min_samples {
            self.last_activity_at = now;
            self.phase = CallPhase::Live;
        }
    }

    fn tick(&mut self, now: Instant, cfg: &BridgeConfig) -> Option<&'static str> {
        match self.phase {
            CallPhase::Starting | CallPhase::Stopping => None,
            _ if now.saturating_duration_since(self.started_at)
                >= Duration::from_secs(cfg.max_call_duration_sec) =>
            {
                Some("max_call_duration")
            }
            CallPhase::WaitingForSpeechStart { deadline } if now >= deadline => {
                self.phase = CallPhase::WaitingForUserReply {
                    deadline: now + reply_timeout(cfg),
                };
                None
            }
            CallPhase::WaitingForUserReply { deadline } if now >= deadline => {
                Some("proactive_no_reply")
            }
            CallPhase::SpeakingOpening | CallPhase::Live
                if now.saturating_duration_since(self.last_activity_at)
                    >= Duration::from_secs(cfg.idle_timeout_sec) =>
            {
                Some("idle_timeout")
            }
            _ => None,
        }
    }
}

fn reply_timeout(cfg: &BridgeConfig) -> Duration {
    Duration::from_secs(cfg.proactive_reply_timeout_sec)
}

pub(crate) struct Bridge {
    config: AppConfig,
    token: String,
    backends: HashMap<BackendKind, Arc<dyn VoiceBackend>>,
    events: HashMap<BackendKind, mpsc::Sender<BackendEvent>>,
    call_mutex: Arc<Mutex<()>>,
    call: StdMutex<Option<ActiveCall>>,
    devices: StdMutex<BTreeMap<String, ConnectedDevice>>,
    fenced: watch::Sender<u64>,
    next_conn_id: AtomicU64,
    next_call_id: AtomicU64,
}

impl Bridge {
    pub(crate) fn token(&self) -> &str {
        &self.token
    }

    pub(crate) fn mcp_enabled(&self) -> bool {
        self.config.bridge.enable_mcp
    }

    fn audio_format(&self) -> AudioFormat {
        AudioFormat {
            encoding: "pcm_s16le".to_string(),
            sample_rate: self.config.pipewire.sample_rate,
            channels: self.config.pipewire.channels,
            frame_ms: self.config.pipewire.frame_ms,
        }
    }

    pub(crate) fn list_devices(&self) -> Vec<DeviceStatus> {
        let devices = self.devices.lock().unwrap();
        let owner = self.call.lock().unwrap().as_ref().map(|c| c.conn_id);
        devices
            .iter()
            .map(|(device_id, device)| DeviceStatus {
                device_id: device_id.clone(),
                online: true,
                muted: device.muted,
                allow_server_initiated_calls: device.allow_server_initiated_calls,
                in_call: owner == Some(device.conn_id),
            })
            .collect()
    }

    pub(crate) async fn start_proactive_call(
        &self,
        device_id: &str,
        prompt: Option<String>,
    ) -> Result<u64, ProactiveCallError> {
        let _guard = self.call_mutex.lock().await;
        self.start_proactive_call_on(self.config.bridge.backend, device_id, prompt)
            .await
    }

    async fn start_proactive_call_on(
        &self,
        kind: BackendKind,
        device_id: &str,
        prompt: Option<String>,
    ) -> Result<u64, ProactiveCallError> {
        let (call_id, conn_id, ack) = {
            let mut devices = self.devices.lock().unwrap();
            let device = devices
                .get_mut(device_id)
                .ok_or_else(|| ProactiveCallError::DeviceOffline(device_id.to_string()))?;
            if device.muted {
                return Err(ProactiveCallError::DeviceMuted(device_id.to_string()));
            }
            if !device.allow_server_initiated_calls {
                return Err(ProactiveCallError::OptedOut(device_id.to_string()));
            }
            let mut call = self.call.lock().unwrap();
            if call.is_some() {
                return Err(ProactiveCallError::Busy);
            }
            if !kind.supports_opening_prompt()
                && prompt.as_deref().is_some_and(|p| !p.trim().is_empty())
            {
                return Err(ProactiveCallError::UnsupportedPrompt);
            }
            let call_id = self.next_call_id.fetch_add(1, Ordering::Relaxed);
            let (ack_tx, ack_rx) = oneshot::channel();
            device.pending_ack = Some((call_id, ack_tx));
            *call = Some(ActiveCall::new(
                call_id,
                device_id.to_string(),
                device.conn_id,
                kind,
                CallOrigin::Proactive,
                Instant::now(),
            ));
            (call_id, device.conn_id, ack_rx)
        };

        let refusal = if self.send_control(
            device_id,
            conn_id,
            ControlMessage::ProactiveStart { call_id },
        ) {
            match tokio::time::timeout(crate::protocol::HANDSHAKE_TIMEOUT, ack).await {
                Ok(Ok(Ok(()))) => None,
                Ok(Ok(Err(reason))) => Some(ProactiveCallError::Rejected {
                    device_id: device_id.to_string(),
                    reason,
                }),
                Ok(Err(_)) => Some(ProactiveCallError::DeviceOffline(device_id.to_string())),
                Err(_) => Some(ProactiveCallError::Rejected {
                    device_id: device_id.to_string(),
                    reason: "ack_timeout".to_string(),
                }),
            }
        } else {
            Some(ProactiveCallError::DeviceOffline(device_id.to_string()))
        };
        if let Some(err) = refusal {
            warn!(%err, call_id, "Proactive call not accepted");
            if let Some(device) = self
                .devices
                .lock()
                .unwrap()
                .get_mut(device_id)
                .filter(|d| d.conn_id == conn_id)
            {
                device.pending_ack = None;
            }
            self.clear_call(call_id);
            self.send_control(
                device_id,
                conn_id,
                ControlMessage::State {
                    state: SessionState::Idle,
                    reason: Some("proactive_not_accepted".to_string()),
                },
            );
            return Err(err);
        }

        self.connect_backend(
            call_id,
            device_id,
            conn_id,
            kind,
            self.backends[&kind].start_proactive_call(prompt),
        )
        .await?;
        Ok(call_id)
    }

    pub(crate) async fn stop_active_call(&self, reason: &str) -> bool {
        self.stop_call_where(reason, |_| true).await
    }

    async fn start_local_call(
        &self,
        device_id: &str,
        conn_id: u64,
        source: TriggerSource,
        keyword: Option<&str>,
    ) {
        let _guard = self.call_mutex.lock().await;
        if self.sender(device_id, conn_id).is_none() {
            return;
        }
        let source_label = trigger_source_label(source);
        let owner = self.call.lock().unwrap().as_ref().map(|c| c.conn_id);
        match owner {
            Some(owner) if owner == conn_id => {
                debug!(source = source_label, "Call already active; ignoring start");
                return;
            }
            Some(_) => {
                self.send_control(
                    device_id,
                    conn_id,
                    ControlMessage::Error {
                        code: "bridge_busy".to_string(),
                        message: "another device is in a call".to_string(),
                    },
                );
                return;
            }
            None => {}
        }
        let call_id = self.next_call_id.fetch_add(1, Ordering::Relaxed);
        let requested = self.config.bridge.resolve_backend_for_keyword(keyword);
        let kind = if self.backends.contains_key(&requested) {
            requested
        } else {
            self.config.bridge.backend
        };
        *self.call.lock().unwrap() = Some(ActiveCall::new(
            call_id,
            device_id.to_string(),
            conn_id,
            kind,
            CallOrigin::Local,
            Instant::now(),
        ));
        let backend = &self.backends[&kind];
        let start = match source {
            TriggerSource::Button => backend.start_call(),
            TriggerSource::WakeWord => backend.start_wake_word_call(),
        };
        if self
            .connect_backend(call_id, device_id, conn_id, kind, start)
            .await
            .is_ok()
        {
            info!(source = source_label, "Local call started");
        }
    }

    async fn connect_backend(
        &self,
        call_id: u64,
        device_id: &str,
        conn_id: u64,
        kind: BackendKind,
        start: BoxFuture<'_, Result<(), BackendError>>,
    ) -> Result<(), ProactiveCallError> {
        let muted = self
            .devices
            .lock()
            .unwrap()
            .get(device_id)
            .is_some_and(|d| d.conn_id == conn_id && d.muted);
        if let Err(err) = self.backends[&kind].set_muted(muted).await {
            warn!(%err, "Failed to sync mute state for new call");
        }
        if !self.send_control(
            device_id,
            conn_id,
            ControlMessage::State {
                state: SessionState::Connecting,
                reason: None,
            },
        ) {
            self.clear_call(call_id);
            return Err(ProactiveCallError::DeviceOffline(device_id.to_string()));
        }

        match start.await {
            Ok(()) if self.sender(device_id, conn_id).is_none() => {
                warn!(call_id, %device_id, "Satellite disconnected while the call started");
                self.end_call(call_id, "satellite_disconnected", |_| true)
                    .await;
                Err(ProactiveCallError::DeviceOffline(device_id.to_string()))
            }
            Ok(()) => {
                if let Some(call) = self
                    .call
                    .lock()
                    .unwrap()
                    .as_mut()
                    .filter(|c| c.call_id == call_id)
                {
                    call.on_started(Instant::now(), &self.config.bridge);
                }
                info!(
                    call_id,
                    %device_id,
                    backend = self.backends[&kind].name(),
                    "Voice call started"
                );
                Ok(())
            }
            Err(err) => {
                warn!(%err, call_id, %device_id, "Failed to start call");
                self.drain_call_events(kind, call_id).await;
                self.send_control(
                    device_id,
                    conn_id,
                    ControlMessage::Error {
                        code: backend_error_code(&err).to_string(),
                        message: err.to_string(),
                    },
                );
                self.send_control(
                    device_id,
                    conn_id,
                    ControlMessage::State {
                        state: SessionState::Idle,
                        reason: Some("start_failed".to_string()),
                    },
                );
                Err(err.into())
            }
        }
    }

    async fn stop_call_where(
        &self,
        reason: &str,
        should_stop: impl Fn(&mut ActiveCall) -> bool,
    ) -> bool {
        let call_id = {
            let mut devices = self.devices.lock().unwrap();
            let mut call = self.call.lock().unwrap();
            let Some(active) = call.as_mut().filter(|c| c.phase != CallPhase::Stopping) else {
                return false;
            };
            if !should_stop(active) {
                return false;
            }
            if let Some(device) = devices
                .get_mut(&active.device_id)
                .filter(|d| d.conn_id == active.conn_id)
                && device
                    .pending_ack
                    .as_ref()
                    .is_some_and(|(pending, _)| *pending == active.call_id)
                && let Some((_, ack)) = device.pending_ack.take()
            {
                let _ = ack.send(Err(reason.to_string()));
                return true;
            }
            active.call_id
        };
        let _guard = self.call_mutex.lock().await;
        self.end_call(call_id, reason, should_stop).await
    }

    async fn end_call(
        &self,
        call_id: u64,
        reason: &str,
        should_stop: impl FnOnce(&mut ActiveCall) -> bool,
    ) -> bool {
        let (kind, stop_audio) = {
            let mut call = self.call.lock().unwrap();
            let Some(active) = call
                .as_mut()
                .filter(|c| c.call_id == call_id && c.phase != CallPhase::Stopping)
            else {
                return false;
            };
            if !should_stop(active) {
                return false;
            }
            active.phase = CallPhase::Stopping;
            active.stop_audio.send_replace(());
            (active.backend, active.stop_audio.clone())
        };
        stop_audio.closed().await;
        if let Err(err) = self.backends[&kind].stop_call(reason.to_string()).await {
            warn!(%err, %reason, "Error stopping call");
        }
        self.drain_call_events(kind, call_id).await;
        info!(call_id, %reason, "Voice call stopped");
        true
    }

    async fn drain_call_events(&self, kind: BackendKind, call_id: u64) {
        let mut fenced = self.fenced.subscribe();
        if self.events[&kind]
            .send(BackendEvent::Fence(call_id))
            .await
            .is_ok()
        {
            let _ = fenced.wait_for(|id| *id >= call_id).await;
        }
        self.clear_call(call_id);
    }

    fn clear_call(&self, call_id: u64) {
        let mut call = self.call.lock().unwrap();
        if call.as_ref().is_some_and(|c| c.call_id == call_id) {
            *call = None;
        }
    }

    fn owner(&self, kind: BackendKind) -> Option<(String, u64)> {
        self.call
            .lock()
            .unwrap()
            .as_ref()
            .filter(|c| c.backend == kind)
            .map(|c| (c.device_id.clone(), c.conn_id))
    }

    fn sender(
        &self,
        device_id: &str,
        conn_id: u64,
    ) -> Option<(mpsc::Sender<Message>, Arc<Notify>)> {
        self.devices
            .lock()
            .unwrap()
            .get(device_id)
            .filter(|d| d.conn_id == conn_id)
            .map(|d| (d.tx.clone(), Arc::clone(&d.close)))
    }

    fn send_control(&self, device_id: &str, conn_id: u64, msg: ControlMessage) -> bool {
        let Some((tx, close)) = self.sender(device_id, conn_id) else {
            return false;
        };
        let json = match msg.to_json() {
            Ok(json) => json,
            Err(err) => {
                warn!(%err, "Failed to serialize control message");
                return false;
            }
        };
        if tx.try_send(Message::Text(json.into())).is_err() {
            warn!(%device_id, conn_id, "Satellite is not reading control messages; disconnecting");
            self.unregister(device_id, conn_id);
            close.notify_one();
            return false;
        }
        true
    }

    fn unregister(&self, device_id: &str, conn_id: u64) -> bool {
        let mut devices = self.devices.lock().unwrap();
        if devices.get(device_id).is_some_and(|d| d.conn_id == conn_id) {
            devices.remove(device_id);
            true
        } else {
            false
        }
    }

    fn register(self: &Arc<Self>, device_id: &str, device: ConnectedDevice) {
        let previous = self
            .devices
            .lock()
            .unwrap()
            .insert(device_id.to_string(), device);
        if let Some(previous) = previous {
            let old_conn_id = previous.conn_id;
            previous.close.notify_one();
            drop(previous);
            if self
                .call
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|c| c.conn_id == old_conn_id)
            {
                let bridge = Arc::clone(self);
                tokio::spawn(async move {
                    bridge
                        .stop_call_where("satellite_replaced", |c| c.conn_id == old_conn_id)
                        .await;
                });
            }
        }
    }

    fn set_device_muted(self: &Arc<Self>, device_id: &str, conn_id: u64, muted: bool) {
        let mut devices = self.devices.lock().unwrap();
        let Some(device) = devices.get_mut(device_id).filter(|d| d.conn_id == conn_id) else {
            return;
        };
        device.muted = muted;
        if let Some(call) = self
            .call
            .lock()
            .unwrap()
            .as_mut()
            .filter(|c| c.conn_id == conn_id)
        {
            if muted {
                call.mic_activity_samples = 0;
            }
            let bridge = self.clone();
            let id = device_id.to_owned();
            tokio::spawn(async move {
                let _guard = bridge.call_mutex.lock().await;
                let kind = bridge
                    .call
                    .lock()
                    .unwrap()
                    .as_ref()
                    .filter(|c| c.conn_id == conn_id)
                    .map(|c| c.backend);
                let muted = bridge
                    .devices
                    .lock()
                    .unwrap()
                    .get(&id)
                    .filter(|d| d.conn_id == conn_id)
                    .map(|d| d.muted);
                if let (Some(kind), Some(muted)) = (kind, muted)
                    && let Err(err) = bridge.backends[&kind].set_muted(muted).await
                {
                    warn!(%err, "Failed to forward mute state");
                }
            });
        }
    }

    fn deliver_ack(&self, device_id: &str, conn_id: u64, call_id: u64, ack: ProactiveAck) {
        let mut devices = self.devices.lock().unwrap();
        let Some(device) = devices.get_mut(device_id).filter(|d| d.conn_id == conn_id) else {
            return;
        };
        if device
            .pending_ack
            .as_ref()
            .is_some_and(|(pending, _)| *pending == call_id)
            && let Some((_, tx)) = device.pending_ack.take()
        {
            let _ = tx.send(ack);
        }
    }

    fn uplink_call(&self, conn_id: u64) -> Option<(u64, BackendKind, watch::Receiver<()>)> {
        let call = self.call.lock().unwrap();
        let active = call.as_ref().filter(|c| {
            c.conn_id == conn_id && !matches!(c.phase, CallPhase::Starting | CallPhase::Stopping)
        })?;
        Some((
            active.call_id,
            active.backend,
            active.stop_audio.subscribe(),
        ))
    }

    fn note_uplink(&self, call_id: u64, active_samples: usize) {
        if let Some(active) = self.call.lock().unwrap().as_mut().filter(|c| {
            c.call_id == call_id && !matches!(c.phase, CallPhase::Starting | CallPhase::Stopping)
        }) {
            active.on_owner_audio(Instant::now(), active_samples, &self.config.bridge);
        }
    }

    async fn handle_trigger(
        &self,
        device_id: &str,
        conn_id: u64,
        action: TriggerAction,
        source: TriggerSource,
        keyword: Option<&str>,
    ) {
        let source_label = trigger_source_label(source);
        match action {
            TriggerAction::Start => {
                self.start_local_call(device_id, conn_id, source, keyword)
                    .await;
            }
            TriggerAction::Stop => {
                self.stop_call_where(&format!("trigger_stop:{source_label}"), |c| {
                    c.conn_id == conn_id
                })
                .await;
            }
            TriggerAction::Toggle => {
                let stopped = self
                    .stop_call_where(&format!("trigger_toggle:{source_label}"), |c| {
                        c.conn_id == conn_id
                    })
                    .await;
                if !stopped {
                    self.start_local_call(device_id, conn_id, source, keyword)
                        .await;
                }
            }
        }
    }

    fn start_tagged_call(self: &Arc<Self>, kind: BackendKind, device_id: String, prompt: String) {
        let Ok(guard) = self.call_mutex.clone().try_lock_owned() else {
            info!(%device_id, "Dropping proactive message while the bridge is busy");
            return;
        };
        if self.call.lock().unwrap().is_some() {
            info!(%device_id, "Dropping proactive message during a call");
            return;
        }
        let target = if device_id.eq_ignore_ascii_case("all") {
            let devices = self.devices.lock().unwrap();
            let Some((id, _)) = devices
                .iter()
                .find(|(_, d)| !d.muted && d.allow_server_initiated_calls)
            else {
                info!("Dropping proactive message: no eligible device");
                return;
            };
            id.clone()
        } else {
            device_id
        };
        let bridge = Arc::clone(self);
        tokio::spawn(async move {
            if let Err(err) = bridge
                .start_proactive_call_on(kind, &target, Some(prompt))
                .await
            {
                warn!(%err, device_id = %target, "Proactive message did not start a call");
            }
            drop(guard);
        });
    }

    async fn route_backend_events(
        self: Arc<Self>,
        kind: BackendKind,
        mut events: mpsc::Receiver<BackendEvent>,
    ) {
        let mut downlink_seq: u32 = 0;
        while let Some(event) = events.recv().await {
            match event {
                BackendEvent::Fence(call_id) => {
                    self.clear_call(call_id);
                    self.fenced.send_replace(call_id);
                }
                BackendEvent::DownlinkPcm(pcm) => {
                    let loud = compute_pcm16_rms(&pcm) >= DOWNLINK_RMS_THRESHOLD;
                    let owner = {
                        let mut call = self.call.lock().unwrap();
                        call.as_mut().filter(|c| c.backend == kind).map(|c| {
                            if loud {
                                c.last_activity_at = Instant::now();
                            }
                            (c.device_id.clone(), c.conn_id)
                        })
                    };
                    let Some((tx, _)) = owner.and_then(|(d, c)| self.sender(&d, c)) else {
                        continue;
                    };
                    let frame = AudioFrame {
                        kind: AudioFrameKind::Downlink,
                        seq: downlink_seq,
                        pcm,
                    };
                    downlink_seq = downlink_seq.wrapping_add(1);
                    if let Err(err) = tx.try_send(Message::Binary(frame.encode().into())) {
                        debug!(%err, "Dropping downlink frame to slow or closed satellite");
                    }
                }
                BackendEvent::State { state, reason } => {
                    let owner = {
                        let mut call = self.call.lock().unwrap();
                        call.as_mut().filter(|c| c.backend == kind).map(|c| {
                            if state == SessionState::Idle && c.phase != CallPhase::Stopping {
                                c.phase = CallPhase::Stopping;
                                c.stop_audio.send_replace(());
                                let call_id = c.call_id;
                                let stop_audio = c.stop_audio.clone();
                                let tx = self.events[&kind].clone();
                                tokio::spawn(async move {
                                    stop_audio.closed().await;
                                    let _ = tx.send(BackendEvent::Fence(call_id)).await;
                                });
                            } else {
                                c.on_backend_state(state, Instant::now(), &self.config.bridge);
                            }
                            (c.device_id.clone(), c.conn_id)
                        })
                    };
                    if let Some((device_id, conn_id)) = owner {
                        self.send_control(
                            &device_id,
                            conn_id,
                            ControlMessage::State { state, reason },
                        );
                    }
                }
                BackendEvent::Earcon(name) => {
                    if let Some((device_id, conn_id)) = self.owner(kind) {
                        self.send_control(&device_id, conn_id, ControlMessage::Earcon { name });
                    }
                }
                BackendEvent::Error { code, message } => {
                    if let Some((device_id, conn_id)) = self.owner(kind) {
                        self.send_control(
                            &device_id,
                            conn_id,
                            ControlMessage::Error { code, message },
                        );
                    }
                }
                BackendEvent::ProactiveCall { device_id, prompt } => {
                    self.start_tagged_call(kind, device_id, prompt);
                }
            }
        }
    }

    async fn run_watchdog(&self) {
        let cfg = &self.config.bridge;
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        loop {
            tick.tick().await;
            let due = {
                let mut call = self.call.lock().unwrap();
                call.as_mut().and_then(|c| {
                    c.tick(Instant::now(), cfg)
                        .map(|reason| (c.call_id, reason))
                })
            };
            let Some((call_id, reason)) = due else {
                continue;
            };
            let stopped = self
                .stop_call_where(reason, |c| {
                    c.call_id == call_id && c.tick(Instant::now(), cfg) == Some(reason)
                })
                .await;
            if stopped {
                warn!(%reason, call_id, "Watchdog ended call");
            }
        }
    }

    pub(crate) async fn serve_satellite<S>(
        self: Arc<Self>,
        ws: WebSocketStream<S>,
        peer_addr: SocketAddr,
    ) where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let conn_id = self.next_conn_id.fetch_add(1, Ordering::Relaxed);
        info!(%peer_addr, conn_id, "Authenticated satellite WebSocket connected");

        let (mut ws_sink, mut ws_read) = ws.split();
        let (out_tx, mut out_rx) = mpsc::channel::<Message>(CLIENT_OUTBOUND_CAPACITY);
        let close = Arc::new(Notify::new());
        let writer_task = tokio::spawn(async move {
            while let Some(msg) = out_rx.recv().await {
                if ws_sink.send(msg).await.is_err() {
                    break;
                }
            }
            let _ = ws_sink.close().await;
        });

        let mut device_id: Option<String> = None;
        let mut muted = false;

        loop {
            let incoming = tokio::select! {
                _ = close.notified() => {
                    info!(%peer_addr, conn_id, "Closing satellite session");
                    break;
                }
                next = ws_read.next() => match next {
                    Some(incoming) => incoming,
                    None => break,
                },
            };

            match incoming {
                Ok(Message::Text(raw)) => match ControlMessage::from_json(&raw) {
                    Ok(ControlMessage::Hello {
                        protocol_version,
                        device_id: hello_device_id,
                        muted: hello_muted,
                        allow_server_initiated_calls,
                        ..
                    }) => {
                        if device_id.is_some() {
                            warn!(conn_id, %hello_device_id, "Ignoring repeated Hello");
                            continue;
                        }
                        info!(
                            %peer_addr,
                            conn_id,
                            device_id = %hello_device_id,
                            protocol_version,
                            muted = hello_muted,
                            allow_server_initiated_calls,
                            "Satellite Hello received"
                        );
                        muted = hello_muted;
                        let welcome = ControlMessage::Welcome {
                            protocol_version: PROTOCOL_VERSION,
                            backend: self.backends[&self.config.bridge.backend]
                                .name()
                                .to_string(),
                            session_state: SessionState::Idle,
                            audio_format: self.audio_format(),
                        };
                        if let Ok(json) = welcome.to_json() {
                            let _ = out_tx.send(Message::Text(json.into())).await;
                        }
                        self.register(
                            &hello_device_id,
                            ConnectedDevice {
                                conn_id,
                                tx: out_tx.clone(),
                                close: Arc::clone(&close),
                                muted,
                                allow_server_initiated_calls,
                                pending_ack: None,
                            },
                        );
                        device_id = Some(hello_device_id);
                    }
                    Ok(ControlMessage::Trigger {
                        action,
                        source,
                        keyword,
                    }) => {
                        let Some(trigger_device_id) = device_id.clone() else {
                            debug!(conn_id, "Ignoring trigger before Hello");
                            continue;
                        };
                        let bridge = Arc::clone(&self);
                        tokio::spawn(async move {
                            bridge
                                .handle_trigger(
                                    &trigger_device_id,
                                    conn_id,
                                    action,
                                    source,
                                    keyword.as_deref(),
                                )
                                .await;
                        });
                    }
                    Ok(ControlMessage::Mute { muted: next }) => {
                        muted = next;
                        if let Some(id) = &device_id {
                            self.set_device_muted(id, conn_id, muted);
                        }
                    }
                    Ok(ControlMessage::ProactiveAck {
                        call_id,
                        accepted,
                        reason,
                    }) => {
                        if let Some(id) = &device_id {
                            let ack = if accepted {
                                Ok(())
                            } else {
                                Err(reason.unwrap_or_else(|| "rejected".to_string()))
                            };
                            self.deliver_ack(id, conn_id, call_id, ack);
                        }
                    }
                    Ok(ControlMessage::Ping { ts }) => {
                        if let Ok(json) = (ControlMessage::Pong { ts }).to_json() {
                            let _ = out_tx.send(Message::Text(json.into())).await;
                        }
                    }
                    Ok(other) => {
                        debug!(
                            conn_id,
                            ?other,
                            "Ignoring unexpected client control message"
                        );
                    }
                    Err(err) => {
                        warn!(conn_id, %err, "Invalid JSON control frame from satellite");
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
                        if muted {
                            continue;
                        }
                        let active_samples = if compute_pcm16_rms(&frame.pcm)
                            >= self.config.bridge.mic_activity_rms_threshold
                        {
                            frame.pcm.len() / 2
                        } else {
                            0
                        };
                        if let Some((call_id, kind, mut stop)) = self.uplink_call(conn_id) {
                            let accepted = tokio::select! {
                                biased;
                                _ = stop.changed() => false,
                                result = self.backends[&kind].send_uplink_pcm(frame.pcm) => {
                                    result.unwrap_or_else(|err| {
                                        debug!(conn_id, %err, "Failed forwarding uplink PCM to backend");
                                        false
                                    })
                                }
                            };
                            self.note_uplink(call_id, if accepted { active_samples } else { 0 });
                        }
                    }
                    Ok(frame) => {
                        debug!(conn_id, kind = ?frame.kind, "Ignoring non-uplink binary audio frame");
                    }
                    Err(err) => {
                        warn!(conn_id, %err, "Malformed binary audio frame");
                    }
                },
                Ok(Message::Ping(payload)) => {
                    let _ = out_tx.send(Message::Pong(payload)).await;
                }
                Ok(Message::Close(_)) => {
                    info!(%peer_addr, conn_id, "Satellite sent WebSocket close");
                    break;
                }
                Ok(_) => {}
                Err(err) => {
                    debug!(%peer_addr, conn_id, %err, "WebSocket read error");
                    break;
                }
            }
        }

        writer_task.abort();
        if let Some(id) = &device_id
            && self.unregister(id, conn_id)
        {
            info!(%peer_addr, conn_id, device_id = %id, "Satellite disconnected");
        }
        self.stop_call_where("satellite_disconnected", |c| c.conn_id == conn_id)
            .await;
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
        let mut config = self.config;
        if !self.backends.contains_key(&config.bridge.backend) {
            config.bridge.backend = *self
                .backends
                .keys()
                .next()
                .context("no voice backends configured")?;
        }
        let mut events = HashMap::new();
        let mut receivers = Vec::new();
        for (&kind, backend) in &self.backends {
            let (tx, rx) = mpsc::channel(BACKEND_EVENT_CAPACITY);
            backend
                .start(tx.clone())
                .await
                .with_context(|| format!("failed to start voice backend `{}`", backend.name()))?;
            events.insert(kind, tx);
            receivers.push((kind, rx));
        }
        info!(addr = %local_addr, default_backend = config.bridge.backend.as_str(), routes = ?config.bridge.routes, "dotdot bridge listening for satellite WebSocket and HTTP connections");
        let bridge = Arc::new(Bridge {
            config,
            token: self.token,
            backends: self.backends,
            events,
            call_mutex: Arc::new(Mutex::new(())),
            call: StdMutex::new(None),
            devices: StdMutex::new(BTreeMap::new()),
            fenced: watch::channel(0).0,
            next_conn_id: AtomicU64::new(1),
            next_call_id: AtomicU64::new(1),
        });

        let mut event_tasks = Vec::new();
        for (kind, rx) in receivers {
            let bridge = Arc::clone(&bridge);
            event_tasks.push(tokio::spawn(async move {
                bridge.route_backend_events(kind, rx).await
            }));
        }
        let watchdog_task = tokio::spawn({
            let bridge = Arc::clone(&bridge);
            async move { bridge.run_watchdog().await }
        });

        tokio::pin!(shutdown);

        loop {
            tokio::select! {
                _ = &mut shutdown => {
                    break;
                }
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, peer_addr)) => {
                            tokio::spawn(super::http::serve_connection(stream, peer_addr, Arc::clone(&bridge)));
                        }
                        Err(err) => {
                            warn!(%err, "TCP accept error");
                        }
                    }
                }
            }
        }

        watchdog_task.abort();
        bridge.stop_active_call("bridge_shutdown").await;
        bridge.devices.lock().unwrap().clear();
        for backend in bridge.backends.values() {
            backend.shutdown().await;
        }
        for task in event_tasks {
            task.abort();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
    use tokio::net::TcpStream;
    use tokio::task::JoinHandle;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    use tokio_tungstenite::{MaybeTlsStream, connect_async};

    use crate::bridge::http::MAX_HTTP_BODY_BYTES;
    use serde_json::json;

    const TOKEN: &str = "test-secret-token-12345";
    const LOUD_PCM: [u8; 4] = [0xe8, 0x03, 0xe8, 0x03];

    type Satellite = WebSocketStream<MaybeTlsStream<TcpStream>>;

    #[derive(Default)]
    struct FakeBackend {
        events: Mutex<Option<mpsc::Sender<BackendEvent>>>,
        call_active: AtomicBool,
        muted: AtomicBool,
        gate_stop: bool,
        stop_entered: Notify,
        stop_release: Notify,
        prompts: Mutex<Vec<String>>,
    }

    impl FakeBackend {
        async fn emit_proactive(&self, device_id: &str, prompt: &str) {
            let tx = self.events.lock().await.clone().unwrap();
            tx.send(BackendEvent::ProactiveCall {
                device_id: device_id.to_string(),
                prompt: prompt.to_string(),
            })
            .await
            .unwrap();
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

        fn start_proactive_call(
            &self,
            prompt: Option<String>,
        ) -> BoxFuture<'_, Result<(), BackendError>> {
            Box::pin(async move {
                self.prompts.lock().await.extend(prompt);
                self.start_call().await
            })
        }

        fn stop_call(&self, reason: String) -> BoxFuture<'_, Result<(), BackendError>> {
            Box::pin(async move {
                if self.gate_stop {
                    self.stop_entered.notify_one();
                    self.stop_release.notified().await;
                }
                self.call_active.store(false, AtomicOrdering::SeqCst);
                if let Some(tx) = self.events.lock().await.as_ref() {
                    if self.gate_stop {
                        let _ = tx.send(BackendEvent::DownlinkPcm(LOUD_PCM.to_vec())).await;
                    }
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

        fn send_uplink_pcm(&self, pcm: Vec<u8>) -> BoxFuture<'_, Result<bool, BackendError>> {
            Box::pin(async move {
                let accepted = self.call_active.load(AtomicOrdering::SeqCst)
                    && !self.muted.load(AtomicOrdering::SeqCst);
                if accepted && let Some(tx) = self.events.lock().await.as_ref() {
                    let _ = tx.send(BackendEvent::DownlinkPcm(pcm)).await;
                }
                Ok(accepted)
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

    struct TestBridge {
        addr: SocketAddr,
        http: reqwest::Client,
        shutdown: Option<oneshot::Sender<()>>,
        task: JoinHandle<()>,
    }

    impl TestBridge {
        async fn start(backend: Arc<FakeBackend>) -> Self {
            Self::serve(BridgeServer::new(
                AppConfig::default(),
                TOKEN.to_string(),
                backend,
            ))
            .await
        }

        async fn serve(server: BridgeServer) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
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
                shutdown: Some(shutdown_tx),
                task,
            }
        }

        fn url(&self, path: &str) -> String {
            format!("http://{}{path}", self.addr)
        }

        async fn get_devices(&self) -> serde_json::Value {
            let resp = self
                .http
                .get(self.url("/api/devices"))
                .bearer_auth(TOKEN)
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), reqwest::StatusCode::OK);
            resp.json().await.unwrap()
        }

        fn start_call(&self, body: serde_json::Value) -> JoinHandle<(u16, serde_json::Value)> {
            let req = self
                .http
                .post(self.url("/api/calls"))
                .bearer_auth(TOKEN)
                .json(&body);
            tokio::spawn(async move {
                let resp = req.send().await.unwrap();
                (resp.status().as_u16(), resp.json().await.unwrap())
            })
        }

        async fn stop_call(&self) -> serde_json::Value {
            self.http
                .post(self.url("/api/calls/stop"))
                .bearer_auth(TOKEN)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap()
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
            match next_control(&mut ws).await {
                ControlMessage::Welcome { session_state, .. } => {
                    assert_eq!(session_state, SessionState::Idle);
                }
                other => panic!("expected Welcome, got {other:?}"),
            }
            ws
        }

        async fn shutdown(mut self) {
            let _ = self.shutdown.take().unwrap().send(());
            self.task.await.unwrap();
        }
    }

    async fn send(ws: &mut Satellite, msg: ControlMessage) {
        ws.send(Message::Text(msg.to_json().unwrap().into()))
            .await
            .unwrap();
    }

    async fn send_uplink(ws: &mut Satellite) {
        let frame = AudioFrame {
            kind: AudioFrameKind::Uplink,
            seq: 1,
            pcm: LOUD_PCM.to_vec(),
        };
        ws.send(Message::Binary(frame.encode().into()))
            .await
            .unwrap();
    }

    async fn next_message(ws: &mut Satellite) -> Message {
        tokio::time::timeout(Duration::from_secs(2), ws.next())
            .await
            .expect("timed out waiting for bridge message")
            .unwrap()
            .unwrap()
    }

    async fn next_control(ws: &mut Satellite) -> ControlMessage {
        match next_message(ws).await {
            Message::Text(raw) => ControlMessage::from_json(&raw).unwrap(),
            other => panic!("expected control message, got {other:?}"),
        }
    }

    async fn expect_state(ws: &mut Satellite, expected: SessionState) {
        match next_control(ws).await {
            ControlMessage::State { state, .. } => assert_eq!(state, expected),
            other => panic!("expected {expected:?} state, got {other:?}"),
        }
    }

    async fn expect_downlink(ws: &mut Satellite) {
        match next_message(ws).await {
            Message::Binary(bytes) => {
                assert_eq!(
                    AudioFrame::decode(&bytes).unwrap().kind,
                    AudioFrameKind::Downlink
                );
            }
            other => panic!("expected downlink PCM, got {other:?}"),
        }
    }

    async fn expect_silent(ws: &mut Satellite) {
        if let Ok(msg) = tokio::time::timeout(Duration::from_millis(200), ws.next()).await {
            panic!("expected no message, got {msg:?}");
        }
    }

    async fn answer_proactive_start(ws: &mut Satellite) -> u64 {
        let ControlMessage::ProactiveStart { call_id } = next_control(ws).await else {
            panic!("expected ProactiveStart");
        };
        send(
            ws,
            ControlMessage::ProactiveAck {
                call_id,
                accepted: true,
                reason: None,
            },
        )
        .await;
        call_id
    }

    fn in_call(devices: &serde_json::Value, device_id: &str) -> Option<bool> {
        devices["devices"]
            .as_array()
            .unwrap()
            .iter()
            .find(|d| d["device_id"] == device_id)
            .map(|d| d["in_call"].as_bool().unwrap())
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

    #[test]
    fn proactive_watchdog_phases() {
        let cfg = BridgeConfig::default();
        let t0 = Instant::now();
        let at = |secs: u64| t0 + Duration::from_secs(secs);
        let started = || {
            let mut call =
                ActiveCall::new(1, "echo".into(), 1, cfg.backend, CallOrigin::Proactive, t0);
            call.on_started(t0, &cfg);
            call
        };

        let mut no_speech = started();
        assert_eq!(no_speech.tick(at(14), &cfg), None);
        assert_eq!(no_speech.tick(at(15), &cfg), None);
        assert_eq!(no_speech.tick(at(29), &cfg), None);
        assert_eq!(no_speech.tick(at(30), &cfg), Some("proactive_no_reply"));

        let mut silent_after_opening = started();
        silent_after_opening.on_backend_state(SessionState::Speaking, at(2), &cfg);
        assert_eq!(silent_after_opening.tick(at(60), &cfg), None);
        silent_after_opening.on_backend_state(SessionState::Listening, at(60), &cfg);
        assert_eq!(silent_after_opening.tick(at(74), &cfg), None);
        assert_eq!(
            silent_after_opening.tick(at(75), &cfg),
            Some("proactive_no_reply")
        );

        let mut stalled_opening = started();
        stalled_opening.on_backend_state(SessionState::Speaking, at(2), &cfg);
        assert_eq!(
            stalled_opening.tick(at(2 + cfg.idle_timeout_sec), &cfg),
            Some("idle_timeout")
        );

        let mut replied = started();
        replied.on_backend_state(SessionState::Speaking, at(2), &cfg);
        replied.on_backend_state(SessionState::Listening, at(5), &cfg);
        replied.on_owner_audio(at(9), 1919, &cfg);
        assert!(matches!(
            replied.phase,
            CallPhase::WaitingForUserReply { .. }
        ));
        replied.on_owner_audio(at(9), 1, &cfg);
        assert_eq!(replied.phase, CallPhase::Live);
        replied.on_owner_audio(at(10), 320, &cfg);
        replied.on_owner_audio(at(11), 0, &cfg);
        replied.on_owner_audio(at(12), 1, &cfg);
        assert_eq!(replied.tick(at(10 + cfg.idle_timeout_sec - 1), &cfg), None);
        assert_eq!(
            replied.tick(at(10 + cfg.idle_timeout_sec), &cfg),
            Some("idle_timeout")
        );

        let mut transients = started();
        transients.on_backend_state(SessionState::Speaking, at(2), &cfg);
        transients.on_backend_state(SessionState::Listening, at(5), &cfg);
        for second in [6, 12, 19] {
            for _ in 0..4 {
                transients.on_owner_audio(at(second), 320, &cfg);
            }
            transients.on_owner_audio(at(second), 0, &cfg);
        }
        assert_eq!(transients.tick(at(20), &cfg), Some("proactive_no_reply"));

        let mut speaking_before_live =
            ActiveCall::new(2, "echo".into(), 1, cfg.backend, CallOrigin::Proactive, t0);
        speaking_before_live.on_backend_state(SessionState::Speaking, t0, &cfg);
        speaking_before_live.on_started(at(1), &cfg);
        assert_eq!(speaking_before_live.phase, CallPhase::SpeakingOpening);
        assert_eq!(
            speaking_before_live.tick(at(1 + cfg.max_call_duration_sec), &cfg),
            Some("max_call_duration")
        );
    }

    #[tokio::test]
    async fn http_api_requires_auth_and_caps_body() {
        let bridge = TestBridge::start(Arc::new(FakeBackend::default())).await;
        let devices_url = bridge.url("/api/devices");
        let calls_url = bridge.url("/api/calls");
        let oversized = vec![b' '; MAX_HTTP_BODY_BYTES + 1];

        let status = |resp: reqwest::Response| resp.status().as_u16();
        let get = bridge.http.get(&devices_url).send().await.unwrap();
        assert_eq!(status(get), 401);
        let wrong = bridge
            .http
            .get(&devices_url)
            .bearer_auth("wrong")
            .send()
            .await
            .unwrap();
        assert_eq!(status(wrong), 401);
        let unauth_big = bridge
            .http
            .post(&calls_url)
            .body(oversized.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(status(unauth_big), 401);
        let big = bridge
            .http
            .post(&calls_url)
            .bearer_auth(TOKEN)
            .body(oversized)
            .send()
            .await
            .unwrap();
        assert_eq!(status(big), 413);
        let not_json = bridge
            .http
            .post(&calls_url)
            .bearer_auth(TOKEN)
            .body("not json")
            .send()
            .await
            .unwrap();
        assert_eq!(status(not_json), 400);

        let _opted_out = bridge.connect("opted-out", false, false).await;
        let _muted = bridge.connect("muted", true, true).await;
        for (device_id, expected_status, expected_code) in [
            ("ghost", 404, "device_offline"),
            ("opted-out", 403, "device_opted_out"),
            ("muted", 409, "device_muted"),
        ] {
            let (status, body) = bridge
                .start_call(json!({ "device_id": device_id }))
                .await
                .unwrap();
            assert_eq!(
                (status, body["error"].as_str()),
                (expected_status, Some(expected_code))
            );
        }
        assert_eq!(bridge.stop_call().await["status"], "idle");

        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn proactive_call_reaches_only_the_target_device() {
        let bridge = TestBridge::start(Arc::new(FakeBackend::default())).await;
        let mut a = bridge.connect("echo-a", true, false).await;
        let mut b = bridge.connect("echo-b", true, false).await;

        let devices = bridge.get_devices().await;
        assert_eq!(devices["devices"].as_array().unwrap().len(), 2);
        assert_eq!(devices["devices"][0]["online"], true);
        assert_eq!(in_call(&devices, "echo-b"), Some(false));

        let request = bridge.start_call(json!({ "device_id": "echo-b", "prompt": "hello" }));
        let call_id = answer_proactive_start(&mut b).await;
        let (status, body) = request.await.unwrap();
        assert_eq!(status, 200);
        assert_eq!(
            body,
            json!({ "status": "started", "device_id": "echo-b", "call_id": call_id })
        );
        expect_state(&mut b, SessionState::Connecting).await;
        expect_state(&mut b, SessionState::Listening).await;

        let devices = bridge.get_devices().await;
        assert_eq!(in_call(&devices, "echo-b"), Some(true));
        assert_eq!(in_call(&devices, "echo-a"), Some(false));

        send_uplink(&mut b).await;
        expect_downlink(&mut b).await;
        send_uplink(&mut a).await;
        send(
            &mut a,
            ControlMessage::Trigger {
                action: TriggerAction::Stop,
                source: TriggerSource::Button,
                keyword: None,
            },
        )
        .await;
        expect_silent(&mut b).await;
        expect_silent(&mut a).await;

        a.close(None).await.unwrap();
        drop(a);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let devices = bridge.get_devices().await;
        assert_eq!(in_call(&devices, "echo-a"), None);
        assert_eq!(in_call(&devices, "echo-b"), Some(true));
        send_uplink(&mut b).await;
        expect_downlink(&mut b).await;

        assert_eq!(bridge.stop_call().await["status"], "stopped");
        expect_state(&mut b, SessionState::Idle).await;
        assert_eq!(bridge.stop_call().await["status"], "idle");

        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn page_message_calls_named_device_without_interrupting_a_call() {
        let backend = Arc::new(FakeBackend {
            gate_stop: true,
            ..FakeBackend::default()
        });
        let bridge = TestBridge::start(Arc::clone(&backend)).await;
        let mut a = bridge.connect("echo-a", true, false).await;
        let mut b = bridge.connect("echo-b", true, false).await;

        let trigger = |action| ControlMessage::Trigger {
            action,
            source: TriggerSource::Button,
            keyword: None,
        };
        send(&mut a, trigger(TriggerAction::Start)).await;
        expect_state(&mut a, SessionState::Connecting).await;
        expect_state(&mut a, SessionState::Listening).await;
        backend.emit_proactive("echo-b", "Busy").await;
        backend.emit_proactive("all", "Busy").await;
        expect_silent(&mut b).await;
        expect_silent(&mut a).await;
        assert_eq!(in_call(&bridge.get_devices().await, "echo-a"), Some(true));

        send(&mut a, trigger(TriggerAction::Stop)).await;
        backend.stop_entered.notified().await;
        backend.emit_proactive("echo-b", "Busy").await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        backend.stop_release.notify_one();
        expect_downlink(&mut a).await;
        expect_state(&mut a, SessionState::Idle).await;
        expect_silent(&mut b).await;

        backend.emit_proactive("echo-b", "Laundry is done").await;
        answer_proactive_start(&mut b).await;
        expect_state(&mut b, SessionState::Connecting).await;
        expect_state(&mut b, SessionState::Listening).await;
        expect_silent(&mut a).await;
        assert_eq!(*backend.prompts.lock().await, ["Laundry is done"]);

        backend.stop_release.notify_one();
        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn page_message_for_all_calls_first_eligible_device() {
        let backend = Arc::new(FakeBackend::default());
        let mut config = AppConfig::default();
        config.bridge.backend = BackendKind::ModularPipeline;
        let backends: HashMap<BackendKind, Arc<dyn VoiceBackend>> = HashMap::from([
            (
                BackendKind::ModularPipeline,
                Arc::new(FakeBackend::default()) as Arc<dyn VoiceBackend>,
            ),
            (BackendKind::ChatgptDotCall, backend.clone()),
        ]);
        let bridge =
            TestBridge::serve(BridgeServer::new_routed(config, TOKEN.into(), backends)).await;
        let mut d = bridge.connect("echo-d", true, false).await;
        let mut a = bridge.connect("echo-a", false, false).await;
        let mut b = bridge.connect("echo-b", true, true).await;
        let mut c = bridge.connect("echo-c", true, false).await;

        backend.emit_proactive("ALL", "Dinner is ready").await;
        answer_proactive_start(&mut c).await;
        expect_state(&mut c, SessionState::Connecting).await;
        expect_state(&mut c, SessionState::Listening).await;
        for ws in [&mut a, &mut b, &mut d] {
            expect_silent(ws).await;
        }
        assert_eq!(*backend.prompts.lock().await, ["Dinner is ready"]);

        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn previous_call_drains_before_next_device_starts() {
        let backend = Arc::new(FakeBackend {
            gate_stop: true,
            ..FakeBackend::default()
        });
        let bridge = TestBridge::start(Arc::clone(&backend)).await;
        let mut a = bridge.connect("echo-a", true, false).await;
        send(
            &mut a,
            ControlMessage::Trigger {
                action: TriggerAction::Start,
                source: TriggerSource::Button,
                keyword: None,
            },
        )
        .await;
        expect_state(&mut a, SessionState::Connecting).await;
        expect_state(&mut a, SessionState::Listening).await;

        let mut b = bridge.connect("echo-b", true, false).await;
        let (status, body) = bridge
            .start_call(json!({ "device_id": "echo-b" }))
            .await
            .unwrap();
        assert_eq!((status, body["error"].as_str()), (409, Some("bridge_busy")));

        send(
            &mut a,
            ControlMessage::Trigger {
                action: TriggerAction::Stop,
                source: TriggerSource::Button,
                keyword: None,
            },
        )
        .await;
        backend.stop_entered.notified().await;
        let request = bridge.start_call(json!({ "device_id": "echo-b" }));
        tokio::time::sleep(Duration::from_millis(100)).await;
        expect_silent(&mut b).await;
        backend.stop_release.notify_one();

        expect_downlink(&mut a).await;
        expect_state(&mut a, SessionState::Idle).await;
        answer_proactive_start(&mut b).await;
        assert_eq!(request.await.unwrap().0, 200);
        expect_state(&mut b, SessionState::Connecting).await;
        expect_state(&mut b, SessionState::Listening).await;
        expect_silent(&mut a).await;

        backend.stop_release.notify_one();
        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn bridge_server_auth_handshake_trigger_and_audio_roundtrip() {
        let mut cfg = AppConfig::default();
        cfg.bridge.host = "127.0.0.1".to_string();
        cfg.bridge.port = 0;

        let token = "test-secret-token-12345".to_string();
        let backend = Arc::new(FakeBackend::default());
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
            allow_server_initiated_calls: false,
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

        let dot_backend = Arc::new(FakeBackend::default());
        let muse_backend = Arc::new(FakeBackend::default());
        let mut backends: HashMap<BackendKind, Arc<dyn VoiceBackend>> = HashMap::new();
        backends.insert(BackendKind::ChatgptDotCall, dot_backend.clone());
        backends.insert(BackendKind::MuseGadgetCall, muse_backend.clone());

        let server = BridgeServer::new_routed(cfg, TOKEN.to_string(), backends);
        let bridge = TestBridge::serve(server).await;
        let mut ws = bridge.connect("keyword-test", false, false).await;
        send(
            &mut ws,
            ControlMessage::Trigger {
                action: TriggerAction::Start,
                source: TriggerSource::WakeWord,
                keyword: Some("hey_muse".into()),
            },
        )
        .await;
        expect_state(&mut ws, SessionState::Connecting).await;
        expect_state(&mut ws, SessionState::Listening).await;
        assert!(muse_backend.call_active.load(AtomicOrdering::SeqCst));
        assert!(!dot_backend.call_active.load(AtomicOrdering::SeqCst));

        send(
            &mut ws,
            ControlMessage::Trigger {
                action: TriggerAction::Toggle,
                source: TriggerSource::Button,
                keyword: None,
            },
        )
        .await;
        expect_state(&mut ws, SessionState::Idle).await;
        assert!(!muse_backend.call_active.load(AtomicOrdering::SeqCst));
        bridge.shutdown().await;
    }
}
