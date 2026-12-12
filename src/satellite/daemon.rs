use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use rand::Rng;
use tokio::io::AsyncReadExt;
use tokio::net::UnixStream;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tracing::{debug, info, warn};

use crate::config::AppConfig;
use crate::protocol::{
    AudioFormat, AudioFrame, AudioFrameKind, ControlMessage, DEFAULT_FRAME_BYTES, PROTOCOL_VERSION,
    SessionState, TriggerAction, TriggerSource,
};
use crate::satellite::hardware::{
    ActionButtonWatcher, EarconPlayer, MuteWatcher, RingController, SpeakerPlayback,
};
use crate::satellite::jitter::{AudioJitterBuffer, DEFAULT_MAX_FRAMES, DEFAULT_PREFILL_FRAMES};
use crate::satellite::wakeword::{HangupFrame, start_hangup_worker, start_wake_word_worker};

const UPLINK_CAPACITY: usize = 64;
const BACKOFF_INITIAL_MS: u64 = 1_000;
const BACKOFF_MAX_MS: u64 = 30_000;
const HEALTHY_SESSION_RESET: Duration = Duration::from_secs(30);
const PING_INTERVAL: Duration = Duration::from_secs(20);
const READ_LIVENESS_TIMEOUT: Duration = Duration::from_secs(55);
/// Window after a local button/wake-word trigger during which the satellite permits opening `call.sock`.
const LOCAL_TRIGGER_ARM_WINDOW: Duration = Duration::from_secs(30);
/// Local safety cap on continuous uplink capture independent of bridge watchdogs.
const LOCAL_MAX_CALL_DURATION: Duration = Duration::from_secs(1800);

enum PlaybackCommand {
    Pcm(Vec<u8>),
    Stop,
}

pub struct SatelliteDaemon {
    config: AppConfig,
    token: String,
}

impl SatelliteDaemon {
    pub fn new(config: AppConfig, token: String) -> Self {
        Self { config, token }
    }

    pub async fn run(self, mut shutdown: watch::Receiver<bool>) -> Result<()> {
        let sat = &self.config.satellite;
        let ring = RingController::new(&sat.ring_control_fifo);
        let earcon = EarconPlayer::new(&sat.pipewire_runtime_dir, sat.play_earcons);
        let mute_watcher = MuteWatcher::new(&sat.mute_state_file);

        let initial_muted = mute_watcher.read_muted();
        let is_muted = Arc::new(AtomicBool::new(initial_muted));
        let is_call_active = Arc::new(AtomicBool::new(false));

        let (mute_tx, mut mute_rx) = watch::channel(initial_muted);
        let mute_task = mute_watcher.spawn(is_muted.clone(), mute_tx, shutdown.clone());

        let (button_tx, mut button_rx) = mpsc::channel::<()>(16);
        let button_task = if sat.enable_action_button {
            Some(
                ActionButtonWatcher::new(&sat.action_button_device_name, sat.action_button_keycode)
                    .spawn(button_tx, shutdown.clone()),
            )
        } else {
            None
        };

        let (wake_tx, mut wake_rx) = mpsc::channel::<String>(16);
        let (wake_handle, hangup) = if sat.enable_wake_word {
            (
                start_wake_word_worker(sat, is_muted.clone(), is_call_active.clone(), wake_tx),
                start_hangup_worker(sat, is_muted.clone(), UPLINK_CAPACITY),
            )
        } else {
            (None, None)
        };

        // PipeWire paces speaker playback after the initial jitter buffer fills.
        let (playback_tx, playback_rx) = mpsc::channel::<PlaybackCommand>(32);
        let playback_task = spawn_playback_task(
            sat.pipewire_runtime_dir.clone(),
            self.config.pipewire.sample_rate,
            self.config.pipewire.channels,
            playback_rx,
            shutdown.clone(),
        );

        let mut backoff_ms = BACKOFF_INITIAL_MS;

        loop {
            if *shutdown.borrow() {
                break;
            }

            let session_started = Instant::now();
            let connect_res = self
                .run_connection(
                    &ring,
                    &earcon,
                    &playback_tx,
                    &is_muted,
                    &is_call_active,
                    &mut mute_rx,
                    &mut button_rx,
                    &mut wake_rx,
                    hangup.as_ref(),
                    &mut shutdown,
                )
                .await;

            // Always drop active-call state, stop playback, and clear ring on disconnect.
            is_call_active.store(false, Ordering::Release);
            let _ = playback_tx.try_send(PlaybackCommand::Stop);
            if !is_muted.load(Ordering::Acquire) {
                let _ = ring.clear();
            }

            if *shutdown.borrow() {
                break;
            }

            if session_started.elapsed() >= HEALTHY_SESSION_RESET {
                backoff_ms = BACKOFF_INITIAL_MS;
            }

            match connect_res {
                Ok(()) => {
                    backoff_ms = BACKOFF_INITIAL_MS;
                }
                Err(err) => {
                    warn!(%err, "Bridge connection lost");
                }
            }

            let jitter: u64 = rand::rng().random_range(0..=500);
            let sleep_for = Duration::from_millis(backoff_ms + jitter);
            info!(
                delay_ms = sleep_for.as_millis() as u64,
                "Reconnecting to bridge"
            );
            tokio::select! {
                _ = tokio::time::sleep(sleep_for) => {}
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
            }
            backoff_ms = (backoff_ms * 2).min(BACKOFF_MAX_MS);
        }

        if let Some(handle) = wake_handle {
            handle.stop();
        }
        mute_task.abort();
        if let Some(t) = button_task {
            t.abort();
        }
        let _ = playback_tx.try_send(PlaybackCommand::Stop);
        playback_task.abort();
        if !is_muted.load(Ordering::Acquire) {
            let _ = ring.clear();
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_connection(
        &self,
        ring: &RingController,
        earcon: &EarconPlayer,
        playback_tx: &mpsc::Sender<PlaybackCommand>,
        is_muted: &Arc<AtomicBool>,
        is_call_active: &Arc<AtomicBool>,
        mute_rx: &mut watch::Receiver<bool>,
        button_rx: &mut mpsc::Receiver<()>,
        wake_rx: &mut mpsc::Receiver<String>,
        hangup: Option<&mpsc::Sender<HangupFrame>>,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        let sat = &self.config.satellite;
        let mut request = sat.bridge_url.as_str().into_client_request()?;
        request.headers_mut().insert(
            http::header::AUTHORIZATION,
            format!("Bearer {}", self.token).parse()?,
        );

        let (ws_stream, _) =
            tokio::time::timeout(crate::protocol::HANDSHAKE_TIMEOUT, connect_async(request))
                .await
                .map_err(|_| anyhow::anyhow!("timed out connecting to {}", sat.bridge_url))??;

        // Discard any wake-word or button presses queued while disconnected so stale triggers
        // can never silently open the microphone upon reconnect.
        while button_rx.try_recv().is_ok() {}
        while wake_rx.try_recv().is_ok() {}
        // Sync mute watch receiver to current value before entering select loop.
        let _ = mute_rx.borrow_and_update();

        let (mut ws_sink, mut ws_source) = ws_stream.split();

        let hello = ControlMessage::Hello {
            protocol_version: PROTOCOL_VERSION,
            device_id: sat.device_id.clone(),
            muted: is_muted.load(Ordering::Acquire),
            audio_format: AudioFormat {
                encoding: "pcm_s16le".to_string(),
                sample_rate: self.config.pipewire.sample_rate,
                channels: self.config.pipewire.channels,
                frame_ms: self.config.pipewire.frame_ms,
            },
            allow_server_initiated_calls: sat.allow_server_initiated_calls,
        };
        ws_sink.send(Message::Text(hello.to_json()?.into())).await?;

        let mut session_state = SessionState::Idle;
        let mut local_trigger_armed_until: Option<Instant> = None;
        let mut local_call_started_at: Option<Instant> = None;
        let mut uplink: Option<UplinkCapture> = None;
        let mut uplink_seq: u32 = 0;
        let mut last_rx_at = Instant::now();
        let mut ping_ticker = tokio::time::interval(PING_INTERVAL);
        ping_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        ping_ticker.tick().await;

        let frame_bytes = self.config.pipewire.frame_bytes().max(DEFAULT_FRAME_BYTES);
        let call_sock_path = sat.call_mic_sock.clone();
        let hangup_tap = |mute: &watch::Receiver<bool>| hangup.map(|tx| (tx.clone(), mute.clone()));

        let result: Result<()> = loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break Ok(());
                    }
                }
                _ = ping_ticker.tick() => {
                    if last_rx_at.elapsed() >= READ_LIVENESS_TIMEOUT {
                        break Err(anyhow::anyhow!("bridge connection timed out (no frames received for {}s)", READ_LIVENESS_TIMEOUT.as_secs()));
                    }
                    if let Some(started) = local_call_started_at
                        && started.elapsed() >= LOCAL_MAX_CALL_DURATION
                    {
                        warn!("Local maximum call duration reached; stopping uplink and sending stop trigger");
                        local_call_started_at = None;
                        local_trigger_armed_until = None;
                        uplink = None;
                        let stop = ControlMessage::Trigger {
                            action: TriggerAction::Stop,
                            source: TriggerSource::Button,
                            keyword: None,
                        };
                        let _ = ws_sink.send(Message::Text(stop.to_json()?.into())).await;
                    }
                    let ts = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_secs_f64())
                        .unwrap_or(0.0);
                    let ping = ControlMessage::Ping { ts };
                    if let Err(err) = ws_sink.send(Message::Text(ping.to_json()?.into())).await {
                        break Err(err.into());
                    }
                }
                Ok(()) = mute_rx.changed() => {
                    let muted = *mute_rx.borrow_and_update();
                    info!(muted, "Hardware mute changed");
                    uplink = None;
                    if !muted && session_state.is_active()
                        && local_call_started_at.is_some()
                    {
                        uplink = Some(spawn_uplink_capture(
                            call_sock_path.clone(),
                            frame_bytes,
                            is_muted.clone(),
                            hangup_tap(mute_rx),
                        ));
                    }
                    let msg = ControlMessage::Mute { muted };
                    if let Err(err) = ws_sink.send(Message::Text(msg.to_json()?.into())).await {
                        break Err(err.into());
                    }
                }
                Some(()) = button_rx.recv() => {
                    info!("Action button pressed; sending toggle trigger");
                    if !session_state.is_active() {
                        local_trigger_armed_until = Some(Instant::now() + LOCAL_TRIGGER_ARM_WINDOW);
                    }
                    let msg = ControlMessage::Trigger {
                        action: TriggerAction::Toggle,
                        source: TriggerSource::Button,
                        keyword: None,
                    };
                    if let Err(err) = ws_sink.send(Message::Text(msg.to_json()?.into())).await {
                        break Err(err.into());
                    }
                }
                Some(keyword) = wake_rx.recv() => {
                    if is_muted.load(Ordering::Acquire) {
                        debug!(%keyword, "Ignoring wake word while hardware muted");
                        continue;
                    }
                    if session_state.is_active() {
                        debug!(%keyword, "Ignoring wake word during active call");
                        continue;
                    }
                    info!(%keyword, "Wake word detected; sending start trigger");
                    local_trigger_armed_until = Some(Instant::now() + LOCAL_TRIGGER_ARM_WINDOW);
                    let msg = ControlMessage::Trigger {
                        action: TriggerAction::Start,
                        source: TriggerSource::WakeWord,
                        keyword: Some(keyword),
                    };
                    if let Err(err) = ws_sink.send(Message::Text(msg.to_json()?.into())).await {
                        break Err(err.into());
                    }
                }
                Some(event) = async { uplink.as_mut()?.rx.recv().await } => {
                    if !session_state.is_active()
                        || local_call_started_at.is_none()
                        || is_muted.load(Ordering::Acquire)
                        || mute_rx.has_changed().unwrap_or(true)
                    {
                        continue;
                    }
                    let message = match event {
                        Uplink::Pcm(pcm) => {
                            uplink_seq = uplink_seq.wrapping_add(1);
                            let frame = AudioFrame {
                                kind: AudioFrameKind::Uplink,
                                seq: uplink_seq,
                                pcm,
                            };
                            Message::Binary(frame.encode().into())
                        }
                        Uplink::HangUp(segment) => {
                            if segment.upgrade().is_none() {
                                continue;
                            }
                            info!("Detected Hey Dot hang up; sending stop trigger");
                            let stop = ControlMessage::Trigger {
                                action: TriggerAction::Stop,
                                source: TriggerSource::WakeWord,
                                keyword: None,
                            };
                            Message::Text(stop.to_json()?.into())
                        }
                    };
                    if let Err(err) = ws_sink.send(message).await {
                        break Err(err.into());
                    }
                }
                maybe_msg = ws_source.next() => {
                    let Some(msg_res) = maybe_msg else {
                        break Ok(());
                    };
                    let msg = match msg_res {
                        Ok(m) => m,
                        Err(err) => break Err(err.into()),
                    };
                    last_rx_at = Instant::now();
                    match msg {
                        Message::Text(text) => {
                            match ControlMessage::from_json(&text) {
                                Ok(ControlMessage::Welcome { backend, session_state: st, .. }) => {
                                    info!(
                                        url = %sat.bridge_url,
                                        %backend,
                                        state = st.as_str(),
                                        muted = is_muted.load(Ordering::Acquire),
                                        "Connected to bridge"
                                    );
                                    update_session_state(
                                        &mut session_state,
                                        st,
                                        None,
                                        &mut local_trigger_armed_until,
                                        &mut local_call_started_at,
                                        is_muted,
                                        is_call_active,
                                        ring,
                                        playback_tx,
                                        &mut uplink,
                                        &call_sock_path,
                                        frame_bytes,
                                        hangup_tap(mute_rx),
                                    );
                                }
                                Ok(ControlMessage::State { state, reason }) => {
                                    update_session_state(
                                        &mut session_state,
                                        state,
                                        reason.as_deref(),
                                        &mut local_trigger_armed_until,
                                        &mut local_call_started_at,
                                        is_muted,
                                        is_call_active,
                                        ring,
                                        playback_tx,
                                        &mut uplink,
                                        &call_sock_path,
                                        frame_bytes,
                                        hangup_tap(mute_rx),
                                    );
                                }
                                Ok(ControlMessage::Earcon { name }) => {
                                    earcon.play(&name);
                                }
                                Ok(ControlMessage::ProactiveStart { call_id }) => {
                                    let in_call = session_state.is_active() || local_call_started_at.is_some();
                                    let ack = match accept_proactive_start(&self.config, in_call, ring, earcon, is_muted).await {
                                        Ok(()) => {
                                            is_call_active.store(true, Ordering::Release);
                                            info!(call_id, "Accepted server-initiated call");
                                            local_call_started_at = Some(Instant::now());
                                            ControlMessage::ProactiveAck { call_id, accepted: true, reason: None }
                                        }
                                        Err(reason) => {
                                            warn!(call_id, reason, "Refused server-initiated call; keeping mic closed");
                                            ControlMessage::ProactiveAck { call_id, accepted: false, reason: Some(reason.to_string()) }
                                        }
                                    };
                                    if let Err(err) = ws_sink.send(Message::Text(ack.to_json()?.into())).await {
                                        break Err(err.into());
                                    }
                                }
                                Ok(ControlMessage::Ping { ts }) => {
                                    let pong = ControlMessage::Pong { ts };
                                    if let Err(err) = ws_sink.send(Message::Text(pong.to_json()?.into())).await {
                                        break Err(err.into());
                                    }
                                }
                                Ok(ControlMessage::Pong { .. }) => {}
                                Ok(ControlMessage::Error { code, message }) => {
                                    warn!(%code, %message, "Bridge reported error");
                                    if !is_muted.load(Ordering::Acquire) {
                                        let _ = ring.set_state(SessionState::Error);
                                    }
                                }
                                Ok(_) => {}
                                Err(err) => {
                                    warn!(%err, "Malformed JSON control message from bridge");
                                }
                            }
                        }
                        Message::Binary(bytes) => {
                            if !session_state.is_active() {
                                continue;
                            }
                            match AudioFrame::decode(&bytes) {
                                Ok(frame) if frame.kind == AudioFrameKind::Downlink => {
                                    let _ = playback_tx.try_send(PlaybackCommand::Pcm(frame.pcm));
                                }
                                Ok(_) => {}
                                Err(err) => {
                                    debug!(%err, "Ignoring invalid binary frame");
                                }
                            }
                        }
                        Message::Close(_) => break Ok(()),
                        _ => {}
                    }
                }
            }
        };

        drop(uplink);
        let _ = playback_tx.try_send(PlaybackCommand::Stop);
        result
    }
}

async fn accept_proactive_start(
    config: &AppConfig,
    in_call: bool,
    ring: &RingController,
    earcon: &EarconPlayer,
    is_muted: &Arc<AtomicBool>,
) -> Result<(), &'static str> {
    let sat = &config.satellite;
    if !sat.allow_server_initiated_calls {
        return Err("opted_out");
    }
    if in_call {
        return Err("busy");
    }
    let muted =
        || is_muted.load(Ordering::Acquire) || MuteWatcher::new(&sat.mute_state_file).read_muted();
    if muted() {
        return Err("muted");
    }
    let mut speaker = SpeakerPlayback::new(
        &sat.pipewire_runtime_dir,
        config.pipewire.sample_rate,
        config.pipewire.channels,
    );
    let chime = earcon.play_proactive_chime(
        &sat.proactive_earcon,
        &mut speaker,
        config.pipewire.sample_rate,
        config.pipewire.channels,
    );
    let playback = tokio::time::timeout(crate::protocol::HANDSHAKE_TIMEOUT, chime).await;
    if !matches!(playback, Ok(Ok(()))) {
        warn!(?playback, "Proactive call chime failed");
        speaker.stop().await;
        return Err("chime_failed");
    }
    if muted() {
        return Err("muted");
    }
    if let Err(err) = ring.set_state(SessionState::Connecting) {
        warn!(%err, "Failed to show proactive call on LED ring");
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn update_session_state(
    current: &mut SessionState,
    next: SessionState,
    reason: Option<&str>,
    local_trigger_armed_until: &mut Option<Instant>,
    local_call_started_at: &mut Option<Instant>,
    is_muted: &Arc<AtomicBool>,
    is_call_active: &Arc<AtomicBool>,
    ring: &RingController,
    playback_tx: &mpsc::Sender<PlaybackCommand>,
    uplink: &mut Option<UplinkCapture>,
    call_sock_path: &str,
    frame_bytes: usize,
    hangup: Option<HangupTap>,
) {
    if *current != next {
        info!(
            from = current.as_str(),
            to = next.as_str(),
            reason = reason.unwrap_or(""),
            "Session state transition"
        );
    }
    *current = next;
    let active = next.is_active();
    is_call_active.store(active, Ordering::Release);

    // Do not overwrite Nura's hardware red mute LED while muted.
    if !is_muted.load(Ordering::Acquire) {
        let _ = ring.set_state(next);
    }

    if active {
        // Privacy invariant: only permit opening `call.sock` if a local Action button or
        // on-device wake word armed this call (or the call is already locally authorized).
        let locally_authorized = local_call_started_at.is_some()
            || local_trigger_armed_until.is_some_and(|until| Instant::now() <= until);
        if locally_authorized {
            if local_call_started_at.is_none() {
                *local_call_started_at = Some(Instant::now());
            }
            if !is_muted.load(Ordering::Acquire) && uplink.is_none() {
                *uplink = Some(spawn_uplink_capture(
                    call_sock_path.to_string(),
                    frame_bytes,
                    is_muted.clone(),
                    hangup,
                ));
            }
        } else {
            warn!(
                state = next.as_str(),
                "Ignoring unsolicited active bridge state without local trigger; keeping mic closed"
            );
        }
    } else {
        *local_call_started_at = None;
        *local_trigger_armed_until = None;
        *uplink = None;
        let _ = playback_tx.try_send(PlaybackCommand::Stop);
    }
}

fn spawn_playback_task(
    pipewire_runtime_dir: String,
    sample_rate: u32,
    channels: u16,
    mut rx: mpsc::Receiver<PlaybackCommand>,
    mut shutdown: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut speaker = SpeakerPlayback::new(pipewire_runtime_dir, sample_rate, channels);
        let mut jitter = AudioJitterBuffer::new(DEFAULT_PREFILL_FRAMES, DEFAULT_MAX_FRAMES);
        // After prefilling on stream start (or after an idle gap > 250ms), drain
        // frames directly into pw-cat so PipeWire's own hardware clock paces
        // playback smoothly without fighting a second 20ms software timer.
        const PREFILL_TIMEOUT: Duration = Duration::from_millis(80);
        const IDLE_REARM_GAP: Duration = Duration::from_millis(250);
        let mut streaming = false;
        let mut last_write = Instant::now();

        loop {
            let cmd = if !streaming && !jitter.is_empty() {
                tokio::select! {
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            break;
                        }
                        continue;
                    }
                    maybe_cmd = rx.recv() => {
                        match maybe_cmd {
                            Some(c) => Some(c),
                            None => break,
                        }
                    }
                    _ = tokio::time::sleep(PREFILL_TIMEOUT) => {
                        // Release short bursts (e.g. tail of an utterance) without stalling.
                        streaming = true;
                        None
                    }
                }
            } else {
                tokio::select! {
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            break;
                        }
                        continue;
                    }
                    maybe_cmd = rx.recv() => {
                        match maybe_cmd {
                            Some(c) => Some(c),
                            None => break,
                        }
                    }
                }
            };

            if let Some(cmd) = cmd {
                match cmd {
                    PlaybackCommand::Pcm(pcm) => {
                        if streaming && last_write.elapsed() >= IDLE_REARM_GAP {
                            streaming = false;
                            jitter.clear();
                        }
                        jitter.push(pcm);
                        if jitter.is_primed() {
                            streaming = true;
                        }
                    }
                    PlaybackCommand::Stop => {
                        streaming = false;
                        jitter.clear();
                        speaker.stop().await;
                        continue;
                    }
                }
            }

            if streaming {
                while let Some(pcm) = jitter.pop_immediate() {
                    if !speaker.is_running()
                        && let Err(err) = speaker.start().await
                    {
                        warn!(%err, "Failed to start speaker playback");
                        streaming = false;
                        jitter.clear();
                        break;
                    }
                    if let Err(err) = speaker.write_pcm(&pcm).await {
                        warn!(%err, "Speaker write failed; restarting playback");
                        speaker.stop().await;
                        streaming = false;
                        jitter.clear();
                        break;
                    }
                    last_write = Instant::now();
                }
            }
        }
        speaker.stop().await;
    })
}

pub(super) enum Uplink {
    Pcm(Vec<u8>),
    HangUp(Weak<watch::Receiver<bool>>),
}

type HangupTap = (mpsc::Sender<HangupFrame>, watch::Receiver<bool>);

struct UplinkCapture {
    task: JoinHandle<()>,
    rx: mpsc::Receiver<Uplink>,
}

impl Drop for UplinkCapture {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn spawn_uplink_capture(
    sock_path: String,
    frame_bytes: usize,
    is_muted: Arc<AtomicBool>,
    hangup: Option<HangupTap>,
) -> UplinkCapture {
    let (tx, rx) = mpsc::channel(UPLINK_CAPACITY);
    let task = tokio::spawn(async move {
        loop {
            if is_muted.load(Ordering::Acquire) {
                break;
            }
            match UnixStream::connect(&sock_path).await {
                Ok(mut stream) => {
                    debug!(path = %sock_path, "Opened call.sock uplink capture");
                    let mut buf = vec![0u8; frame_bytes];
                    let mut tap = hangup
                        .as_ref()
                        .map(|(tx, mute)| (tx, Arc::new(mute.clone())));
                    loop {
                        if is_muted.load(Ordering::Acquire) {
                            return;
                        }
                        match stream.read_exact(&mut buf).await {
                            Ok(_) => {
                                if is_muted.load(Ordering::Acquire) {
                                    return;
                                }
                                if tx.send(Uplink::Pcm(buf.clone())).await.is_err() {
                                    return;
                                }
                                if let Some((detector, segment)) = &mut tap {
                                    match detector.try_reserve() {
                                        Ok(slot) => slot.send(HangupFrame {
                                            pcm: buf.clone(),
                                            segment: Arc::downgrade(segment),
                                            uplink: tx.clone(),
                                        }),
                                        Err(mpsc::error::TrySendError::Full(_)) => {
                                            *segment = Arc::new(segment.as_ref().clone());
                                        }
                                        Err(mpsc::error::TrySendError::Closed(_)) => {}
                                    }
                                }
                            }
                            Err(err) => {
                                warn!(%err, path = %sock_path, "call.sock read ended");
                                break;
                            }
                        }
                    }
                }
                Err(err) => {
                    warn!(%err, path = %sock_path, "Failed to connect to call.sock; retrying");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            }
        }
    });
    UplinkCapture { task, rx }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;
    use tokio::net::UnixListener;

    struct ProactiveFixture {
        dir: TempDir,
        config: AppConfig,
        ring: RingController,
        call_sock: UnixListener,
    }

    fn proactive_fixture(allow: bool, hardware_muted: bool) -> ProactiveFixture {
        let dir = tempfile::tempdir().unwrap();
        let mut config = AppConfig::default();
        config.satellite.allow_server_initiated_calls = allow;
        config.satellite.mute_state_file = dir.path().join("muted").display().to_string();
        config.satellite.call_mic_sock = dir.path().join("call.sock").display().to_string();
        std::fs::write(
            &config.satellite.mute_state_file,
            if hardware_muted { "1\n" } else { "0\n" },
        )
        .unwrap();
        let call_sock = UnixListener::bind(&config.satellite.call_mic_sock).unwrap();
        ProactiveFixture {
            ring: RingController::new(dir.path().join("ring-control")),
            dir,
            config,
            call_sock,
        }
    }

    async fn answer(fixture: &ProactiveFixture, playback_exit: u8) -> Result<(), &'static str> {
        use std::os::unix::fs::PermissionsExt;

        let player = fixture.dir.path().join("biscuit-earcon");
        std::fs::write(
            &player,
            format!("#!/bin/sh\nif [ \"$1\" = --path ]; then echo /chime.wav; else exit {playback_exit}; fi\n"),
        ).unwrap();
        std::fs::set_permissions(&player, std::fs::Permissions::from_mode(0o700)).unwrap();
        let earcon = EarconPlayer::new("", true).with_binary(player);
        let is_muted = Arc::new(AtomicBool::new(false));
        accept_proactive_start(&fixture.config, false, &fixture.ring, &earcon, &is_muted).await
    }

    async fn mic_opened(fixture: &ProactiveFixture) -> bool {
        tokio::time::timeout(Duration::from_millis(300), fixture.call_sock.accept())
            .await
            .is_ok()
    }

    #[tokio::test]
    async fn opted_out_satellite_refuses_and_keeps_mic_closed() {
        let fixture = proactive_fixture(false, false);
        assert_eq!(answer(&fixture, 0).await.err(), Some("opted_out"));
        assert!(!mic_opened(&fixture).await);
    }

    #[tokio::test]
    async fn hardware_muted_satellite_refuses_and_keeps_mic_closed() {
        let fixture = proactive_fixture(true, true);
        assert_eq!(answer(&fixture, 0).await.err(), Some("muted"));
        assert!(!mic_opened(&fixture).await);
    }

    #[tokio::test]
    async fn failed_chime_refuses_and_keeps_mic_closed() {
        let fixture = proactive_fixture(true, false);
        assert_eq!(answer(&fixture, 1).await.err(), Some("chime_failed"));
        assert!(!mic_opened(&fixture).await);
    }

    #[tokio::test]
    async fn opted_in_unmuted_satellite_chimes_then_opens_mic_when_bridge_connects() {
        let fixture = proactive_fixture(true, false);
        answer(&fixture, 0)
            .await
            .expect("opted-in unmuted satellite accepts");
        assert!(!mic_opened(&fixture).await);

        let mut accepted_at = Some(Instant::now());
        let mut uplink = None;
        let (playback_tx, _playback_rx) = mpsc::channel(1);
        update_session_state(
            &mut SessionState::Idle,
            SessionState::Connecting,
            None,
            &mut None,
            &mut accepted_at,
            &Arc::new(AtomicBool::new(false)),
            &Arc::new(AtomicBool::new(false)),
            &fixture.ring,
            &playback_tx,
            &mut uplink,
            &fixture.config.satellite.call_mic_sock,
            DEFAULT_FRAME_BYTES,
            None,
        );
        assert!(mic_opened(&fixture).await);
    }
}
