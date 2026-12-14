use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use reqwest::multipart::{Form, Part};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::backends::{BackendError, BackendEvent, BoxFuture, VoiceBackend};
use crate::config::{AppConfig, resolve_optional_secret};
use crate::protocol::{SessionState, compute_pcm16_rms};

const MAX_HISTORY_MESSAGES: usize = 20;
const PREROLL_MS: usize = 200;
const DEFAULT_OPENAI_TTS_PCM_RATE: u32 = 24_000;
const TTS_PREBUFFER_FRAMES: usize = 3;

/// Wrap raw 16-bit signed little-endian PCM in a standard 44-byte RIFF/WAVE header.
pub fn wrap_pcm_as_wav(pcm: &[u8], sample_rate: u32, channels: u16) -> Vec<u8> {
    let data_len = u32::try_from(pcm.len()).unwrap_or(u32::MAX - 36);
    let chunk_size = 36u32.saturating_add(data_len);
    let bits_per_sample: u16 = 16;
    let block_align = channels.saturating_mul(bits_per_sample / 8);
    let byte_rate = sample_rate.saturating_mul(u32::from(block_align));

    let mut wav = Vec::with_capacity(44 + pcm.len());
    wav.extend_from_slice(b"RIFF");
    wav.extend_from_slice(&chunk_size.to_le_bytes());
    wav.extend_from_slice(b"WAVE");
    wav.extend_from_slice(b"fmt ");
    wav.extend_from_slice(&16u32.to_le_bytes()); // PCM subchunk1 size
    wav.extend_from_slice(&1u16.to_le_bytes()); // AudioFormat = 1 (PCM)
    wav.extend_from_slice(&channels.to_le_bytes());
    wav.extend_from_slice(&sample_rate.to_le_bytes());
    wav.extend_from_slice(&byte_rate.to_le_bytes());
    wav.extend_from_slice(&block_align.to_le_bytes());
    wav.extend_from_slice(&bits_per_sample.to_le_bytes());
    wav.extend_from_slice(b"data");
    wav.extend_from_slice(&data_len.to_le_bytes());
    wav.extend_from_slice(pcm);
    wav
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VadState {
    WaitingForSpeech,
    Collecting,
}

/// Energy-based VAD utterance framer over s16le PCM frames.
#[derive(Debug)]
pub struct UtteranceVad {
    rms_threshold: f64,
    silence_bytes_limit: usize,
    max_utterance_bytes: usize,
    preroll_max_bytes: usize,
    state: VadState,
    preroll: VecDeque<Vec<u8>>,
    preroll_bytes: usize,
    buffer: Vec<u8>,
    trailing_silence_bytes: usize,
}

impl UtteranceVad {
    pub fn new(
        rms_threshold: f64,
        silence_ms: u64,
        max_utterance_sec: f64,
        sample_rate: u32,
        channels: u16,
    ) -> Self {
        let bytes_per_sec = (sample_rate as usize) * (channels as usize) * 2;
        let silence_bytes_limit =
            (((silence_ms as f64) / 1000.0) * (bytes_per_sec as f64)).round() as usize;
        let max_utterance_bytes =
            (max_utterance_sec.max(0.1) * (bytes_per_sec as f64)).round() as usize;
        let preroll_max_bytes = (bytes_per_sec * PREROLL_MS) / 1000;
        Self {
            rms_threshold,
            silence_bytes_limit: silence_bytes_limit.max(2),
            max_utterance_bytes: max_utterance_bytes.max(2),
            preroll_max_bytes,
            state: VadState::WaitingForSpeech,
            preroll: VecDeque::new(),
            preroll_bytes: 0,
            buffer: Vec::new(),
            trailing_silence_bytes: 0,
        }
    }

    pub fn state(&self) -> VadState {
        self.state
    }

    pub fn reset(&mut self) {
        self.state = VadState::WaitingForSpeech;
        self.preroll.clear();
        self.preroll_bytes = 0;
        self.buffer.clear();
        self.trailing_silence_bytes = 0;
    }

    /// Feed a PCM frame. Returns `Some(utterance_pcm)` once an utterance completes
    /// (either via trailing silence or reaching `max_utterance_sec`).
    pub fn push_frame(&mut self, pcm: &[u8]) -> Option<Vec<u8>> {
        if pcm.is_empty() {
            return None;
        }
        let rms = compute_pcm16_rms(pcm);
        let is_speech = rms >= self.rms_threshold;

        match self.state {
            VadState::WaitingForSpeech => {
                if is_speech {
                    self.state = VadState::Collecting;
                    self.buffer.clear();
                    for pre in self.preroll.drain(..) {
                        self.buffer.extend_from_slice(&pre);
                    }
                    self.preroll_bytes = 0;
                    self.buffer.extend_from_slice(pcm);
                    self.trailing_silence_bytes = 0;
                    if self.buffer.len() >= self.max_utterance_bytes {
                        return Some(self.finish_utterance());
                    }
                } else {
                    self.preroll_bytes += pcm.len();
                    self.preroll.push_back(pcm.to_vec());
                    while self.preroll_bytes > self.preroll_max_bytes {
                        if let Some(old) = self.preroll.pop_front() {
                            self.preroll_bytes = self.preroll_bytes.saturating_sub(old.len());
                        } else {
                            break;
                        }
                    }
                }
                None
            }
            VadState::Collecting => {
                self.buffer.extend_from_slice(pcm);
                if is_speech {
                    self.trailing_silence_bytes = 0;
                } else {
                    self.trailing_silence_bytes += pcm.len();
                }

                if self.trailing_silence_bytes >= self.silence_bytes_limit
                    || self.buffer.len() >= self.max_utterance_bytes
                {
                    return Some(self.finish_utterance());
                }
                None
            }
        }
    }

    pub(super) fn at_limit(&self, pcm: &[u8]) -> bool {
        pcm.len() >= self.max_utterance_bytes
    }

    fn finish_utterance(&mut self) -> Vec<u8> {
        self.state = VadState::WaitingForSpeech;
        self.trailing_silence_bytes = 0;
        self.preroll.clear();
        self.preroll_bytes = 0;
        std::mem::take(&mut self.buffer)
    }
}

/// Linear resampler for mono s16le PCM (e.g. OpenAI TTS 24 kHz -> 16 kHz).
fn resample_mono_s16le(input_bytes: &[u8], src_rate: u32, dst_rate: u32) -> Vec<u8> {
    if src_rate == dst_rate || input_bytes.len() < 4 || src_rate == 0 || dst_rate == 0 {
        return input_bytes.to_vec();
    }
    let samples: Vec<i16> = input_bytes
        .as_chunks::<2>()
        .0
        .iter()
        .map(|c| i16::from_le_bytes(*c))
        .collect();
    let ratio = (src_rate as f64) / (dst_rate as f64);
    let out_len = ((samples.len() as f64) / ratio).floor() as usize;
    let mut out = Vec::with_capacity(out_len * 2);
    for i in 0..out_len {
        let src_pos = (i as f64) * ratio;
        let idx = src_pos.floor() as usize;
        let frac = src_pos - (idx as f64);
        let s0 = samples[idx] as f64;
        let s1 = samples.get(idx + 1).copied().unwrap_or(samples[idx]) as f64;
        let interp = (s0 + (s1 - s0) * frac)
            .round()
            .clamp(i16::MIN as f64, i16::MAX as f64) as i16;
        out.extend_from_slice(&interp.to_le_bytes());
    }
    out
}

fn detect_pcm_rate_from_content_type(content_type: Option<&str>) -> u32 {
    if let Some(ct) = content_type {
        for part in ct.split(';') {
            let trimmed = part.trim();
            if let Some(val) = trimmed
                .strip_prefix("rate=")
                .or_else(|| trimmed.strip_prefix("RATE="))
                && let Ok(rate) = val.trim().parse::<u32>()
                && (8_000..=48_000).contains(&rate)
            {
                return rate;
            }
        }
    }
    DEFAULT_OPENAI_TTS_PCM_RATE
}

pub(super) async fn transcribe(
    config: &AppConfig,
    dotenv_path: Option<&std::path::Path>,
    http: &reqwest::Client,
    utterance_pcm: &[u8],
) -> Result<String, String> {
    let mp = &config.backends.modular_pipeline;
    let wav = wrap_pcm_as_wav(
        utterance_pcm,
        config.pipewire.sample_rate,
        config.pipewire.channels,
    );
    let stt_url = join_endpoint(&mp.stt_base_url, "/audio/transcriptions");
    let part = Part::bytes(wav)
        .file_name("utterance.wav")
        .mime_str("audio/wav")
        .map_err(|e| format!("failed to construct STT multipart payload: {e}"))?;
    let form = Form::new()
        .text("model", mp.stt_model.clone())
        .part("file", part);

    let mut stt_req = http.post(&stt_url).multipart(form);
    if let Some(key) = resolve_optional_secret(&mp.stt_api_key_env, dotenv_path) {
        stt_req = stt_req.bearer_auth(key);
    }
    let stt_resp = stt_req
        .send()
        .await
        .map_err(|e| format!("STT request to {stt_url} failed: {e}"))?;
    if !stt_resp.status().is_success() {
        let status = stt_resp.status();
        let body = stt_resp.text().await.unwrap_or_default();
        return Err(format!("STT endpoint returned {status}: {body}"));
    }
    let stt_body = stt_resp
        .text()
        .await
        .map_err(|e| format!("failed reading STT response body: {e}"))?;
    Ok(stt_body)
}

fn join_endpoint(base_url: &str, suffix: &str) -> String {
    format!(
        "{}/{}",
        base_url.trim_end_matches('/'),
        suffix.trim_start_matches('/')
    )
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ChatMessage {
    role: String,
    content: String,
}

#[derive(Debug, Deserialize)]
pub(super) struct SttResponse {
    pub(super) text: String,
}

#[derive(Debug, Deserialize)]
struct ChatCompletionResponse {
    choices: Vec<ChatChoice>,
}

#[derive(Debug, Deserialize)]
struct ChatChoice {
    message: ChatChoiceMessage,
}

#[derive(Debug, Deserialize)]
struct ChatChoiceMessage {
    content: Option<String>,
}

struct PipelineState {
    events: Option<mpsc::Sender<BackendEvent>>,
    call_active: bool,
    muted: bool,
    busy: bool,
    vad: UtteranceVad,
    history: Vec<ChatMessage>,
    turn_task: Option<JoinHandle<()>>,
}

pub struct ModularPipelineBackend {
    config: AppConfig,
    dotenv_path: Option<PathBuf>,
    http: reqwest::Client,
    state: Arc<Mutex<PipelineState>>,
}

impl ModularPipelineBackend {
    pub fn new(config: AppConfig, dotenv_path: Option<PathBuf>) -> Self {
        let mp = &config.backends.modular_pipeline;
        let vad = UtteranceVad::new(
            mp.vad_rms_threshold,
            mp.vad_silence_ms,
            mp.max_utterance_sec,
            config.pipewire.sample_rate,
            config.pipewire.channels,
        );
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .build()
            .expect("failed to build reqwest client");
        Self {
            config,
            dotenv_path,
            http,
            state: Arc::new(Mutex::new(PipelineState {
                events: None,
                call_active: false,
                muted: false,
                busy: false,
                vad,
                history: Vec::new(),
                turn_task: None,
            })),
        }
    }

    async fn run_turn(
        config: AppConfig,
        dotenv_path: Option<PathBuf>,
        http: reqwest::Client,
        state: Arc<Mutex<PipelineState>>,
        utterance_pcm: Vec<u8>,
        events: Option<mpsc::Sender<BackendEvent>>,
    ) {
        let result = Self::execute_pipeline(
            &config,
            dotenv_path.as_deref(),
            &http,
            &state,
            &utterance_pcm,
            events.as_ref(),
        )
        .await;

        let mut guard = state.lock().await;
        guard.busy = false;
        guard.vad.reset();
        let still_active = guard.call_active;
        drop(guard);

        if let Err(err) = result {
            warn!(%err, "Modular pipeline turn failed");
            if let Some(tx) = &events {
                let _ = tx
                    .send(BackendEvent::Error {
                        code: "pipeline_error".to_string(),
                        message: err,
                    })
                    .await;
            }
        }

        if still_active && let Some(tx) = &events {
            let _ = tx
                .send(BackendEvent::State {
                    state: SessionState::Listening,
                    reason: None,
                })
                .await;
        }
    }

    async fn execute_pipeline(
        config: &AppConfig,
        dotenv_path: Option<&std::path::Path>,
        http: &reqwest::Client,
        state: &Arc<Mutex<PipelineState>>,
        utterance_pcm: &[u8],
        events: Option<&mpsc::Sender<BackendEvent>>,
    ) -> Result<(), String> {
        let mp = &config.backends.modular_pipeline;

        // 1. Speech-to-Text (/audio/transcriptions)
        let stt_body = transcribe(config, dotenv_path, http, utterance_pcm).await?;
        let transcript = serde_json::from_str::<SttResponse>(&stt_body)
            .map(|r| r.text)
            .unwrap_or(stt_body)
            .trim()
            .to_string();

        if transcript.is_empty() {
            debug!("STT returned empty transcript; returning to listening");
            return Ok(());
        }
        info!(chars = transcript.len(), "STT transcription complete");

        // 2. LLM (/chat/completions)
        let messages = {
            let guard = state.lock().await;
            let mut msgs = Vec::with_capacity(guard.history.len() + 2);
            if !mp.system_prompt.trim().is_empty() {
                msgs.push(ChatMessage {
                    role: "system".to_string(),
                    content: mp.system_prompt.clone(),
                });
            }
            msgs.extend(guard.history.iter().cloned());
            msgs.push(ChatMessage {
                role: "user".to_string(),
                content: transcript.clone(),
            });
            msgs
        };

        let llm_url = join_endpoint(&mp.llm_base_url, "/chat/completions");
        let llm_payload = serde_json::json!({
            "model": mp.llm_model,
            "messages": messages,
        });
        let mut llm_req = http.post(&llm_url).json(&llm_payload);
        if let Some(key) = resolve_optional_secret(&mp.llm_api_key_env, dotenv_path) {
            llm_req = llm_req.bearer_auth(key);
        }
        let llm_resp = llm_req
            .send()
            .await
            .map_err(|e| format!("LLM request to {llm_url} failed: {e}"))?;
        if !llm_resp.status().is_success() {
            let status = llm_resp.status();
            let body = llm_resp.text().await.unwrap_or_default();
            return Err(format!("LLM endpoint returned {status}: {body}"));
        }
        let completion: ChatCompletionResponse = llm_resp
            .json()
            .await
            .map_err(|e| format!("invalid LLM response JSON: {e}"))?;
        let reply = completion
            .choices
            .into_iter()
            .next()
            .and_then(|c| c.message.content)
            .unwrap_or_default()
            .trim()
            .to_string();

        if reply.is_empty() {
            debug!("LLM returned empty reply; returning to listening");
            return Ok(());
        }
        info!(chars = reply.len(), "LLM reply complete");

        // Update rolling conversation history.
        {
            let mut guard = state.lock().await;
            guard.history.push(ChatMessage {
                role: "user".to_string(),
                content: transcript,
            });
            guard.history.push(ChatMessage {
                role: "assistant".to_string(),
                content: reply.clone(),
            });
            if guard.history.len() > MAX_HISTORY_MESSAGES {
                let excess = guard.history.len() - MAX_HISTORY_MESSAGES;
                guard.history.drain(0..excess);
            }
        }

        // 3. Text-to-Speech (/audio/speech with response_format=pcm)
        if let Some(tx) = events {
            let _ = tx
                .send(BackendEvent::State {
                    state: SessionState::Speaking,
                    reason: None,
                })
                .await;
        }

        let tts_url = join_endpoint(&mp.tts_base_url, "/audio/speech");
        let tts_payload = serde_json::json!({
            "model": mp.tts_model,
            "voice": mp.tts_voice,
            "input": reply,
            "response_format": "pcm",
        });
        let mut tts_req = http.post(&tts_url).json(&tts_payload);
        if let Some(key) = resolve_optional_secret(&mp.tts_api_key_env, dotenv_path) {
            tts_req = tts_req.bearer_auth(key);
        }
        let mut tts_resp = tts_req
            .send()
            .await
            .map_err(|e| format!("TTS request to {tts_url} failed: {e}"))?;
        if !tts_resp.status().is_success() {
            let status = tts_resp.status();
            let body = tts_resp.text().await.unwrap_or_default();
            return Err(format!("TTS endpoint returned {status}: {body}"));
        }

        let src_rate = detect_pcm_rate_from_content_type(
            tts_resp
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
        );
        let dst_rate = config.pipewire.sample_rate;
        let frame_bytes = config.pipewire.frame_bytes();
        let frame_interval = Duration::from_millis(u64::from(config.pipewire.frame_ms));

        let mut pending_in = Vec::<u8>::new();
        let mut pending_out = Vec::<u8>::new();
        let mut sent_frames: usize = 0;

        while let Some(chunk) = tts_resp
            .chunk()
            .await
            .map_err(|e| format!("TTS stream error: {e}"))?
        {
            pending_in.extend_from_slice(&chunk);
            // Keep an aligned number of bytes before resampling (6 bytes = 3 samples for 24k->16k).
            let align = if src_rate == dst_rate { 2 } else { 6 };
            let usable = (pending_in.len() / align) * align;
            if usable == 0 {
                continue;
            }
            let slice: Vec<u8> = pending_in.drain(..usable).collect();
            let converted = resample_mono_s16le(&slice, src_rate, dst_rate);
            pending_out.extend_from_slice(&converted);

            while pending_out.len() >= frame_bytes {
                let frame: Vec<u8> = pending_out.drain(..frame_bytes).collect();
                if let Some(tx) = events
                    && tx.send(BackendEvent::DownlinkPcm(frame)).await.is_err()
                {
                    return Ok(());
                }
                sent_frames += 1;
                if sent_frames > TTS_PREBUFFER_FRAMES {
                    tokio::time::sleep(frame_interval).await;
                }
            }
        }

        // Flush remaining samples padded to a full frame.
        if pending_in.len() >= 2 {
            let even = (pending_in.len() / 2) * 2;
            let converted = resample_mono_s16le(&pending_in[..even], src_rate, dst_rate);
            pending_out.extend_from_slice(&converted);
        }
        if !pending_out.is_empty() {
            while pending_out.len() >= frame_bytes {
                let frame: Vec<u8> = pending_out.drain(..frame_bytes).collect();
                if let Some(tx) = events
                    && tx.send(BackendEvent::DownlinkPcm(frame)).await.is_err()
                {
                    return Ok(());
                }
                sent_frames += 1;
                if sent_frames > TTS_PREBUFFER_FRAMES {
                    tokio::time::sleep(frame_interval).await;
                }
            }
            if !pending_out.is_empty() {
                pending_out.resize(frame_bytes, 0);
                if let Some(tx) = events {
                    let _ = tx.send(BackendEvent::DownlinkPcm(pending_out)).await;
                }
            }
        }

        Ok(())
    }
}

impl VoiceBackend for ModularPipelineBackend {
    fn name(&self) -> &'static str {
        "modular-pipeline"
    }

    fn start(&self, events: mpsc::Sender<BackendEvent>) -> BoxFuture<'_, Result<(), BackendError>> {
        Box::pin(async move {
            let mut guard = self.state.lock().await;
            guard.events = Some(events);
            Ok(())
        })
    }

    fn start_call(&self) -> BoxFuture<'_, Result<(), BackendError>> {
        Box::pin(async move {
            let mut guard = self.state.lock().await;
            if guard.call_active {
                return Ok(());
            }
            if let Some(prev) = guard.turn_task.take() {
                prev.abort();
            }
            guard.call_active = true;
            guard.busy = false;
            guard.vad.reset();
            guard.history.clear();
            let events = guard.events.clone();
            drop(guard);

            if let Some(tx) = events {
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
            let mut guard = self.state.lock().await;
            if let Some(task) = guard.turn_task.take() {
                task.abort();
            }
            guard.call_active = false;
            guard.busy = false;
            guard.vad.reset();
            guard.history.clear();
            let events = guard.events.clone();
            drop(guard);

            if let Some(tx) = events {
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
            let mut guard = self.state.lock().await;
            if !guard.call_active || guard.muted || guard.busy {
                return Ok(());
            }
            if let Some(utterance) = guard.vad.push_frame(&pcm) {
                guard.busy = true;
                let events = guard.events.clone();
                let cfg = self.config.clone();
                let dotenv = self.dotenv_path.clone();
                let http = self.http.clone();
                let state = Arc::clone(&self.state);
                guard.turn_task = Some(tokio::spawn(async move {
                    Self::run_turn(cfg, dotenv, http, state, utterance, events).await;
                }));
            }
            Ok(())
        })
    }

    fn set_muted(&self, muted: bool) -> BoxFuture<'_, Result<(), BackendError>> {
        Box::pin(async move {
            let mut guard = self.state.lock().await;
            guard.muted = muted;
            if muted {
                guard.vad.reset();
            }
            Ok(())
        })
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let mut guard = self.state.lock().await;
            if let Some(task) = guard.turn_task.take() {
                task.abort();
            }
            guard.call_active = false;
            guard.busy = false;
            guard.vad.reset();
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_frame(sample_val: i16, samples: usize) -> Vec<u8> {
        let mut buf = Vec::with_capacity(samples * 2);
        for _ in 0..samples {
            buf.extend_from_slice(&sample_val.to_le_bytes());
        }
        buf
    }

    #[test]
    fn wav_header_is_valid_pcm_s16le() {
        let pcm = make_frame(500, 320); // 640 bytes (20 ms @ 16 kHz mono)
        let wav = wrap_pcm_as_wav(&pcm, 16_000, 1);
        assert_eq!(wav.len(), 44 + 640);
        assert_eq!(&wav[0..4], b"RIFF");
        assert_eq!(u32::from_le_bytes(wav[4..8].try_into().unwrap()), 36 + 640);
        assert_eq!(&wav[8..12], b"WAVE");
        assert_eq!(&wav[12..16], b"fmt ");
        assert_eq!(u32::from_le_bytes(wav[16..20].try_into().unwrap()), 16);
        assert_eq!(u16::from_le_bytes(wav[20..22].try_into().unwrap()), 1);
        assert_eq!(u16::from_le_bytes(wav[22..24].try_into().unwrap()), 1);
        assert_eq!(u32::from_le_bytes(wav[24..28].try_into().unwrap()), 16_000);
        assert_eq!(u32::from_le_bytes(wav[28..32].try_into().unwrap()), 32_000);
        assert_eq!(u16::from_le_bytes(wav[32..34].try_into().unwrap()), 2);
        assert_eq!(u16::from_le_bytes(wav[34..36].try_into().unwrap()), 16);
        assert_eq!(&wav[36..40], b"data");
        assert_eq!(u32::from_le_bytes(wav[40..44].try_into().unwrap()), 640);
        assert_eq!(&wav[44..], pcm.as_slice());
    }

    #[test]
    fn vad_collects_utterance_and_flushes_after_trailing_silence() {
        // 16 kHz mono: 20 ms frame = 320 samples = 640 bytes; 60 ms silence = 3 frames.
        let mut vad = UtteranceVad::new(400.0, 60, 5.0, 16_000, 1);
        let quiet = make_frame(10, 320);
        let loud = make_frame(1000, 320);

        assert_eq!(vad.state(), VadState::WaitingForSpeech);
        // Pre-roll quiet frame does not start collecting.
        assert!(vad.push_frame(&quiet).is_none());
        assert_eq!(vad.state(), VadState::WaitingForSpeech);

        // Speech starts collecting and includes the pre-roll frame.
        assert!(vad.push_frame(&loud).is_none());
        assert_eq!(vad.state(), VadState::Collecting);
        assert!(vad.push_frame(&loud).is_none());

        // Trailing silence frames: 1st and 2nd keep collecting, 3rd (60 ms) flushes.
        assert!(vad.push_frame(&quiet).is_none());
        assert!(vad.push_frame(&quiet).is_none());
        let utterance = vad
            .push_frame(&quiet)
            .expect("utterance should flush after 60 ms silence");
        // 1 pre-roll + 2 loud + 3 trailing quiet = 6 frames * 640 bytes
        assert_eq!(utterance.len(), 6 * 640);
        assert_eq!(vad.state(), VadState::WaitingForSpeech);
    }

    #[test]
    fn vad_flushes_at_max_utterance_duration() {
        // 0.1s max utterance = 5 frames of 20 ms.
        let mut vad = UtteranceVad::new(400.0, 500, 0.1, 16_000, 1);
        let loud = make_frame(1200, 320);

        for _ in 0..4 {
            assert!(vad.push_frame(&loud).is_none());
        }
        let utterance = vad
            .push_frame(&loud)
            .expect("utterance should flush at max duration");
        assert_eq!(utterance.len(), 5 * 640);
        assert_eq!(vad.state(), VadState::WaitingForSpeech);
    }

    #[test]
    fn resamples_24k_to_16k_proportionally() {
        let input = make_frame(1000, 240); // 10 ms @ 24 kHz
        let output = resample_mono_s16le(&input, 24_000, 16_000);
        assert_eq!(output.len(), 160 * 2); // 10 ms @ 16 kHz
        for chunk in output.as_chunks::<2>().0 {
            let sample = i16::from_le_bytes(*chunk);
            assert_eq!(sample, 1000);
        }
    }
    #[tokio::test]
    async fn modular_accepts_plain_text_and_continues_listening() {
        use axum::{Json, Router, routing::post};
        use serde_json::{Value, json};
        use std::sync::atomic::{AtomicUsize, Ordering};
        let count = Arc::new(AtomicUsize::new(0));
        let turns = count.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new()
            .route("/audio/transcriptions", post(|| async { "plain speech" }))
            .route(
                "/chat/completions",
                post(move |Json(body): Json<Value>| {
                    let count = count.clone();
                    async move {
                        assert_eq!(
                            body["messages"].as_array().unwrap().last().unwrap()["content"],
                            "plain speech"
                        );
                        count.fetch_add(1, Ordering::Relaxed);
                        Json(json!({"choices":[{"message":{"content":"ok"}}]}))
                    }
                }),
            )
            .route("/audio/speech", post(|| async { vec![0u8; 640] }));
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut cfg = AppConfig::default();
        let mp = &mut cfg.backends.modular_pipeline;
        mp.stt_base_url = url.clone();
        mp.llm_base_url = url.clone();
        mp.tts_base_url = url;
        mp.stt_api_key_env = String::new();
        mp.tts_api_key_env = String::new();
        mp.llm_api_key_env = String::new();
        mp.vad_silence_ms = 20;
        let backend = ModularPipelineBackend::new(cfg, None);
        let (tx, mut rx) = mpsc::channel(16);
        backend.start(tx).await.unwrap();
        backend.start_call().await.unwrap();
        rx.recv().await.unwrap();
        for turn in 1..=2 {
            backend
                .send_uplink_pcm(make_frame(1000, 320))
                .await
                .unwrap();
            backend.send_uplink_pcm(make_frame(0, 320)).await.unwrap();
            loop {
                match tokio::time::timeout(Duration::from_secs(3), rx.recv())
                    .await
                    .unwrap()
                    .unwrap()
                {
                    BackendEvent::State {
                        state: SessionState::Listening,
                        ..
                    } => break,
                    BackendEvent::Error { message, .. } => panic!("{message}"),
                    _ => {}
                }
            }
            assert_eq!(turns.load(Ordering::Relaxed), turn);
        }
    }
}
