//! One utterance per activation. Only a confirmed MCP receipt earns the success cue.
use std::path::PathBuf;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;
use uuid::Uuid;

use super::{
    BackendError, BackendEvent, BoxFuture, VoiceBackend,
    modular::{self, SttResponse, UtteranceVad},
    t3_mcp,
};
use crate::config::AppConfig;

pub struct T3Backend {
    config: Arc<AppConfig>,
    dotenv: Option<PathBuf>,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    events: Option<mpsc::Sender<BackendEvent>>,
    muted: bool,
    call: Option<Call>,
}

struct Call {
    id: Uuid,
    vad: UtteranceVad,
    pending: Arc<AtomicBool>,
    worker: Option<JoinHandle<()>>,
}

impl Drop for Call {
    fn drop(&mut self) {
        self.pending.store(false, Ordering::Release);
        if let Some(worker) = &self.worker {
            worker.abort();
        }
    }
}

impl T3Backend {
    pub fn new(config: AppConfig, dotenv: Option<PathBuf>) -> Self {
        Self {
            config: Arc::new(config),
            dotenv,
            state: Mutex::default(),
        }
    }
}

fn task_text(body: &str) -> Result<String> {
    let response: SttResponse = serde_json::from_str(body)
        .map_err(|_| anyhow::anyhow!("Expected JSON transcription with text"))?;
    let words: String = response
        .text
        .chars()
        .filter(|c| c.is_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect();
    ensure!(
        !matches!(
            words.as_str(),
            "" | "heyt3" | "heyteethree" | "heytthree" | "heytee3"
        ),
        "No task heard"
    );
    Ok(response.text)
}

async fn submit(
    cfg: &AppConfig,
    dotenv: Option<PathBuf>,
    pcm: Vec<u8>,
    id: Uuid,
    pending: Arc<AtomicBool>,
) -> Result<()> {
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .context("Cannot initialize speech client")?;
    let body = modular::transcribe(cfg, dotenv.as_deref(), &http, &pcm)
        .await
        .map_err(|_| anyhow::anyhow!("Transcription failed. Check STT endpoint and credentials"))?;
    let text = task_text(&body)?;
    t3_mcp::launch(&cfg.backends.t3_thread, &text, id, || {
        pending.swap(false, Ordering::AcqRel)
    })
    .await
}

impl VoiceBackend for T3Backend {
    fn name(&self) -> &'static str {
        crate::config::BackendKind::T3Thread.as_str()
    }

    fn start(&self, events: mpsc::Sender<BackendEvent>) -> BoxFuture<'_, Result<(), BackendError>> {
        Box::pin(async move {
            self.state.lock().await.events = Some(events);
            Ok(())
        })
    }

    fn start_call(&self) -> BoxFuture<'_, Result<(), BackendError>> {
        self.start_call_with_id(Uuid::new_v4())
    }

    fn start_call_with_id(&self, id: Uuid) -> BoxFuture<'_, Result<(), BackendError>> {
        Box::pin(async move {
            let mut state = self.state.lock().await;
            if state.muted || state.call.is_some() {
                return Err(BackendError::Unavailable("Muted or busy".into()));
            }
            t3_mcp::ready(&self.config.backends.t3_thread)
                .map_err(|err| BackendError::Auth(err.to_string()))?;
            let mp = &self.config.backends.modular_pipeline;
            let audio = &self.config.pipewire;
            state.call = Some(Call {
                id,
                vad: UtteranceVad::new(
                    mp.vad_rms_threshold,
                    mp.vad_silence_ms,
                    mp.max_utterance_sec,
                    audio.sample_rate,
                    audio.channels,
                ),
                pending: Arc::new(AtomicBool::new(true)),
                worker: None,
            });
            Ok(())
        })
    }

    fn stop_call(&self, _: String) -> BoxFuture<'_, Result<(), BackendError>> {
        Box::pin(async move {
            self.state.lock().await.call = None;
            Ok(())
        })
    }

    fn send_uplink_pcm(&self, pcm: Vec<u8>) -> BoxFuture<'_, Result<(), BackendError>> {
        Box::pin(async move {
            let mut state = self.state.lock().await;
            let State {
                call: Some(call),
                events: Some(events),
                ..
            } = &mut *state
            else {
                return Ok(());
            };
            if call.worker.is_some() {
                return Ok(());
            }
            let Some(audio) = call.vad.push_frame(&pcm) else {
                return Ok(());
            };
            let truncated = call.vad.at_limit(&audio);
            let events = events.clone();
            let call_id = call.id;
            let pending = call.pending.clone();
            let cfg = self.config.clone();
            let dotenv = self.dotenv.clone();
            call.worker = Some(tokio::spawn(async move {
                if events
                    .send(BackendEvent::TaskProcessing(call_id))
                    .await
                    .is_err()
                {
                    return;
                }
                let result = if truncated {
                    Err("Task exceeded recording limit".into())
                } else {
                    submit(&cfg, dotenv, audio, call_id, pending)
                        .await
                        .map_err(|e| format!("{e:#}"))
                };
                let _ = events
                    .send(BackendEvent::TaskFinished { call_id, result })
                    .await;
            }));
            Ok(())
        })
    }

    fn set_muted(&self, muted: bool) -> BoxFuture<'_, Result<(), BackendError>> {
        Box::pin(async move {
            let mut state = self.state.lock().await;
            state.muted = muted;
            if muted {
                state.call = None;
            }
            Ok(())
        })
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            *self.state.lock().await = State::default();
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_json_tasks() {
        for body in [
            "",
            "empty",
            "{}",
            r#"{"text":"  "}"#,
            r#"{"text":"HEY, T3!"}"#,
            r#"{"text":"Hey tee three."}"#,
        ] {
            assert!(task_text(body).is_err());
        }
        assert_eq!(
            task_text(r#"{"text":"Test Hey T3"}"#).unwrap(),
            "Test Hey T3"
        );
    }
}
