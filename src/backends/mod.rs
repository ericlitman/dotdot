pub mod browser_call;
pub mod chatgpt_dot;
pub mod modular;
pub mod muse_gadget;
mod proactive_watcher;

use std::collections::HashMap;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;

use thiserror::Error;
use tokio::sync::mpsc;

use crate::config::{AppConfig, BackendKind};
use crate::protocol::SessionState;

#[derive(Debug, Error)]
pub enum BackendError {
    #[error("authentication required: {0}")]
    Auth(String),
    #[error("backend unavailable: {0}")]
    Unavailable(String),
    #[error("backend error: {0}")]
    Runtime(String),
}

#[derive(Debug, Clone)]
pub enum BackendEvent {
    DownlinkPcm(Vec<u8>),
    State {
        state: SessionState,
        reason: Option<String>,
    },
    Earcon(String),
    Error {
        code: String,
        message: String,
    },
    /// Reserved for the bridge to mark the end of a call in the backend event queue.
    Fence(u64),
    ProactiveCall {
        device_id: String,
        prompt: String,
    },
}

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub trait VoiceBackend: Send + Sync {
    fn name(&self) -> &'static str;
    fn start(&self, events: mpsc::Sender<BackendEvent>) -> BoxFuture<'_, Result<(), BackendError>>;
    fn start_call(&self) -> BoxFuture<'_, Result<(), BackendError>>;
    fn start_wake_word_call(&self) -> BoxFuture<'_, Result<(), BackendError>> {
        self.start_call()
    }
    fn start_proactive_call(
        &self,
        _prompt: Option<String>,
    ) -> BoxFuture<'_, Result<(), BackendError>> {
        self.start_call()
    }
    fn stop_call(&self, reason: String) -> BoxFuture<'_, Result<(), BackendError>>;
    /// Forwards one uplink PCM frame and reports whether the call accepted it instead of
    /// discarding it.
    fn send_uplink_pcm(&self, pcm: Vec<u8>) -> BoxFuture<'_, Result<bool, BackendError>>;
    fn set_muted(&self, muted: bool) -> BoxFuture<'_, Result<(), BackendError>>;
    fn shutdown(&self) -> BoxFuture<'_, ()>;
}

pub fn create_backend_for_kind(
    kind: BackendKind,
    config: AppConfig,
    dotenv_path: Option<PathBuf>,
) -> Arc<dyn VoiceBackend> {
    match kind {
        BackendKind::ChatgptDotCall => Arc::new(chatgpt_dot::ChatGptDotBackend::new(config)),
        BackendKind::MuseGadgetCall => {
            Arc::new(muse_gadget::MuseGadgetBackend::new(config, dotenv_path))
        }
        BackendKind::ModularPipeline => {
            Arc::new(modular::ModularPipelineBackend::new(config, dotenv_path))
        }
    }
}

pub fn create_backend(config: AppConfig, dotenv_path: Option<PathBuf>) -> Arc<dyn VoiceBackend> {
    create_backend_for_kind(config.bridge.backend, config, dotenv_path)
}

/// Instantiate each backend used by a call route or the ChatGPT message watcher.
pub fn create_backends(
    config: &AppConfig,
    dotenv_path: Option<PathBuf>,
) -> HashMap<BackendKind, Arc<dyn VoiceBackend>> {
    let mut map = HashMap::new();
    for kind in config.active_backends() {
        map.insert(
            kind,
            create_backend_for_kind(kind, config.clone(), dotenv_path.clone()),
        );
    }
    map
}
