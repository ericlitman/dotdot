pub mod browser_call;
pub mod chatgpt_dot;
pub mod modular;
pub mod muse_gadget;
pub mod t3_mcp;
mod t3_thread;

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
    TaskProcessing(uuid::Uuid),
    TaskFinished {
        call_id: uuid::Uuid,
        result: Result<(), String>,
    },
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
}

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub trait VoiceBackend: Send + Sync {
    fn name(&self) -> &'static str;
    fn start(&self, events: mpsc::Sender<BackendEvent>) -> BoxFuture<'_, Result<(), BackendError>>;
    fn start_call(&self) -> BoxFuture<'_, Result<(), BackendError>>;
    fn start_call_with_id(&self, _id: uuid::Uuid) -> BoxFuture<'_, Result<(), BackendError>> {
        self.start_call()
    }
    fn stop_call(&self, reason: String) -> BoxFuture<'_, Result<(), BackendError>>;
    fn send_uplink_pcm(&self, pcm: Vec<u8>) -> BoxFuture<'_, Result<(), BackendError>>;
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
        BackendKind::T3Thread => Arc::new(t3_thread::T3Backend::new(config, dotenv_path)),
        BackendKind::ModularPipeline => {
            Arc::new(modular::ModularPipelineBackend::new(config, dotenv_path))
        }
    }
}

pub fn create_backend(config: AppConfig, dotenv_path: Option<PathBuf>) -> Arc<dyn VoiceBackend> {
    create_backend_for_kind(config.bridge.backend, config, dotenv_path)
}

/// Instantiate every unique backend referenced by `bridge.backend` and `bridge.routes`.
pub fn create_backends(
    config: &AppConfig,
    dotenv_path: Option<PathBuf>,
) -> HashMap<BackendKind, Arc<dyn VoiceBackend>> {
    let mut map = HashMap::new();
    for kind in config.bridge.active_backends() {
        map.insert(
            kind,
            create_backend_for_kind(kind, config.clone(), dotenv_path.clone()),
        );
    }
    map
}
