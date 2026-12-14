use std::collections::HashMap;
use std::process::Stdio;
use std::sync::Arc;

use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::config::PipeWireConfig;

#[derive(Debug, Error)]
pub enum PipeWireError {
    #[error("PipeWire command `{cmd}` failed: {detail}")]
    Command { cmd: String, detail: String },
    #[error("PipeWire bus not set up")]
    NotReady,
    #[error("PipeWire audio I/O error: {0}")]
    Io(#[from] std::io::Error),
}

pub struct PipeWireBus {
    cfg: PipeWireConfig,
    loaded_modules: Vec<u32>,
    playback_child: Option<Child>,
    playback_stdin: Option<ChildStdin>,
    capture_child: Option<Child>,
    capture_task: Option<JoinHandle<()>>,
}

impl PipeWireBus {
    pub fn new(cfg: PipeWireConfig) -> Self {
        Self {
            cfg,
            loaded_modules: Vec::new(),
            playback_child: None,
            playback_stdin: None,
            capture_child: None,
            capture_task: None,
        }
    }

    pub fn config(&self) -> &PipeWireConfig {
        &self.cfg
    }

    /// Environment variables to bind Chrome exclusively to our virtual mic & speaker nodes.
    pub fn browser_audio_env(&self) -> HashMap<String, String> {
        let mut env = HashMap::new();
        env.insert("PULSE_SOURCE".to_string(), self.cfg.mic_source.clone());
        env.insert("PULSE_SINK".to_string(), self.cfg.spk_sink.clone());
        env
    }

    /// Idempotently create virtual PipeWire nodes without ever touching default desktop audio.
    pub async fn setup(&mut self) -> Result<(), PipeWireError> {
        self.ensure_null_sink(&self.cfg.mic_sink.clone(), "dotdot_Virtual_Mic_Sink")
            .await?;
        self.ensure_remap_source(
            &self.cfg.mic_source.clone(),
            &format!("{}.monitor", self.cfg.mic_sink),
            "dotdot_Virtual_Mic",
        )
        .await?;
        self.ensure_null_sink(&self.cfg.spk_sink.clone(), "dotdot_Virtual_Speaker")
            .await?;
        info!(
            mic_sink = %self.cfg.mic_sink,
            mic_source = %self.cfg.mic_source,
            spk_sink = %self.cfg.spk_sink,
            "Isolated PipeWire virtual audio bus ready"
        );
        Ok(())
    }

    async fn pactl(&self, args: &[&str]) -> Result<String, PipeWireError> {
        let out = Command::new("pactl")
            .args(args)
            .output()
            .await
            .map_err(|e| PipeWireError::Command {
                cmd: format!("pactl {}", args.join(" ")),
                detail: e.to_string(),
            })?;
        if !out.status.success() {
            return Err(PipeWireError::Command {
                cmd: format!("pactl {}", args.join(" ")),
                detail: String::from_utf8_lossy(&out.stderr).trim().to_string(),
            });
        }
        Ok(String::from_utf8_lossy(&out.stdout).to_string())
    }

    async fn node_exists(&self, list_kind: &str, name: &str) -> Result<bool, PipeWireError> {
        let out = self.pactl(&["list", "short", list_kind]).await?;
        Ok(out
            .lines()
            .any(|line| line.split_whitespace().nth(1) == Some(name)))
    }

    async fn ensure_null_sink(&mut self, name: &str, desc: &str) -> Result<(), PipeWireError> {
        if self.node_exists("sinks", name).await? {
            debug!(sink = name, "Virtual null sink already exists");
            return Ok(());
        }
        let arg_name = format!("sink_name={name}");
        let arg_props = format!("sink_properties=device.description={desc}");
        let arg_rate = format!("rate={}", self.cfg.sample_rate);
        let arg_ch = format!("channels={}", self.cfg.channels);
        let out = self
            .pactl(&[
                "load-module",
                "module-null-sink",
                &arg_name,
                &arg_props,
                &arg_rate,
                &arg_ch,
            ])
            .await?;
        if let Ok(id) = out.trim().parse::<u32>() {
            self.loaded_modules.push(id);
        }
        Ok(())
    }

    async fn ensure_remap_source(
        &mut self,
        source_name: &str,
        master: &str,
        desc: &str,
    ) -> Result<(), PipeWireError> {
        if self.node_exists("sources", source_name).await? {
            debug!(source = source_name, "Virtual remap source already exists");
            return Ok(());
        }
        let arg_name = format!("source_name={source_name}");
        let arg_master = format!("master={master}");
        let arg_props = format!("source_properties=device.description={desc}");
        let out = self
            .pactl(&[
                "load-module",
                "module-remap-source",
                &arg_name,
                &arg_master,
                &arg_props,
            ])
            .await?;
        if let Ok(id) = out.trim().parse::<u32>() {
            self.loaded_modules.push(id);
        }
        Ok(())
    }

    /// Start streaming uplink PCM into `mic_sink` and capturing downlink PCM from `spk_sink.monitor`.
    pub async fn start_streams(&mut self) -> Result<mpsc::Receiver<Vec<u8>>, PipeWireError> {
        self.stop_streams().await;

        let mut pb = Command::new("pacat")
            .args([
                "--playback",
                "-d",
                &self.cfg.mic_sink,
                "--raw",
                &format!("--rate={}", self.cfg.sample_rate),
                &format!("--channels={}", self.cfg.channels),
                "--format=s16le",
                "--latency-msec=20",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        let pb_stdin = pb.stdin.take().ok_or_else(|| PipeWireError::Command {
            cmd: "pacat --playback".into(),
            detail: "stdin unavailable".into(),
        })?;
        self.playback_stdin = Some(pb_stdin);
        self.playback_child = Some(pb);

        let monitor = format!("{}.monitor", self.cfg.spk_sink);
        let cap = Command::new("pacat")
            .args([
                "--record",
                "-d",
                &monitor,
                "--raw",
                &format!("--rate={}", self.cfg.sample_rate),
                &format!("--channels={}", self.cfg.channels),
                "--format=s16le",
                "--latency-msec=20",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn();
        let mut cap = match cap {
            Ok(child) => child,
            Err(err) => {
                self.stop_streams().await;
                return Err(err.into());
            }
        };
        let stdout = cap.stdout.take();
        self.capture_child = Some(cap);
        let Some(mut cap_stdout) = stdout else {
            self.stop_streams().await;
            return Err(PipeWireError::Command {
                cmd: "pacat --record".into(),
                detail: "stdout unavailable".into(),
            });
        };

        let frame_bytes = self.cfg.frame_bytes();
        let (tx, rx) = mpsc::channel::<Vec<u8>>(64);
        self.capture_task = Some(tokio::spawn(async move {
            let mut buf = vec![0u8; frame_bytes];
            loop {
                match cap_stdout.read_exact(&mut buf).await {
                    Ok(_) => {
                        if tx.send(buf.clone()).await.is_err() {
                            break;
                        }
                    }
                    Err(err) => {
                        debug!(%err, "PipeWire capture stream ended");
                        break;
                    }
                }
            }
        }));

        Ok(rx)
    }

    pub async fn write_uplink(&mut self, pcm: &[u8]) -> Result<(), PipeWireError> {
        let Some(stdin) = self.playback_stdin.as_mut() else {
            return Err(PipeWireError::NotReady);
        };
        stdin.write_all(pcm).await?;
        Ok(())
    }

    pub async fn stop_streams(&mut self) {
        self.playback_stdin.take();
        if let Some(mut child) = self.playback_child.take() {
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
        if let Some(handle) = self.capture_task.take() {
            handle.abort();
        }
        if let Some(mut child) = self.capture_child.take() {
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
    }

    pub async fn teardown(&mut self) {
        self.stop_streams().await;
        let ids: Vec<u32> = self.loaded_modules.drain(..).rev().collect();
        for id in ids {
            let id_str = id.to_string();
            if let Err(err) = self.pactl(&["unload-module", &id_str]).await {
                warn!(module_id = id, %err, "Failed to unload PipeWire module");
            }
        }
    }
}

pub type SharedPipeWireBus = Arc<Mutex<PipeWireBus>>;
