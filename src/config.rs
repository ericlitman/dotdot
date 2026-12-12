use std::collections::HashMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use thiserror::Error;
use url::Url;

pub const DEFAULT_SAMPLE_RATE: u32 = 16_000;
pub const DEFAULT_CHANNELS: u16 = 1;
pub const DEFAULT_FRAME_MS: u32 = 20;

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("failed to read config file {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to parse TOML config: {0}")]
    Toml(#[from] toml::de::Error),
    #[error("invalid configuration: {0}")]
    Validation(String),
    #[error("missing required secret environment variable `{env_var}`{hint}")]
    SecretMissing { env_var: String, hint: String },
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default,
)]
#[serde(rename_all = "kebab-case")]
pub enum BackendKind {
    #[default]
    ChatgptDotCall,
    MuseGadgetCall,
    ModularPipeline,
}

impl BackendKind {
    /// Ordered list of supported voice backends (used by `dotdot init` and help output).
    pub fn all() -> &'static [Self] {
        &[
            Self::ChatgptDotCall,
            Self::MuseGadgetCall,
            Self::ModularPipeline,
        ]
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::ChatgptDotCall => "chatgpt-dot-call",
            Self::MuseGadgetCall => "muse-gadget-call",
            Self::ModularPipeline => "modular-pipeline",
        }
    }

    /// Short CLI/setup alias for this backend (e.g. `"dot"`, `"muse"`, `"modular"`).
    pub fn short_name(&self) -> &'static str {
        match self {
            Self::ChatgptDotCall => "dot",
            Self::MuseGadgetCall => "muse",
            Self::ModularPipeline => "modular",
        }
    }

    /// Human-friendly name shown in interactive setup and diagnostics.
    pub fn display_name(&self) -> &'static str {
        match self {
            Self::ChatgptDotCall => "ChatGPT Dot",
            Self::MuseGadgetCall => "Meta Muse",
            Self::ModularPipeline => "Modular API Pipeline",
        }
    }

    /// Default hands-free wake-word phrase for this backend.
    pub fn default_wake_word(&self) -> &'static str {
        match self {
            Self::ChatgptDotCall => "hey dot",
            Self::MuseGadgetCall => "hey muse",
            Self::ModularPipeline => "hey assistant",
        }
    }

    pub(crate) fn accepts_barge_in(self) -> bool {
        match self {
            Self::ChatgptDotCall | Self::MuseGadgetCall => true,
            Self::ModularPipeline => false,
        }
    }

    pub(crate) fn supports_opening_prompt(self) -> bool {
        match self {
            Self::ChatgptDotCall | Self::ModularPipeline => true,
            Self::MuseGadgetCall => false,
        }
    }

    pub fn parse_name(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "chatgpt-dot-call" | "chatgpt_dot_call" | "chatgpt" | "dot" => {
                Some(Self::ChatgptDotCall)
            }
            "muse-gadget-call" | "muse_gadget_call" | "muse-api" | "muse" => {
                Some(Self::MuseGadgetCall)
            }
            "modular-pipeline" | "modular_pipeline" | "modular" => Some(Self::ModularPipeline),
            _ => None,
        }
    }
}

impl std::fmt::Display for BackendKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Normalize a wake-word keyword/label for route map lookups (e.g. `"Hey Muse"` -> `"hey_muse"`).
pub fn normalize_route_key(raw: &str) -> String {
    raw.trim()
        .to_ascii_lowercase()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join("_")
        .replace('-', "_")
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BridgeConfig {
    pub host: String,
    pub port: u16,
    pub auth_token_env: String,
    pub backend: BackendKind,
    /// Optional wake-word label -> backend route overrides (e.g. `hey_dot = "chatgpt-dot-call"`,
    /// `hey_muse = "muse-gadget-call"`). Unmatched triggers and Action button presses use `backend`.
    pub routes: HashMap<String, BackendKind>,
    pub idle_timeout_sec: u64,
    pub max_call_duration_sec: u64,
    pub proactive_reply_timeout_sec: u64,
    pub mic_activity_rms_threshold: f64,
    pub mic_activity_min_ms: u64,
    pub enable_mcp: bool,
}

impl Default for BridgeConfig {
    fn default() -> Self {
        Self {
            host: "0.0.0.0".to_string(),
            port: 8765,
            auth_token_env: "DOTDOT_TOKEN".to_string(),
            backend: BackendKind::ChatgptDotCall,
            routes: HashMap::new(),
            idle_timeout_sec: 90,
            max_call_duration_sec: 1800,
            proactive_reply_timeout_sec: 15,
            mic_activity_rms_threshold: 450.0,
            mic_activity_min_ms: 120,
            enable_mcp: false,
        }
    }
}

impl BridgeConfig {
    /// Resolve which backend should handle a trigger with optional wake-word `keyword`.
    pub fn resolve_backend_for_keyword(&self, keyword: Option<&str>) -> BackendKind {
        let Some(raw) = keyword else {
            return self.backend;
        };
        let norm = normalize_route_key(raw);
        if norm.is_empty() {
            return self.backend;
        }
        if let Some(kind) = self.routes.get(&norm) {
            return *kind;
        }
        for (k, kind) in &self.routes {
            if normalize_route_key(k) == norm {
                return *kind;
            }
        }
        self.backend
    }

    /// Return all unique backends referenced by `bridge.backend` and `bridge.routes`,
    /// with the default backend first.
    pub fn active_backends(&self) -> Vec<BackendKind> {
        let mut out = vec![self.backend];
        let mut extra: Vec<BackendKind> = self.routes.values().copied().collect();
        extra.sort();
        extra.dedup();
        for kind in extra {
            if !out.contains(&kind) {
                out.push(kind);
            }
        }
        out
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PipeWireConfig {
    pub mic_sink: String,
    pub mic_source: String,
    pub spk_sink: String,
    pub sample_rate: u32,
    pub channels: u16,
    pub frame_ms: u32,
}

impl Default for PipeWireConfig {
    fn default() -> Self {
        Self {
            mic_sink: "dotdot_mic_sink".to_string(),
            mic_source: "dotdot_mic".to_string(),
            spk_sink: "dotdot_spk_sink".to_string(),
            sample_rate: DEFAULT_SAMPLE_RATE,
            channels: DEFAULT_CHANNELS,
            frame_ms: DEFAULT_FRAME_MS,
        }
    }
}

impl PipeWireConfig {
    pub fn frame_bytes(&self) -> usize {
        let samples = (self.sample_rate as usize * self.frame_ms as usize) / 1000;
        samples * self.channels as usize * 2
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ChatGptDotSelectors {
    pub call_button: Vec<String>,
    pub hangup_button: Vec<String>,
    pub mute_button: Vec<String>,
    pub unmute_button: Vec<String>,
    pub active_call: Vec<String>,
    pub chat_input: Vec<String>,
    pub chat_send: Vec<String>,
    pub assistant_message: Vec<String>,
    pub assistant_message_streaming: Vec<String>,
}

impl Default for ChatGptDotSelectors {
    fn default() -> Self {
        Self {
            call_button: vec![
                r#"button[aria-label="Start call"]"#.to_string(),
                r#"button[aria-label*="call" i]"#.to_string(),
                r#"button[aria-label*="voice" i]"#.to_string(),
                r#"[data-testid*="voice" i]"#.to_string(),
            ],
            hangup_button: vec![
                r#"button[aria-label="Hang up"]"#.to_string(),
                r#"button[aria-label*="End call" i]"#.to_string(),
                r#"button[aria-label*="Hang up" i]"#.to_string(),
            ],
            mute_button: vec![
                r#"button[aria-label="Mute"]"#.to_string(),
                r#"button[aria-label^="Mute" i]"#.to_string(),
            ],
            unmute_button: vec![
                r#"button[aria-label="Unmute"]"#.to_string(),
                r#"button[aria-label^="Unmute" i]"#.to_string(),
            ],
            active_call: vec![
                r#"button[aria-label="Hang up"]"#.to_string(),
                r#"button[aria-label*="End call" i]"#.to_string(),
            ],
            chat_input: vec![
                "#prompt-textarea".to_string(),
                r#"[contenteditable="true"][role="textbox"]"#.to_string(),
                "textarea".to_string(),
            ],
            chat_send: vec![
                r#"button[data-testid="send-button"]"#.to_string(),
                "#composer-submit-button".to_string(),
                r#"button[aria-label*="Send" i]"#.to_string(),
            ],
            assistant_message: vec![
                r#".message-row[data-dot-message="true"] .message-text"#.to_string(),
                r#"[data-message-author-role="assistant"]"#.to_string(),
                r#"article[data-turn="assistant"]"#.to_string(),
            ],
            assistant_message_streaming: vec![
                r#"[data-is-streaming="true"]"#.to_string(),
                ".result-streaming".to_string(),
                r#"[aria-busy="true"]"#.to_string(),
            ],
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ChatGptDotCallConfig {
    pub url: String,
    pub profile_dir: String,
    pub headless: bool,
    pub executable_path: String,
    pub speaking_rms_threshold: f64,
    pub speaking_hold_ms: u64,
    pub watch_proactive_messages: bool,
    pub proactive_tag_prefix: String,
    pub selectors: ChatGptDotSelectors,
}

impl Default for ChatGptDotCallConfig {
    fn default() -> Self {
        Self {
            url: "https://chatgpt.com/dots/home".to_string(),
            profile_dir: ".chromium-profile".to_string(),
            headless: true,
            executable_path: String::new(),
            speaking_rms_threshold: 300.0,
            speaking_hold_ms: 350,
            watch_proactive_messages: false,
            proactive_tag_prefix: "voice".to_string(),
            selectors: ChatGptDotSelectors::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ModularPipelineConfig {
    pub vad_rms_threshold: f64,
    pub vad_silence_ms: u64,
    pub max_utterance_sec: f64,
    pub stt_base_url: String,
    pub stt_model: String,
    pub stt_api_key_env: String,
    pub llm_base_url: String,
    pub llm_model: String,
    pub llm_api_key_env: String,
    pub system_prompt: String,
    pub tts_base_url: String,
    pub tts_model: String,
    pub tts_voice: String,
    pub tts_api_key_env: String,
}

impl Default for ModularPipelineConfig {
    fn default() -> Self {
        Self {
            vad_rms_threshold: 450.0,
            vad_silence_ms: 900,
            max_utterance_sec: 20.0,
            stt_base_url: "http://127.0.0.1:8000/v1".to_string(),
            stt_model: "whisper-1".to_string(),
            stt_api_key_env: "STT_API_KEY".to_string(),
            llm_base_url: "http://127.0.0.1:8080/v1".to_string(),
            llm_model: "dot".to_string(),
            llm_api_key_env: "LLM_API_KEY".to_string(),
            system_prompt: "You are a concise, helpful voice assistant speaking through a smart speaker. Reply in natural spoken sentences without markdown.".to_string(),
            tts_base_url: "http://127.0.0.1:8880/v1".to_string(),
            tts_model: "tts-1".to_string(),
            tts_voice: "alloy".to_string(),
            tts_api_key_env: "TTS_API_KEY".to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MuseGadgetCallConfig {
    /// Directory containing paired Muse Gadget credentials (`identity.json`, `pairing.json`, optional `sdk_token`).
    pub state_dir: String,
    /// Optional exact leased VM ID. When empty, uses `preferred_vm_id` from pairing or the account default VM.
    pub vm_id: String,
    /// Optional Muse thread ID to target a specific conversation.
    pub thread_id: String,
    /// Noise upgrade app_id (`"hatch-web"` or positive int64).
    pub app_id: String,
    /// Environment variable name for the Muse Gadget SDK token (`mgst_...`), used on token refresh.
    pub sdk_token_env: String,
    /// Gate microphone uplink while Muse is speaking (Echo Dot `call.sock` already provides AEC, so false is default).
    pub half_duplex: bool,
    pub speaking_rms_threshold: f64,
    pub speaking_hold_ms: u64,
}

impl Default for MuseGadgetCallConfig {
    fn default() -> Self {
        Self {
            state_dir: "~/.config/dotdot/musegadget".to_string(),
            vm_id: String::new(),
            thread_id: String::new(),
            app_id: "hatch-web".to_string(),
            sdk_token_env: "MUSEGADGET_SDK_TOKEN".to_string(),
            half_duplex: false,
            speaking_rms_threshold: 300.0,
            speaking_hold_ms: 350,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BackendsConfig {
    pub chatgpt_dot_call: ChatGptDotCallConfig,
    pub muse_gadget_call: MuseGadgetCallConfig,
    pub modular_pipeline: ModularPipelineConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SatelliteConfig {
    pub device_id: String,
    pub bridge_url: String,
    pub auth_token_env: String,
    pub assistant_mic_sock: String,
    pub call_mic_sock: String,
    pub ring_control_fifo: String,
    pub mute_state_file: String,
    pub pipewire_runtime_dir: String,
    pub action_button_device_name: String,
    pub action_button_keycode: u16,
    pub enable_action_button: bool,
    pub enable_wake_word: bool,
    pub wake_word_model: String,
    pub wake_word_phrase: String,
    pub wake_word_threshold: f32,
    pub wake_word_score: f32,
    pub wake_word_threads: i32,
    pub play_earcons: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub allow_server_initiated_calls: bool,
    #[serde(skip_serializing_if = "is_default_proactive_earcon")]
    pub proactive_earcon: String,
}

const DEFAULT_PROACTIVE_EARCON: &str = "setup_mode";

fn is_default_proactive_earcon(earcon: &str) -> bool {
    earcon == DEFAULT_PROACTIVE_EARCON
}

impl Default for SatelliteConfig {
    fn default() -> Self {
        Self {
            device_id: "echo-dot-1".to_string(),
            bridge_url: "ws://127.0.0.1:8765/ws".to_string(),
            auth_token_env: "DOTDOT_TOKEN".to_string(),
            assistant_mic_sock: "/run/biscuit-mic/assistant.sock".to_string(),
            call_mic_sock: "/run/biscuit-mic/call.sock".to_string(),
            ring_control_fifo: "/run/biscuit-ring/control".to_string(),
            mute_state_file: "/run/biscuit-audio/muted".to_string(),
            pipewire_runtime_dir: "/run/pipewire".to_string(),
            action_button_device_name: "mt6779-keypad".to_string(),
            action_button_keycode: 583,
            enable_action_button: true,
            enable_wake_word: false,
            wake_word_model:
                "/var/lib/dotdot/models/sherpa-onnx-kws-zipformer-gigaspeech-3.3M-2024-01-01"
                    .to_string(),
            wake_word_phrase: "hey dot".to_string(),
            wake_word_threshold: 0.25,
            wake_word_score: 1.5,
            wake_word_threads: 1,
            play_earcons: true,
            allow_server_initiated_calls: false,
            proactive_earcon: DEFAULT_PROACTIVE_EARCON.to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DeployConfig {
    pub ssh_host: String,
    pub remote_dir: String,
    pub satellite_binary_path: String,
    pub sherpa_lib_path: String,
}

impl Default for DeployConfig {
    fn default() -> Self {
        Self {
            ssh_host: "biscuit".to_string(),
            remote_dir: "/var/lib/dotdot".to_string(),
            satellite_binary_path: String::new(),
            sherpa_lib_path: String::new(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AppConfig {
    pub bridge: BridgeConfig,
    pub pipewire: PipeWireConfig,
    pub backends: BackendsConfig,
    pub satellite: SatelliteConfig,
    pub deploy: DeployConfig,
    #[serde(skip)]
    pub config_path: Option<PathBuf>,
}

impl AppConfig {
    pub fn active_backends(&self) -> Vec<BackendKind> {
        let mut kinds = self.bridge.active_backends();
        if self.backends.chatgpt_dot_call.watch_proactive_messages
            && !kinds.contains(&BackendKind::ChatgptDotCall)
        {
            kinds.push(BackendKind::ChatgptDotCall);
        }
        kinds
    }

    pub fn load(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let path = path.as_ref();
        let raw = std::fs::read_to_string(path).map_err(|source| ConfigError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        let mut cfg: AppConfig = toml::from_str(&raw)?;
        cfg.config_path = Some(path.to_path_buf());
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.bridge.port == 0 {
            return Err(ConfigError::Validation("bridge.port must be > 0".into()));
        }
        if self.bridge.idle_timeout_sec == 0 {
            return Err(ConfigError::Validation(
                "bridge.idle_timeout_sec must be > 0".into(),
            ));
        }
        if self.bridge.max_call_duration_sec < self.bridge.idle_timeout_sec {
            return Err(ConfigError::Validation(
                "bridge.max_call_duration_sec must be >= bridge.idle_timeout_sec".into(),
            ));
        }
        if self.bridge.proactive_reply_timeout_sec == 0 {
            return Err(ConfigError::Validation(
                "bridge.proactive_reply_timeout_sec must be > 0".into(),
            ));
        }
        let threshold = self.bridge.mic_activity_rms_threshold;
        if !(threshold > 0.0 && threshold <= 32768.0) {
            return Err(ConfigError::Validation(
                "bridge.mic_activity_rms_threshold must be in (0, 32768]".into(),
            ));
        }
        if self.bridge.mic_activity_min_ms == 0 {
            return Err(ConfigError::Validation(
                "bridge.mic_activity_min_ms must be > 0".into(),
            ));
        }
        if self.pipewire.sample_rate != DEFAULT_SAMPLE_RATE {
            return Err(ConfigError::Validation(format!(
                "pipewire.sample_rate must be {DEFAULT_SAMPLE_RATE} Hz"
            )));
        }
        if self.pipewire.channels != DEFAULT_CHANNELS {
            return Err(ConfigError::Validation(
                "pipewire.channels must be 1 (mono)".into(),
            ));
        }
        #[allow(clippy::manual_is_multiple_of)]
        if self.pipewire.frame_ms == 0 || 1000 % self.pipewire.frame_ms != 0 {
            return Err(ConfigError::Validation(
                "pipewire.frame_ms must evenly divide 1000 (e.g. 20)".into(),
            ));
        }
        validate_url(
            &self.backends.chatgpt_dot_call.url,
            &["http", "https"],
            "backends.chatgpt_dot_call.url",
        )?;
        let dot = &self.backends.chatgpt_dot_call;
        if dot.proactive_tag_prefix.is_empty()
            || dot
                .proactive_tag_prefix
                .chars()
                .any(|c| c.is_whitespace() || matches!(c, '[' | ']' | ':'))
        {
            return Err(ConfigError::Validation(
                "backends.chatgpt_dot_call.proactive_tag_prefix must be non-empty and must not contain whitespace, `[`, `]` or `:`".into(),
            ));
        }
        validate_url(
            &self.satellite.bridge_url,
            &["ws", "wss"],
            "satellite.bridge_url",
        )?;
        if !(0.0..=1.0).contains(&self.satellite.wake_word_threshold)
            || self.satellite.wake_word_threshold <= 0.0
        {
            return Err(ConfigError::Validation(
                "satellite.wake_word_threshold must be in (0.0, 1.0]".into(),
            ));
        }
        if !(0.0..=20.0).contains(&self.satellite.wake_word_score)
            || self.satellite.wake_word_score <= 0.0
        {
            return Err(ConfigError::Validation(
                "satellite.wake_word_score must be in (0.0, 20.0]".into(),
            ));
        }
        if !(1..=8).contains(&self.satellite.wake_word_threads) {
            return Err(ConfigError::Validation(
                "satellite.wake_word_threads must be in 1..=8".into(),
            ));
        }
        Ok(())
    }

    pub fn resolve_profile_dir(&self) -> PathBuf {
        self.resolve_relative_path(&self.backends.chatgpt_dot_call.profile_dir)
    }

    pub fn resolve_muse_gadget_state_dir(&self) -> PathBuf {
        self.resolve_relative_path(&self.backends.muse_gadget_call.state_dir)
    }

    fn resolve_relative_path(&self, raw_path: &str) -> PathBuf {
        let raw = expand_tilde(raw_path);
        if raw.is_absolute() {
            return raw;
        }
        if let Some(cfg_path) = &self.config_path
            && let Some(parent) = cfg_path.parent()
        {
            return parent.join(raw);
        }
        raw
    }

    /// Return isolated PipeWire node names for browser-based backends.
    pub fn pipewire_for_backend(&self, _kind: BackendKind) -> PipeWireConfig {
        self.pipewire.clone()
    }

    pub fn resolve_bridge_token(&self, dotenv_path: Option<&Path>) -> Result<String, ConfigError> {
        resolve_secret(&self.bridge.auth_token_env, dotenv_path)
    }

    pub fn resolve_satellite_token(
        &self,
        dotenv_path: Option<&Path>,
    ) -> Result<String, ConfigError> {
        resolve_secret(&self.satellite.auth_token_env, dotenv_path)
    }
}

pub fn expand_tilde(path: &str) -> PathBuf {
    if let Some(rest) = path.strip_prefix("~/")
        && let Ok(home) = std::env::var("HOME")
    {
        return PathBuf::from(home).join(rest);
    }
    PathBuf::from(path)
}

fn validate_url(raw: &str, schemes: &[&str], field: &str) -> Result<(), ConfigError> {
    let parsed = Url::parse(raw)
        .map_err(|e| ConfigError::Validation(format!("{field} is not a valid URL: {e}")))?;
    if !schemes.contains(&parsed.scheme()) {
        return Err(ConfigError::Validation(format!(
            "{field} scheme must be one of {schemes:?}, got {:?}",
            parsed.scheme()
        )));
    }
    Ok(())
}

pub fn parse_dotenv_file(path: &Path) -> HashMap<String, String> {
    let mut map = HashMap::new();
    let Ok(text) = std::fs::read_to_string(path) else {
        return map;
    };
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let stripped = trimmed.strip_prefix("export ").unwrap_or(trimmed).trim();
        let Some((k, v)) = stripped.split_once('=') else {
            continue;
        };
        let key = k.trim();
        if key.is_empty() {
            continue;
        }
        let mut val = v.trim().to_string();
        if (val.starts_with('"') && val.ends_with('"') && val.len() >= 2)
            || (val.starts_with('\'') && val.ends_with('\'') && val.len() >= 2)
        {
            val = val[1..val.len() - 1].to_string();
        }
        map.insert(key.to_string(), val);
    }
    map
}

pub fn resolve_dotenv_path(config_path: &Path, explicit: Option<&Path>) -> Option<PathBuf> {
    if let Some(p) = explicit {
        return Some(p.to_path_buf());
    }
    let sibling = config_path.parent()?.join(".env");
    if sibling.is_file() {
        return Some(sibling);
    }
    let cwd = PathBuf::from(".env");
    if cwd.is_file() {
        return Some(cwd);
    }
    None
}

pub fn resolve_secret(env_var: &str, dotenv_path: Option<&Path>) -> Result<String, ConfigError> {
    if let Ok(val) = std::env::var(env_var) {
        let trimmed = val.trim();
        if !trimmed.is_empty() {
            return Ok(trimmed.to_string());
        }
    }
    if let Some(path) = dotenv_path {
        let map = parse_dotenv_file(path);
        if let Some(val) = map.get(env_var) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Ok(trimmed.to_string());
            }
        }
    }
    let hint = match dotenv_path {
        Some(p) => format!(" (checked process env and {})", p.display()),
        None => " (checked process env; pass --dotenv or export it)".to_string(),
    };
    Err(ConfigError::SecretMissing {
        env_var: env_var.to_string(),
        hint,
    })
}

pub fn resolve_optional_secret(env_var: &str, dotenv_path: Option<&Path>) -> Option<String> {
    if env_var.trim().is_empty() {
        return None;
    }
    resolve_secret(env_var, dotenv_path).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn parses_example_config_cleanly() {
        let example = Path::new(env!("CARGO_MANIFEST_DIR")).join("config.example.toml");
        let cfg = AppConfig::load(&example).expect("config.example.toml must parse cleanly");
        assert_eq!(cfg.bridge.port, 8765);
        assert_eq!(cfg.pipewire.frame_bytes(), 640);
        assert_eq!(cfg.satellite.wake_word_phrase, "hey dot");
        assert_eq!(cfg.bridge.proactive_reply_timeout_sec, 15);
        assert_eq!(cfg.bridge.mic_activity_rms_threshold, 450.0);
        assert_eq!(cfg.bridge.mic_activity_min_ms, 120);
        assert!(!cfg.satellite.allow_server_initiated_calls);
        assert_eq!(cfg.satellite.proactive_earcon, "setup_mode");
        assert!(!cfg.backends.chatgpt_dot_call.watch_proactive_messages);
        assert_eq!(cfg.backends.chatgpt_dot_call.proactive_tag_prefix, "voice");
    }

    #[test]
    fn validates_proactive_tag_prefix() {
        for (prefix, valid) in [
            ("voice", true),
            ("dot_voice-2", true),
            ("dot.voice", true),
            ("", false),
            (" voice", false),
            ("voice:x", false),
            ("vo[ce", false),
            ("vo]ce", false),
        ] {
            let mut cfg = AppConfig::default();
            cfg.backends.chatgpt_dot_call.proactive_tag_prefix = prefix.to_string();
            assert_eq!(cfg.validate().is_ok(), valid, "{prefix:?}");
        }
    }

    #[test]
    fn validates_mic_activity() {
        for (threshold, min_ms, valid) in [
            (0.0, 120, false),
            (f64::NAN, 120, false),
            (f64::INFINITY, 120, false),
            (32769.0, 120, false),
            (32768.0, 1, true),
            (450.0, 0, false),
            (0.5, u64::MAX, true),
        ] {
            let mut cfg = AppConfig::default();
            cfg.bridge.mic_activity_rms_threshold = threshold;
            cfg.bridge.mic_activity_min_ms = min_ms;
            assert_eq!(cfg.validate().is_ok(), valid, "{threshold}, {min_ms}");
        }
    }

    #[test]
    fn validates_proactive_reply_timeout() {
        let mut cfg = AppConfig::default();
        cfg.bridge.proactive_reply_timeout_sec = 0;
        assert!(cfg.validate().is_err());
        cfg.bridge.proactive_reply_timeout_sec = cfg.bridge.max_call_duration_sec + 1;
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn rejects_unknown_keys_and_invalid_threshold() {
        let dir = tempdir().unwrap();
        let bad = dir.path().join("bad.toml");
        std::fs::write(&bad, "[bridge]\nunknown_key = 1\n").unwrap();
        assert!(AppConfig::load(&bad).is_err());

        let bad_thresh = dir.path().join("bad_thresh.toml");
        std::fs::write(&bad_thresh, "[satellite]\nwake_word_threshold = 1.5\n").unwrap();
        assert!(AppConfig::load(&bad_thresh).is_err());
    }

    #[test]
    fn resolves_secret_from_dotenv() {
        let dir = tempdir().unwrap();
        let env_path = dir.path().join(".env");
        std::fs::write(&env_path, "# comment\nexport DOTDOT_TEST_TOK=\"abc-123\"\n").unwrap();
        let val = resolve_secret("DOTDOT_TEST_TOK", Some(&env_path)).unwrap();
        assert_eq!(val, "abc-123");
    }
}
