use serde::{Deserialize, Serialize};
use thiserror::Error;

pub(crate) const HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);
pub const PROTOCOL_VERSION: u32 = 1;
pub const DEFAULT_SAMPLE_RATE: u32 = 16_000;
pub const DEFAULT_CHANNELS: u16 = 1;
pub const DEFAULT_FRAME_MS: u32 = 20;
pub const DEFAULT_FRAME_BYTES: usize = 640; // 320 samples * 2 bytes (s16le)
pub const AUDIO_HEADER_BYTES: usize = 5;

pub const FRAME_TYPE_UPLINK_PCM: u8 = 0x01;
pub const FRAME_TYPE_DOWNLINK_PCM: u8 = 0x02;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ProtocolError {
    #[error("audio frame too short ({0} bytes; need at least {AUDIO_HEADER_BYTES})")]
    FrameTooShort(usize),
    #[error("unknown audio frame type 0x{0:02x}")]
    UnknownFrameType(u8),
    #[error("invalid JSON control message: {0}")]
    InvalidJson(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AudioFrameKind {
    Uplink,
    Downlink,
}

impl AudioFrameKind {
    pub fn as_byte(self) -> u8 {
        match self {
            Self::Uplink => FRAME_TYPE_UPLINK_PCM,
            Self::Downlink => FRAME_TYPE_DOWNLINK_PCM,
        }
    }

    pub fn from_byte(b: u8) -> Result<Self, ProtocolError> {
        match b {
            FRAME_TYPE_UPLINK_PCM => Ok(Self::Uplink),
            FRAME_TYPE_DOWNLINK_PCM => Ok(Self::Downlink),
            other => Err(ProtocolError::UnknownFrameType(other)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AudioFrame {
    pub kind: AudioFrameKind,
    pub seq: u32,
    pub pcm: Vec<u8>,
}

impl AudioFrame {
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(AUDIO_HEADER_BYTES + self.pcm.len());
        buf.push(self.kind.as_byte());
        buf.extend_from_slice(&self.seq.to_be_bytes());
        buf.extend_from_slice(&self.pcm);
        buf
    }

    pub fn decode(data: &[u8]) -> Result<Self, ProtocolError> {
        if data.len() < AUDIO_HEADER_BYTES {
            return Err(ProtocolError::FrameTooShort(data.len()));
        }
        let kind = AudioFrameKind::from_byte(data[0])?;
        let seq = u32::from_be_bytes([data[1], data[2], data[3], data[4]]);
        Ok(Self {
            kind,
            seq,
            pcm: data[AUDIO_HEADER_BYTES..].to_vec(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AudioFormat {
    pub encoding: String,
    pub sample_rate: u32,
    pub channels: u16,
    pub frame_ms: u32,
}

impl Default for AudioFormat {
    fn default() -> Self {
        Self {
            encoding: "pcm_s16le".to_string(),
            sample_rate: DEFAULT_SAMPLE_RATE,
            channels: DEFAULT_CHANNELS,
            frame_ms: DEFAULT_FRAME_MS,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum SessionState {
    #[default]
    Idle,
    Connecting,
    Listening,
    Speaking,
    Error,
}

impl SessionState {
    pub fn is_active(self) -> bool {
        matches!(self, Self::Connecting | Self::Listening | Self::Speaking)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Connecting => "connecting",
            Self::Listening => "listening",
            Self::Speaking => "speaking",
            Self::Error => "error",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerAction {
    Start,
    Stop,
    Toggle,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerSource {
    Button,
    WakeWord,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ControlMessage {
    Hello {
        protocol_version: u32,
        device_id: String,
        muted: bool,
        #[serde(default)]
        audio_format: AudioFormat,
        #[serde(default)]
        allow_server_initiated_calls: bool,
    },
    Welcome {
        protocol_version: u32,
        backend: String,
        session_state: SessionState,
        #[serde(default)]
        audio_format: AudioFormat,
    },
    Trigger {
        action: TriggerAction,
        source: TriggerSource,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        keyword: Option<String>,
    },
    Mute {
        muted: bool,
    },
    State {
        state: SessionState,
        #[serde(skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    Earcon {
        name: String,
    },
    Ping {
        ts: f64,
    },
    Pong {
        ts: f64,
    },
    Error {
        code: String,
        message: String,
    },
    ProactiveStart {
        call_id: u64,
    },
    ProactiveAck {
        call_id: u64,
        accepted: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
}

impl ControlMessage {
    pub fn to_json(&self) -> Result<String, ProtocolError> {
        serde_json::to_string(self).map_err(|e| ProtocolError::InvalidJson(e.to_string()))
    }

    pub fn from_json(raw: &str) -> Result<Self, ProtocolError> {
        serde_json::from_str(raw).map_err(|e| ProtocolError::InvalidJson(e.to_string()))
    }
}

pub fn compute_pcm16_rms(pcm: &[u8]) -> f64 {
    let sample_count = pcm.len() / 2;
    if sample_count == 0 {
        return 0.0;
    }
    let mut sum_sq = 0.0_f64;
    for chunk in pcm.as_chunks::<2>().0 {
        let sample = i16::from_le_bytes(*chunk) as f64;
        sum_sq += sample * sample;
    }
    (sum_sq / sample_count as f64).sqrt()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrips_binary_audio_frames() {
        let frame = AudioFrame {
            kind: AudioFrameKind::Uplink,
            seq: 42,
            pcm: vec![1, 2, 3, 4],
        };
        let encoded = frame.encode();
        assert_eq!(encoded.len(), 9);
        assert_eq!(encoded[0], FRAME_TYPE_UPLINK_PCM);
        assert_eq!(AudioFrame::decode(&encoded).unwrap(), frame);
    }

    #[test]
    fn roundtrips_control_messages() {
        let msg = ControlMessage::Trigger {
            action: TriggerAction::Start,
            source: TriggerSource::WakeWord,
            keyword: Some("hey_muse".to_string()),
        };
        let raw = msg.to_json().unwrap();
        assert!(raw.contains("\"type\":\"trigger\""));
        assert!(raw.contains("\"keyword\":\"hey_muse\""));
        assert_eq!(ControlMessage::from_json(&raw).unwrap(), msg);

        // Legacy Trigger without keyword field still deserializes cleanly.
        let legacy = r#"{"type":"trigger","action":"toggle","source":"button"}"#;
        assert_eq!(
            ControlMessage::from_json(legacy).unwrap(),
            ControlMessage::Trigger {
                action: TriggerAction::Toggle,
                source: TriggerSource::Button,
                keyword: None,
            }
        );
    }

    #[test]
    fn hello_without_opt_in_defaults_to_disallowed() {
        let raw = r#"{"type":"hello","protocol_version":1,"device_id":"echo","muted":false}"#;
        match ControlMessage::from_json(raw).unwrap() {
            ControlMessage::Hello {
                allow_server_initiated_calls,
                ..
            } => assert!(!allow_server_initiated_calls),
            other => panic!("expected Hello, got {other:?}"),
        }
    }

    #[test]
    fn roundtrips_proactive_messages() {
        let start = ControlMessage::ProactiveStart { call_id: 7 };
        let raw = start.to_json().unwrap();
        assert_eq!(raw, r#"{"type":"proactive_start","call_id":7}"#);
        assert_eq!(ControlMessage::from_json(&raw).unwrap(), start);

        let accepted = ControlMessage::ProactiveAck {
            call_id: 7,
            accepted: true,
            reason: None,
        };
        let raw = accepted.to_json().unwrap();
        assert_eq!(
            raw,
            r#"{"type":"proactive_ack","call_id":7,"accepted":true}"#
        );
        assert_eq!(ControlMessage::from_json(&raw).unwrap(), accepted);

        let rejected = ControlMessage::ProactiveAck {
            call_id: 7,
            accepted: false,
            reason: Some("muted".to_string()),
        };
        assert_eq!(
            ControlMessage::from_json(&rejected.to_json().unwrap()).unwrap(),
            rejected
        );
    }

    #[test]
    fn computes_rms_for_silence_and_tone() {
        assert_eq!(compute_pcm16_rms(&[0u8; 640]), 0.0);
        let mut loud = Vec::with_capacity(640);
        for _ in 0..320 {
            loud.extend_from_slice(&1000i16.to_le_bytes());
        }
        assert!((compute_pcm16_rms(&loud) - 1000.0).abs() < 1e-6);
    }
}
