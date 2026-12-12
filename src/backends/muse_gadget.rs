use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Result, bail};
use base64::Engine;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tracing::{debug, info, warn};
use url::Url;
use uuid::Uuid;

use crate::backends::{BackendError, BackendEvent, BoxFuture, VoiceBackend};
use crate::config::{AppConfig, resolve_optional_secret};
use crate::protocol::{SessionState, compute_pcm16_rms};

const DEFAULT_API_BASE: &str = "https://api.muse.ai";
const DEFAULT_NOISE_HOST: &str = "hatch.metaaivm.com";
const NOISE_PARAMS: &str = "Noise_XX_25519_AESGCM_SHA256";
const MAX_CHUNK_PAYLOAD: usize = 65_489;
const MAX_NOISE_MSG: usize = 65_535;
const MUSE_SAMPLE_RATE: u32 = 24_000;
const ECHO_SAMPLE_RATE: u32 = 16_000;
const UPLINK_16K_FRAME_SAMPLES: usize = 640; // 40ms @ 16 kHz -> 960 samples @ 24 kHz
const DOWNLINK_16K_CHUNK_BYTES: usize = 640; // 20ms @ 16 kHz

// ============================================================================
// Minimal Protobuf wire helpers matching facebookincubator/muse-gadget-sdk
// ============================================================================

const WIRE_VARINT: u64 = 0;
const WIRE_FIXED64: u64 = 1;
const WIRE_DELIMITED: u64 = 2;
const WIRE_FIXED32: u64 = 5;

fn encode_varint(mut v: u64, out: &mut Vec<u8>) {
    loop {
        let byte = (v & 0x7f) as u8;
        v >>= 7;
        if v != 0 {
            out.push(byte | 0x80);
        } else {
            out.push(byte);
            break;
        }
    }
}

fn encode_key(field_num: u32, wire_type: u64, out: &mut Vec<u8>) {
    encode_varint(((field_num as u64) << 3) | wire_type, out);
}

fn encode_varint_field(field_num: u32, val: u64, out: &mut Vec<u8>) {
    encode_key(field_num, WIRE_VARINT, out);
    encode_varint(val, out);
}

fn encode_bytes_field(field_num: u32, data: &[u8], out: &mut Vec<u8>) {
    encode_key(field_num, WIRE_DELIMITED, out);
    encode_varint(data.len() as u64, out);
    out.extend_from_slice(data);
}

fn read_varint(data: &[u8], offset: &mut usize) -> Result<u64> {
    let mut val = 0u64;
    let mut shift = 0u32;
    for i in 0..10 {
        if *offset >= data.len() {
            bail!("truncated protobuf varint");
        }
        let b = data[*offset];
        *offset += 1;
        if i == 9 && (b & 0xfe) != 0 {
            bail!("malformed protobuf varint");
        }
        val |= ((b & 0x7f) as u64) << shift;
        if (b & 0x80) == 0 {
            return Ok(val);
        }
        shift += 7;
    }
    bail!("malformed protobuf varint")
}

fn read_key(data: &[u8], offset: &mut usize) -> Result<(u32, u64)> {
    let key = read_varint(data, offset)?;
    let field_num = (key >> 3) as u32;
    let wire_type = key & 0x07;
    if field_num == 0 {
        bail!("invalid protobuf field number 0");
    }
    Ok((field_num, wire_type))
}

fn read_delimited<'a>(data: &'a [u8], offset: &mut usize) -> Result<&'a [u8]> {
    let len = read_varint(data, offset)? as usize;
    let end = offset
        .checked_add(len)
        .ok_or_else(|| anyhow::anyhow!("protobuf length overflow"))?;
    if end > data.len() {
        bail!("truncated protobuf delimited field");
    }
    let slice = &data[*offset..end];
    *offset = end;
    Ok(slice)
}

fn skip_field(data: &[u8], offset: &mut usize, wire_type: u64) -> Result<()> {
    match wire_type {
        WIRE_VARINT => {
            let _ = read_varint(data, offset)?;
        }
        WIRE_FIXED64 => {
            if *offset + 8 > data.len() {
                bail!("truncated fixed64");
            }
            *offset += 8;
        }
        WIRE_DELIMITED => {
            let _ = read_delimited(data, offset)?;
        }
        WIRE_FIXED32 => {
            if *offset + 4 > data.len() {
                bail!("truncated fixed32");
            }
            *offset += 4;
        }
        other => bail!("unsupported protobuf wire type {other}"),
    }
    Ok(())
}

// ============================================================================
// Muse Noise Transport Envelope (framing.py + envelope.py)
// ============================================================================

#[derive(Debug, Clone, PartialEq, Eq)]
struct Header {
    key: String,
    value: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ApplicationRequest {
    verb: String,
    path: String,
    headers: Vec<Header>,
    body: Vec<u8>,
    end_body: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ApplicationResponse {
    status: i32,
    headers: Vec<Header>,
    body: Vec<u8>,
    end_body: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct BodyChunk {
    data: Vec<u8>,
    end_body: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ResetFrame {
    code: i32,
    reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ServiceFramePayload {
    Request(ApplicationRequest),
    Response(ApplicationResponse),
    BodyChunk(BodyChunk),
    Reset(ResetFrame),
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ServiceFrame {
    stream_id: i64,
    payload: ServiceFramePayload,
}

fn encode_header(h: &Header) -> Vec<u8> {
    let mut out = Vec::new();
    if !h.key.is_empty() {
        encode_bytes_field(1, h.key.as_bytes(), &mut out);
    }
    if !h.value.is_empty() {
        encode_bytes_field(2, h.value.as_bytes(), &mut out);
    }
    out
}

fn decode_header(data: &[u8]) -> Result<Header> {
    let mut key = String::new();
    let mut value = String::new();
    let mut off = 0;
    while off < data.len() {
        let (f, wt) = read_key(data, &mut off)?;
        match (f, wt) {
            (1, WIRE_DELIMITED) => {
                key = std::str::from_utf8(read_delimited(data, &mut off)?)?.to_string()
            }
            (2, WIRE_DELIMITED) => {
                value = std::str::from_utf8(read_delimited(data, &mut off)?)?.to_string()
            }
            _ => skip_field(data, &mut off, wt)?,
        }
    }
    Ok(Header { key, value })
}

fn encode_application_request(req: &ApplicationRequest) -> Vec<u8> {
    let mut out = Vec::new();
    if !req.verb.is_empty() {
        encode_bytes_field(1, req.verb.as_bytes(), &mut out);
    }
    if !req.path.is_empty() {
        encode_bytes_field(2, req.path.as_bytes(), &mut out);
    }
    for h in &req.headers {
        encode_bytes_field(3, &encode_header(h), &mut out);
    }
    if !req.body.is_empty() {
        encode_bytes_field(4, &req.body, &mut out);
    }
    if req.end_body {
        encode_varint_field(5, 1, &mut out);
    }
    out
}

fn decode_application_response(data: &[u8]) -> Result<ApplicationResponse> {
    let mut status = 0i32;
    let mut headers = Vec::new();
    let mut body = Vec::new();
    let mut end_body = false;
    let mut off = 0;
    while off < data.len() {
        let (f, wt) = read_key(data, &mut off)?;
        match (f, wt) {
            (1, WIRE_VARINT) => status = read_varint(data, &mut off)? as i32,
            (2, WIRE_DELIMITED) => headers.push(decode_header(read_delimited(data, &mut off)?)?),
            (3, WIRE_DELIMITED) => body = read_delimited(data, &mut off)?.to_vec(),
            (4, WIRE_VARINT) => end_body = read_varint(data, &mut off)? != 0,
            _ => skip_field(data, &mut off, wt)?,
        }
    }
    Ok(ApplicationResponse {
        status,
        headers,
        body,
        end_body,
    })
}

fn encode_body_chunk(chunk: &BodyChunk) -> Vec<u8> {
    let mut out = Vec::new();
    if !chunk.data.is_empty() {
        encode_bytes_field(1, &chunk.data, &mut out);
    }
    if chunk.end_body {
        encode_varint_field(2, 1, &mut out);
    }
    out
}

fn decode_body_chunk(data: &[u8]) -> Result<BodyChunk> {
    let mut chunk_data = Vec::new();
    let mut end_body = false;
    let mut off = 0;
    while off < data.len() {
        let (f, wt) = read_key(data, &mut off)?;
        match (f, wt) {
            (1, WIRE_DELIMITED) => chunk_data = read_delimited(data, &mut off)?.to_vec(),
            (2, WIRE_VARINT) => end_body = read_varint(data, &mut off)? != 0,
            _ => skip_field(data, &mut off, wt)?,
        }
    }
    Ok(BodyChunk {
        data: chunk_data,
        end_body,
    })
}

fn decode_reset(data: &[u8]) -> Result<ResetFrame> {
    let mut code = 0i32;
    let mut reason = String::new();
    let mut off = 0;
    while off < data.len() {
        let (f, wt) = read_key(data, &mut off)?;
        match (f, wt) {
            (1, WIRE_VARINT) => code = read_varint(data, &mut off)? as i32,
            (2, WIRE_DELIMITED) => {
                reason = std::str::from_utf8(read_delimited(data, &mut off)?)?.to_string()
            }
            _ => skip_field(data, &mut off, wt)?,
        }
    }
    Ok(ResetFrame { code, reason })
}

fn encode_service_frame(frame: &ServiceFrame) -> Vec<u8> {
    let mut out = Vec::new();
    if frame.stream_id != 0 {
        encode_varint_field(1, frame.stream_id as u64, &mut out);
    }
    match &frame.payload {
        ServiceFramePayload::Request(req) => {
            encode_bytes_field(2, &encode_application_request(req), &mut out);
        }
        ServiceFramePayload::BodyChunk(chunk) => {
            encode_bytes_field(4, &encode_body_chunk(chunk), &mut out);
        }
        ServiceFramePayload::Response(_) | ServiceFramePayload::Reset(_) => {}
    }
    out
}

fn decode_service_frame(data: &[u8]) -> Result<ServiceFrame> {
    let mut stream_id = 0i64;
    let mut payload: Option<ServiceFramePayload> = None;
    let mut off = 0;
    while off < data.len() {
        let (f, wt) = read_key(data, &mut off)?;
        match (f, wt) {
            (1, WIRE_VARINT) => stream_id = read_varint(data, &mut off)? as i64,
            (3, WIRE_DELIMITED) => {
                payload = Some(ServiceFramePayload::Response(decode_application_response(
                    read_delimited(data, &mut off)?,
                )?));
            }
            (4, WIRE_DELIMITED) => {
                payload = Some(ServiceFramePayload::BodyChunk(decode_body_chunk(
                    read_delimited(data, &mut off)?,
                )?));
            }
            (5, WIRE_DELIMITED) => {
                payload = Some(ServiceFramePayload::Reset(decode_reset(read_delimited(
                    data, &mut off,
                )?)?));
            }
            _ => skip_field(data, &mut off, wt)?,
        }
    }
    let payload = payload.ok_or_else(|| anyhow::anyhow!("ServiceFrame missing payload"))?;
    Ok(ServiceFrame { stream_id, payload })
}

/// ServiceType::SERVICE_DAEMON = 0 (omitted on wire per proto3 defaults).
fn encode_service_request_daemon(payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    if !payload.is_empty() {
        encode_bytes_field(2, payload, &mut out);
    }
    out
}

fn decode_service_response(data: &[u8]) -> Result<Vec<u8>> {
    let mut payload = Vec::new();
    let mut off = 0;
    while off < data.len() {
        let (f, wt) = read_key(data, &mut off)?;
        match (f, wt) {
            (1, WIRE_DELIMITED) => payload = read_delimited(data, &mut off)?.to_vec(),
            _ => skip_field(data, &mut off, wt)?,
        }
    }
    Ok(payload)
}

fn encode_noise_frames(payload: &[u8]) -> Vec<Vec<u8>> {
    let chunk_id: i64 = rand::random();
    let total_chunks = (payload.len().div_ceil(MAX_CHUNK_PAYLOAD)).max(1) as u32;
    let mut frames = Vec::with_capacity(total_chunks as usize);
    for idx in 0..total_chunks {
        let start = (idx as usize) * MAX_CHUNK_PAYLOAD;
        let end = (start + MAX_CHUNK_PAYLOAD).min(payload.len());
        let slice = if payload.is_empty() {
            &[][..]
        } else {
            &payload[start..end]
        };
        let mut out = Vec::with_capacity(slice.len() + 24);
        if chunk_id != 0 {
            encode_varint_field(1, chunk_id as u64, &mut out);
        }
        if idx != 0 {
            encode_varint_field(2, idx as u64, &mut out);
        }
        encode_varint_field(3, total_chunks as u64, &mut out);
        if !slice.is_empty() {
            encode_bytes_field(4, slice, &mut out);
        }
        frames.push(out);
    }
    frames
}

struct NoiseFrameDecoder {
    pending: HashMap<i64, (u32, HashMap<u32, Vec<u8>>)>,
}

impl NoiseFrameDecoder {
    fn new() -> Self {
        Self {
            pending: HashMap::new(),
        }
    }

    fn decode(&mut self, data: &[u8]) -> Result<Option<Vec<u8>>> {
        let mut chunk_id = 0i64;
        let mut chunk_index = 0u32;
        let mut total_chunks = 1u32;
        let mut payload = Vec::new();
        let mut off = 0;
        while off < data.len() {
            let (f, wt) = read_key(data, &mut off)?;
            match (f, wt) {
                (1, WIRE_VARINT) => chunk_id = read_varint(data, &mut off)? as i64,
                (2, WIRE_VARINT) => chunk_index = read_varint(data, &mut off)? as u32,
                (3, WIRE_VARINT) => total_chunks = read_varint(data, &mut off)? as u32,
                (4, WIRE_DELIMITED) => payload = read_delimited(data, &mut off)?.to_vec(),
                _ => skip_field(data, &mut off, wt)?,
            }
        }
        if total_chunks == 0 || total_chunks > 256 || chunk_index >= total_chunks {
            bail!("invalid NoiseTransportFrame chunk header ({chunk_index}/{total_chunks})");
        }
        if total_chunks == 1 {
            return Ok(Some(payload));
        }
        let entry = self
            .pending
            .entry(chunk_id)
            .or_insert_with(|| (total_chunks, HashMap::new()));
        if entry.0 != total_chunks {
            self.pending.remove(&chunk_id);
            bail!("inconsistent total_chunks for chunk_id {chunk_id}");
        }
        entry.1.insert(chunk_index, payload);
        if entry.1.len() < total_chunks as usize {
            return Ok(None);
        }
        let (_, mut chunks) = self.pending.remove(&chunk_id).expect("entry present");
        let mut combined = Vec::new();
        for i in 0..total_chunks {
            if let Some(part) = chunks.remove(&i) {
                combined.extend_from_slice(&part);
            }
        }
        Ok(Some(combined))
    }
}

struct NoiseSession {
    transport: snow::TransportState,
    decoder: NoiseFrameDecoder,
    next_stream_id: i64,
}

impl NoiseSession {
    fn encrypt_service_frame(&mut self, frame: &ServiceFrame) -> Result<Vec<Vec<u8>>> {
        let frame_bytes = encode_service_frame(frame);
        let req_bytes = encode_service_request_daemon(&frame_bytes);
        let proto_frames = encode_noise_frames(&req_bytes);
        let mut out = Vec::with_capacity(proto_frames.len());
        let mut buf = vec![0u8; MAX_NOISE_MSG];
        for plain in proto_frames {
            let n = self
                .transport
                .write_message(&plain, &mut buf)
                .map_err(|e| anyhow::anyhow!("Noise encrypt failed: {e}"))?;
            out.push(buf[..n].to_vec());
        }
        Ok(out)
    }

    fn start_stream_request(
        &mut self,
        verb: &str,
        path: &str,
        headers: Vec<Header>,
    ) -> Result<(i64, Vec<Vec<u8>>)> {
        let stream_id = self.next_stream_id;
        self.next_stream_id += 1;
        let frame = ServiceFrame {
            stream_id,
            payload: ServiceFramePayload::Request(ApplicationRequest {
                verb: verb.to_string(),
                path: path.to_string(),
                headers,
                body: Vec::new(),
                end_body: false,
            }),
        };
        let ciphertexts = self.encrypt_service_frame(&frame)?;
        Ok((stream_id, ciphertexts))
    }

    fn encrypt_http_request(
        &mut self,
        verb: &str,
        path: &str,
        headers: Vec<Header>,
        body: Vec<u8>,
    ) -> Result<(i64, Vec<Vec<u8>>)> {
        let stream_id = self.next_stream_id;
        self.next_stream_id += 1;
        let frame = ServiceFrame {
            stream_id,
            payload: ServiceFramePayload::Request(ApplicationRequest {
                verb: verb.to_string(),
                path: path.to_string(),
                headers,
                body,
                end_body: true,
            }),
        };
        let ciphertexts = self.encrypt_service_frame(&frame)?;
        Ok((stream_id, ciphertexts))
    }

    fn encrypt_body_chunk(
        &mut self,
        stream_id: i64,
        data: Vec<u8>,
        end_body: bool,
    ) -> Result<Vec<Vec<u8>>> {
        let frame = ServiceFrame {
            stream_id,
            payload: ServiceFramePayload::BodyChunk(BodyChunk { data, end_body }),
        };
        self.encrypt_service_frame(&frame)
    }

    fn decrypt_frame(&mut self, ciphertext: &[u8]) -> Result<Option<ServiceFrame>> {
        let mut buf = vec![0u8; MAX_NOISE_MSG];
        let n = self
            .transport
            .read_message(ciphertext, &mut buf)
            .map_err(|e| anyhow::anyhow!("Noise decrypt failed: {e}"))?;
        let Some(reassembled) = self.decoder.decode(&buf[..n])? else {
            return Ok(None);
        };
        let svc_payload = decode_service_response(&reassembled)?;
        if svc_payload.is_empty() {
            bail!("empty ServiceResponse payload");
        }
        Ok(Some(decode_service_frame(&svc_payload)?))
    }
}

// ============================================================================
// Paired Credential Store + VM Discovery + Token Refresh
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MuseIdentity {
    pub mac: String,
}

impl MuseIdentity {
    pub fn device_id(&self) -> String {
        format!("hatch-link:{}", self.mac)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MusePairing {
    pub access_token: String,
    #[serde(default)]
    pub refresh_token: String,
    #[serde(default)]
    pub node_id: String,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub api_url: String,
    #[serde(default)]
    pub api_url_v2: String,
    #[serde(default)]
    pub noise_host: String,
    #[serde(default)]
    pub preferred_vm_id: String,
    #[serde(flatten)]
    pub extra: HashMap<String, serde_json::Value>,
}

#[derive(Debug, Clone)]
pub struct MuseVmInfo {
    pub vm_id: String,
    pub vm_name: String,
    pub vm_auth_token: String,
    pub is_default: bool,
}

pub fn load_pairing_state(state_dir: &Path) -> Result<(MuseIdentity, MusePairing), BackendError> {
    let ident_path = state_dir.join("identity.json");
    let pairing_path = state_dir.join("pairing.json");
    let ident_raw = std::fs::read_to_string(&ident_path).map_err(|_| {
        BackendError::Auth(format!(
            "Muse Gadget not paired ({} missing); pair with Muse app first",
            ident_path.display()
        ))
    })?;
    let pairing_raw = std::fs::read_to_string(&pairing_path).map_err(|_| {
        BackendError::Auth(format!(
            "Muse Gadget not paired ({} missing); pair with Muse app first",
            pairing_path.display()
        ))
    })?;
    let identity: MuseIdentity = serde_json::from_str(&ident_raw)
        .map_err(|e| BackendError::Auth(format!("invalid {}: {e}", ident_path.display())))?;
    let pairing: MusePairing = serde_json::from_str(&pairing_raw)
        .map_err(|e| BackendError::Auth(format!("invalid {}: {e}", pairing_path.display())))?;
    if pairing.access_token.trim().is_empty() || pairing.node_id.trim().is_empty() {
        return Err(BackendError::Auth(
            "Muse pairing.json is missing access_token or node_id; pair again".to_string(),
        ));
    }
    Ok((identity, pairing))
}

fn load_sdk_token(
    config: &AppConfig,
    dotenv_path: Option<&Path>,
    state_dir: &Path,
) -> Option<String> {
    if let Some(tok) =
        resolve_optional_secret(&config.backends.muse_gadget_call.sdk_token_env, dotenv_path)
    {
        return Some(tok);
    }
    let path = state_dir.join("sdk_token");
    std::fs::read_to_string(path)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn api_root(pairing: &MusePairing) -> String {
    let candidate = pairing.api_url_v2.trim();
    if candidate == "https://api.muse.ai" || candidate == "https://hatch-api.meta.ai" {
        candidate.to_string()
    } else {
        DEFAULT_API_BASE.to_string()
    }
}

pub async fn fetch_vms_with_refresh(
    http: &reqwest::Client,
    state_dir: &Path,
    identity: &MuseIdentity,
    pairing: &mut MusePairing,
    sdk_token: Option<&str>,
) -> Result<Vec<MuseVmInfo>, BackendError> {
    let root = api_root(pairing);
    match fetch_vms_once(http, &root, &pairing.access_token).await {
        Ok((vms, 200)) => Ok(vms),
        Ok((_, 401)) => {
            if pairing.refresh_token.trim().is_empty() {
                return Err(BackendError::Auth(
                    "Muse device token expired and no refresh_token available; pair again".into(),
                ));
            }
            info!("Muse device token rejected (401); refreshing via /device_token/refresh");
            let refreshed = refresh_device_token(
                http,
                &root,
                &pairing.refresh_token,
                &identity.device_id(),
                sdk_token,
            )
            .await?;
            pairing.access_token = refreshed.0;
            pairing.refresh_token = refreshed.1;
            if let Err(err) = save_pairing_atomic(state_dir, pairing) {
                warn!(%err, "Failed to persist refreshed Muse pairing tokens");
            }
            let (vms, status) = fetch_vms_once(http, &root, &pairing.access_token).await?;
            if status != 200 {
                return Err(BackendError::Auth(format!(
                    "Muse /fetch_vms returned HTTP {status} after token refresh"
                )));
            }
            Ok(vms)
        }
        Ok((_, status)) => Err(BackendError::Unavailable(format!(
            "Muse /fetch_vms returned HTTP {status}"
        ))),
        Err(err) => Err(err),
    }
}

async fn fetch_vms_once(
    http: &reqwest::Client,
    root: &str,
    access_token: &str,
) -> Result<(Vec<MuseVmInfo>, u16), BackendError> {
    let url = format!("{root}/fetch_vms");
    let resp = http
        .get(&url)
        .header("Authorization", format!("Bearer {access_token}"))
        .header("X-API-Version", "1.0.0")
        .header(
            "User-Agent",
            format!("dotdot/{}", env!("CARGO_PKG_VERSION")),
        )
        .timeout(Duration::from_secs(15))
        .send()
        .await
        .map_err(|e| BackendError::Unavailable(format!("Muse /fetch_vms request failed: {e}")))?;

    let status = resp.status().as_u16();
    if status != 200 {
        return Ok((Vec::new(), status));
    }
    let body: serde_json::Value = resp
        .json()
        .await
        .map_err(|e| BackendError::Runtime(format!("invalid /fetch_vms JSON: {e}")))?;
    if let Some(title) = body.get("error_title").and_then(|v| v.as_str())
        && !title.is_empty()
    {
        return Err(BackendError::Unavailable(format!(
            "Muse /fetch_vms error: {title}"
        )));
    }
    let mut vms = Vec::new();
    if let Some(list) = body.get("vm_list").and_then(|v| v.as_array()) {
        for entry in list {
            let vm_id = entry
                .get("vm_id")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string();
            let vm_auth_token = entry
                .get("vm_auth_token")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string();
            if !vm_id.is_empty() && !vm_auth_token.is_empty() {
                vms.push(MuseVmInfo {
                    vm_id,
                    vm_name: entry
                        .get("vm_name")
                        .and_then(|v| v.as_str())
                        .unwrap_or_default()
                        .to_string(),
                    vm_auth_token,
                    is_default: entry
                        .get("default")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false),
                });
            }
        }
    }
    Ok((vms, status))
}

async fn refresh_device_token(
    http: &reqwest::Client,
    root: &str,
    refresh_token: &str,
    device_id: &str,
    sdk_token: Option<&str>,
) -> Result<(String, String), BackendError> {
    let raw_refresh = refresh_token
        .rsplit_once(':')
        .map(|(_, tail)| tail)
        .unwrap_or(refresh_token);
    let mut body = json!({ "device_id": device_id });
    if let Some(tok) = sdk_token {
        body["sdk_token"] = json!(tok);
    }
    let resp = http
        .post(format!("{root}/device_token/refresh"))
        .header(
            "Authorization",
            format!("Bearer hatch_refresh:{raw_refresh}"),
        )
        .header(
            "User-Agent",
            format!("dotdot/{}", env!("CARGO_PKG_VERSION")),
        )
        .json(&body)
        .timeout(Duration::from_secs(15))
        .send()
        .await
        .map_err(|e| BackendError::Unavailable(format!("Muse token refresh failed: {e}")))?;

    if resp.status().as_u16() == 401 {
        return Err(BackendError::Auth(
            "Muse refresh token rejected (401); device must be paired again".into(),
        ));
    }
    if !resp.status().is_success() {
        return Err(BackendError::Unavailable(format!(
            "Muse token refresh HTTP {}",
            resp.status()
        )));
    }
    let raw: serde_json::Value = resp
        .json()
        .await
        .map_err(|e| BackendError::Runtime(format!("invalid token refresh JSON: {e}")))?;
    let payload = raw.get("payload").filter(|v| v.is_object()).unwrap_or(&raw);
    let access = payload
        .get("access_token")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let refresh = payload
        .get("refresh_token")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    if access.is_empty() || refresh.is_empty() {
        return Err(BackendError::Auth(
            "Muse token refresh response missing access_token/refresh_token".into(),
        ));
    }
    Ok((access, refresh))
}

fn save_pairing_atomic(state_dir: &Path, pairing: &MusePairing) -> Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;

    let tmp = state_dir.join(format!("pairing.{}.tmp", Uuid::new_v4()));
    let final_path = state_dir.join("pairing.json");
    let bytes = serde_json::to_vec_pretty(pairing)?;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&tmp)?;
    if let Err(err) = file
        .write_all(&bytes)
        .and_then(|_| std::fs::rename(&tmp, final_path))
    {
        let _ = std::fs::remove_file(tmp);
        return Err(err.into());
    }
    Ok(())
}

fn select_vm<'a>(
    vms: &'a [MuseVmInfo],
    explicit_vm_id: &str,
    preferred_vm_id: &str,
) -> Result<&'a MuseVmInfo, BackendError> {
    if !explicit_vm_id.trim().is_empty() {
        return vms
            .iter()
            .find(|v| v.vm_id == explicit_vm_id.trim())
            .ok_or_else(|| {
                BackendError::Unavailable(format!(
                    "configured Muse vm_id `{explicit_vm_id}` not found among {} leased VMs",
                    vms.len()
                ))
            });
    }
    if !preferred_vm_id.trim().is_empty()
        && let Some(vm) = vms.iter().find(|v| v.vm_id == preferred_vm_id.trim())
    {
        return Ok(vm);
    }
    vms.iter()
        .find(|v| v.is_default)
        .or_else(|| vms.first())
        .ok_or_else(|| {
            BackendError::Unavailable("no leased Muse VMs returned by /fetch_vms".into())
        })
}

// ============================================================================
// PCM16LE 16 kHz <-> 24 kHz linear resampler
// ============================================================================

pub fn resample_pcm16_linear(pcm: &[u8], src_rate: u32, dst_rate: u32) -> Vec<u8> {
    if src_rate == dst_rate || pcm.len() < 2 {
        return pcm.to_vec();
    }
    let in_samples: Vec<i16> = pcm
        .as_chunks::<2>()
        .0
        .iter()
        .map(|&c| i16::from_le_bytes(c))
        .collect();
    if in_samples.is_empty() {
        return Vec::new();
    }
    let out_len = ((in_samples.len() as u64 * dst_rate as u64) / src_rate as u64).max(1) as usize;
    let ratio = src_rate as f64 / dst_rate as f64;
    let mut out = Vec::with_capacity(out_len * 2);
    let last = in_samples.len() - 1;
    for i in 0..out_len {
        let pos = i as f64 * ratio;
        let idx = (pos.floor() as usize).min(last);
        let next = (idx + 1).min(last);
        let frac = pos - idx as f64;
        let s0 = in_samples[idx] as f64;
        let s1 = in_samples[next] as f64;
        let val = (s0 + (s1 - s0) * frac)
            .round()
            .clamp(i16::MIN as f64, i16::MAX as f64) as i16;
        out.extend_from_slice(&val.to_le_bytes());
    }
    out
}

fn iso8601_utc_ms(t: SystemTime) -> String {
    let dur = t.duration_since(UNIX_EPOCH).unwrap_or_default();
    let secs = dur.as_secs() as i64;
    let ms = dur.subsec_millis();
    // Civil date from days since 1970-01-01 (Howard Hinnant algorithm).
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let hour = rem / 3600;
    let min = (rem % 3600) / 60;
    let sec = rem % 60;
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    format!("{year:04}-{m:02}-{d:02}T{hour:02}:{min:02}:{sec:02}.{ms:03}Z")
}

// ============================================================================
// Active Realtime Voice Call Session
// ============================================================================

enum CallCommand {
    UplinkPcm(Vec<u8>),
    Stop(String),
}

struct ActiveCall {
    cmd_tx: mpsc::Sender<CallCommand>,
    task: JoinHandle<()>,
}

struct Inner {
    events: Option<mpsc::Sender<BackendEvent>>,
    active: Option<ActiveCall>,
}

pub struct MuseGadgetBackend {
    config: AppConfig,
    dotenv_path: Option<PathBuf>,
    http: reqwest::Client,
    inner: Arc<Mutex<Inner>>,
    call_active_flag: Arc<AtomicBool>,
    muted_flag: Arc<AtomicBool>,
    uplink_held: Arc<AtomicBool>,
}

impl MuseGadgetBackend {
    pub fn new(config: AppConfig, dotenv_path: Option<PathBuf>) -> Self {
        Self {
            config,
            dotenv_path,
            http: reqwest::Client::new(),
            inner: Arc::new(Mutex::new(Inner {
                events: None,
                active: None,
            })),
            call_active_flag: Arc::new(AtomicBool::new(false)),
            muted_flag: Arc::new(AtomicBool::new(false)),
            uplink_held: Arc::new(AtomicBool::new(false)),
        }
    }
}

async fn establish_noise_session(
    vm_id: &str,
    vm_auth_token: &str,
    app_id: &str,
) -> Result<(
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    NoiseSession,
)> {
    // The SDK allows only this ingress to receive the VM bearer token.
    let mut url = Url::parse(&format!("wss://{DEFAULT_NOISE_HOST}/v1/noise"))?;
    url.query_pairs_mut()
        .append_pair("vm_id", vm_id)
        .append_pair("app_id", app_id);

    let mut req = url.as_str().into_client_request()?;
    req.headers_mut().insert(
        http::header::AUTHORIZATION,
        format!("Bearer {vm_auth_token}").parse()?,
    );
    req.headers_mut().insert(
        http::header::USER_AGENT,
        format!("dotdot/{}", env!("CARGO_PKG_VERSION")).parse()?,
    );

    let (mut ws, _) = tokio::time::timeout(Duration::from_secs(20), connect_async(req))
        .await
        .map_err(|_| anyhow::anyhow!("timed out connecting to Muse Noise ingress"))??;

    let params: snow::params::NoiseParams = NOISE_PARAMS.parse()?;
    let builder = snow::Builder::new(params);
    let keypair = builder.generate_keypair()?;
    let mut hs = builder
        .local_private_key(&keypair.private)
        .build_initiator()?;

    let mut buf = vec![0u8; MAX_NOISE_MSG];
    let n1 = hs.write_message(&[], &mut buf)?;
    ws.send(Message::Binary(buf[..n1].to_vec().into())).await?;

    let msg2 = loop {
        match tokio::time::timeout(Duration::from_secs(20), ws.next()).await {
            Ok(Some(Ok(Message::Binary(b)))) => break b,
            Ok(Some(Ok(Message::Ping(p)))) => {
                let _ = ws.send(Message::Pong(p)).await;
            }
            Ok(Some(Ok(Message::Text(_)))) => {
                bail!("Noise handshake received unexpected text frame")
            }
            Ok(Some(Ok(Message::Close(_)))) | Ok(None) => {
                bail!("WebSocket closed during Noise handshake")
            }
            Ok(Some(Err(e))) => return Err(e.into()),
            Ok(Some(Ok(_))) => {}
            Err(_) => bail!("timed out waiting for Noise message 2"),
        }
    };
    let mut payload_buf = vec![0u8; MAX_NOISE_MSG];
    let _ = hs.read_message(&msg2, &mut payload_buf)?;

    let n3 = hs.write_message(&[], &mut buf)?;
    ws.send(Message::Binary(buf[..n3].to_vec().into())).await?;

    let transport = hs.into_transport_mode()?;
    Ok((
        ws,
        NoiseSession {
            transport,
            decoder: NoiseFrameDecoder::new(),
            next_stream_id: 1,
        },
    ))
}

fn extract_audio_pcm24k(event: &serde_json::Value) -> Option<Vec<u8>> {
    let kind = event.get("type")?.as_str()?;
    let b64 = match kind {
        "continuous_audio_video.delta" => {
            event.get("audio_delta")?.get("audio_frames")?.as_str()?
        }
        "response.output_audio.delta" | "response.audio.delta" => event.get("delta")?.as_str()?,
        _ => return None,
    };
    base64::engine::general_purpose::STANDARD.decode(b64).ok()
}

fn is_remote_stop(event: &serde_json::Value) -> bool {
    if event.get("type").and_then(|v| v.as_str()) != Some("conversation.item.added") {
        return false;
    }
    let Some(item) = event.get("item").and_then(|v| v.as_object()) else {
        return false;
    };
    item.get("type").and_then(|v| v.as_str()) == Some("session_control")
        && item
            .get("name")
            .and_then(|v| v.as_str())
            .is_some_and(|n| n.trim().eq_ignore_ascii_case("stop"))
}

impl VoiceBackend for MuseGadgetBackend {
    fn name(&self) -> &'static str {
        "muse-gadget-call"
    }

    fn start(&self, events: mpsc::Sender<BackendEvent>) -> BoxFuture<'_, Result<(), BackendError>> {
        Box::pin(async move {
            let state_dir = self.config.resolve_muse_gadget_state_dir();
            match load_pairing_state(&state_dir) {
                Ok((_, pairing)) => {
                    info!(
                        node_id = %pairing.node_id,
                        state_dir = %state_dir.display(),
                        "Muse Gadget API backend ready"
                    );
                }
                Err(err) => {
                    warn!(%err, "Muse Gadget credentials not paired yet; bridge will report auth_required on trigger");
                }
            }
            let mut inner = self.inner.lock().await;
            inner.events = Some(events);
            Ok(())
        })
    }

    fn start_call(&self) -> BoxFuture<'_, Result<(), BackendError>> {
        Box::pin(async move {
            {
                let inner = self.inner.lock().await;
                if inner.active.is_some() {
                    return Ok(());
                }
            }

            let state_dir = self.config.resolve_muse_gadget_state_dir();
            let (identity, mut pairing) = load_pairing_state(&state_dir)?;
            let sdk_token = load_sdk_token(&self.config, self.dotenv_path.as_deref(), &state_dir);

            let vms = fetch_vms_with_refresh(
                &self.http,
                &state_dir,
                &identity,
                &mut pairing,
                sdk_token.as_deref(),
            )
            .await?;

            let cfg = self.config.backends.muse_gadget_call.clone();
            let vm = select_vm(&vms, &cfg.vm_id, &pairing.preferred_vm_id)?.clone();
            let app_id = if cfg.app_id.trim().is_empty() {
                "hatch-web".to_string()
            } else {
                cfg.app_id.clone()
            };

            info!(
                vm_id = %vm.vm_id,
                vm_name = %vm.vm_name,
                noise_host = DEFAULT_NOISE_HOST,
                "Connecting to Muse Gadget realtime voice API over Noise XX"
            );

            let (mut ws, mut noise) =
                establish_noise_session(&vm.vm_id, &vm.vm_auth_token, &app_id)
                    .await
                    .map_err(|e| BackendError::Unavailable(e.to_string()))?;

            let call_id = Uuid::new_v4().to_string();
            let started_at = SystemTime::now();
            let path = format!("/voice/realtime?call_id={call_id}");
            let (voice_stream_id, open_frames) = noise
                .start_stream_request(
                    "POST",
                    &path,
                    vec![Header {
                        key: "Content-Type".to_string(),
                        value: "application/x-ndjson; charset=utf-8".to_string(),
                    }],
                )
                .map_err(|e| BackendError::Runtime(e.to_string()))?;
            for f in open_frames {
                ws.send(Message::Binary(f.into()))
                    .await
                    .map_err(|e| BackendError::Unavailable(e.to_string()))?;
            }

            // Send admission + end_call_stop capability offer.
            let mut start_evt = json!({
                "type": "hatch.voice.call.start",
                "call_id": call_id,
                "device_id": pairing.node_id,
                "call_media_type": "audio",
                "proactive_greeting_enabled": false,
                "screen": false,
            });
            if !cfg.thread_id.trim().is_empty() {
                start_evt["thread_id"] = json!(cfg.thread_id.trim());
            }
            let offer_evt = json!({
                "type": "hatch.voice.capability.offer",
                "end_call_stop": 1
            });
            let mut init_ndjson = serde_json::to_vec(&start_evt).unwrap_or_default();
            init_ndjson.push(b'\n');
            init_ndjson.extend_from_slice(&serde_json::to_vec(&offer_evt).unwrap_or_default());
            init_ndjson.push(b'\n');

            for f in noise
                .encrypt_body_chunk(voice_stream_id, init_ndjson, false)
                .map_err(|e| BackendError::Runtime(e.to_string()))?
            {
                ws.send(Message::Binary(f.into()))
                    .await
                    .map_err(|e| BackendError::Unavailable(e.to_string()))?;
            }

            // Wait for HTTP 200 response + hatch.voice.session readiness.
            let mut ndjson_buf = Vec::<u8>::new();
            let mut admitted_thread_id: Option<String> = if cfg.thread_id.trim().is_empty() {
                None
            } else {
                Some(cfg.thread_id.trim().to_string())
            };
            let mut http_status: Option<i32> = None;
            let ready_deadline = Instant::now() + Duration::from_secs(25);
            let mut session_ready = false;

            while !session_ready {
                let remaining = ready_deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    let _ = ws.close(None).await;
                    return Err(BackendError::Unavailable(
                        "timed out waiting for Muse /voice/realtime readiness".into(),
                    ));
                }
                let next_msg = tokio::time::timeout(remaining, ws.next())
                    .await
                    .map_err(|_| {
                        BackendError::Unavailable(
                            "timed out waiting for Muse /voice/realtime response".into(),
                        )
                    })?;
                match next_msg {
                    Some(Ok(Message::Binary(bytes))) => {
                        let frame = noise
                            .decrypt_frame(&bytes)
                            .map_err(|e| BackendError::Runtime(e.to_string()))?;
                        let Some(frame) = frame else { continue };
                        if frame.stream_id != voice_stream_id {
                            continue;
                        }
                        match frame.payload {
                            ServiceFramePayload::Response(resp) => {
                                http_status = Some(resp.status);
                                if resp.status != 200 {
                                    let body_text = String::from_utf8_lossy(&resp.body);
                                    let _ = ws.close(None).await;
                                    return Err(BackendError::Unavailable(format!(
                                        "Muse /voice/realtime rejected call with HTTP {}: {}",
                                        resp.status,
                                        body_text.trim()
                                    )));
                                }
                                ndjson_buf.extend_from_slice(&resp.body);
                            }
                            ServiceFramePayload::BodyChunk(chunk) => {
                                ndjson_buf.extend_from_slice(&chunk.data);
                                if chunk.end_body && !session_ready {
                                    return Err(BackendError::Unavailable(
                                        "Muse /voice/realtime stream closed before readiness"
                                            .into(),
                                    ));
                                }
                            }
                            ServiceFramePayload::Reset(reset) => {
                                return Err(BackendError::Unavailable(format!(
                                    "Muse /voice/realtime stream reset (code={}): {}",
                                    reset.code, reset.reason
                                )));
                            }
                            ServiceFramePayload::Request(_) => {}
                        }

                        while let Some(nl) = ndjson_buf.iter().position(|&b| b == b'\n') {
                            let line: Vec<u8> = ndjson_buf.drain(..=nl).collect();
                            let trimmed = std::str::from_utf8(&line).unwrap_or_default().trim();
                            if trimmed.is_empty() {
                                continue;
                            }
                            if let Ok(evt) = serde_json::from_str::<serde_json::Value>(trimmed) {
                                let kind = evt.get("type").and_then(|v| v.as_str()).unwrap_or("");
                                if kind == "hatch.voice.session" {
                                    if let Some(tid) = evt.get("thread_id").and_then(|v| v.as_str())
                                        && !tid.trim().is_empty()
                                    {
                                        admitted_thread_id = Some(tid.to_string());
                                    }
                                    session_ready = true;
                                    break;
                                } else if kind == "error" {
                                    let msg = evt
                                        .pointer("/error/message")
                                        .and_then(|v| v.as_str())
                                        .unwrap_or("voice session error");
                                    return Err(BackendError::Unavailable(format!(
                                        "Muse voice error before readiness: {msg}"
                                    )));
                                }
                            }
                        }
                    }
                    Some(Ok(Message::Ping(p))) => {
                        let _ = ws.send(Message::Pong(p)).await;
                    }
                    Some(Ok(Message::Close(_))) | None => {
                        return Err(BackendError::Unavailable(format!(
                            "Muse Noise connection closed before readiness (status={http_status:?})"
                        )));
                    }
                    Some(Err(e)) => {
                        return Err(BackendError::Unavailable(format!(
                            "Muse Noise transport error: {e}"
                        )));
                    }
                    _ => {}
                }
            }

            info!(
                %call_id,
                thread_id = admitted_thread_id.as_deref().unwrap_or(""),
                "Muse Gadget realtime voice call is live"
            );

            let events_tx = {
                let inner = self.inner.lock().await;
                inner.events.clone()
            };
            let (cmd_tx, mut cmd_rx) = mpsc::channel::<CallCommand>(128);
            let call_active_flag = Arc::clone(&self.call_active_flag);
            let muted_flag = Arc::clone(&self.muted_flag);
            let uplink_held = Arc::clone(&self.uplink_held);
            let inner_ref = Arc::clone(&self.inner);

            let rms_thresh = cfg.speaking_rms_threshold;
            let hold = Duration::from_millis(cfg.speaking_hold_ms);
            let half_duplex = cfg.half_duplex;

            uplink_held.store(false, Ordering::Release);
            call_active_flag.store(true, Ordering::Release);
            if let Some(tx) = &events_tx {
                let _ = tx
                    .send(BackendEvent::State {
                        state: SessionState::Listening,
                        reason: None,
                    })
                    .await;
            }

            let mut inner = self.inner.lock().await;
            let task = tokio::spawn(async move {
                let mut uplink_16k_buf = Vec::<u8>::with_capacity(UPLINK_16K_FRAME_SAMPLES * 4);
                let mut downlink_16k_buf = Vec::<u8>::with_capacity(DOWNLINK_16K_CHUNK_BYTES * 8);
                let mut downlink_queue = std::collections::VecDeque::<Vec<u8>>::with_capacity(256);
                const MAX_DOWNLINK_QUEUE_FRAMES: usize = 250; // 5 seconds @ 20ms
                let mut speaking = false;
                let mut last_loud: Option<Instant> = None;
                let mut input_held = false;
                let mut end_reason = "remote_end".to_string();

                let mut ping_ticker = tokio::time::interval(Duration::from_secs(20));
                ping_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                ping_ticker.tick().await;

                let mut playout_ticker = tokio::time::interval(Duration::from_millis(20));
                playout_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                playout_ticker.tick().await;

                loop {
                    uplink_held.store(input_held || (half_duplex && speaking), Ordering::Release);
                    tokio::select! {
                        _ = ping_ticker.tick() => {
                            if ws.send(Message::Ping(Vec::new().into())).await.is_err() {
                                break;
                            }
                        }
                        _ = playout_ticker.tick() => {
                            let now = Instant::now();
                            if let Some(frame) = downlink_queue.pop_front() {
                                let rms = compute_pcm16_rms(&frame);
                                if rms >= rms_thresh {
                                    last_loud = Some(now);
                                    if !speaking {
                                        speaking = true;
                                        if let Some(tx) = &events_tx {
                                            let _ = tx.send(BackendEvent::State {
                                                state: SessionState::Speaking,
                                                reason: None,
                                            }).await;
                                        }
                                    }
                                } else if speaking
                                    && last_loud
                                        .map(|t| now.duration_since(t) >= hold)
                                        .unwrap_or(true)
                                {
                                    speaking = false;
                                    if let Some(tx) = &events_tx {
                                        let _ = tx.send(BackendEvent::State {
                                            state: SessionState::Listening,
                                            reason: None,
                                        }).await;
                                    }
                                }
                                if let Some(tx) = &events_tx {
                                    let _ = tx.send(BackendEvent::DownlinkPcm(frame)).await;
                                }
                            } else if speaking
                                && last_loud
                                    .map(|t| now.duration_since(t) >= hold)
                                    .unwrap_or(true)
                            {
                                speaking = false;
                                if let Some(tx) = &events_tx {
                                    let _ = tx.send(BackendEvent::State {
                                        state: SessionState::Listening,
                                        reason: None,
                                    }).await;
                                }
                            }
                        }
                        cmd = cmd_rx.recv() => {
                            match cmd {
                                Some(CallCommand::UplinkPcm(pcm16)) => {
                                    if muted_flag.load(Ordering::Acquire) || input_held || (half_duplex && speaking) {
                                        continue;
                                    }
                                    uplink_16k_buf.extend_from_slice(&pcm16);
                                    let needed = UPLINK_16K_FRAME_SAMPLES * 2;
                                    while uplink_16k_buf.len() >= needed {
                                        let chunk16: Vec<u8> = uplink_16k_buf.drain(..needed).collect();
                                        let pcm24 = resample_pcm16_linear(&chunk16, ECHO_SAMPLE_RATE, MUSE_SAMPLE_RATE);
                                        let b64 = base64::engine::general_purpose::STANDARD.encode(&pcm24);
                                        let ts_ms = SystemTime::now()
                                            .duration_since(UNIX_EPOCH)
                                            .map(|d| d.as_millis() as u64)
                                            .unwrap_or(0);
                                        let evt = json!({
                                            "type": "input_audio_buffer.append",
                                            "audio": b64,
                                            "send_timestamp_ms": ts_ms,
                                        });
                                        let mut line = serde_json::to_vec(&evt).unwrap_or_default();
                                        line.push(b'\n');
                                        match noise.encrypt_body_chunk(voice_stream_id, line, false) {
                                            Ok(frames) => {
                                                let mut ok = true;
                                                for f in frames {
                                                    if ws.send(Message::Binary(f.into())).await.is_err() {
                                                        ok = false;
                                                        break;
                                                    }
                                                }
                                                if !ok {
                                                    end_reason = "transport_send_failed".to_string();
                                                    break;
                                                }
                                            }
                                            Err(err) => {
                                                warn!(%err, "Noise encrypt uplink failed");
                                                end_reason = "encrypt_failed".to_string();
                                                break;
                                            }
                                        }
                                    }
                                }
                                Some(CallCommand::Stop(reason)) => {
                                    end_reason = reason;
                                    break;
                                }
                                None => {
                                    end_reason = "channel_closed".to_string();
                                    break;
                                }
                            }
                        }
                        incoming = ws.next() => {
                            match incoming {
                                Some(Ok(Message::Binary(bytes))) => {
                                    let frame = match noise.decrypt_frame(&bytes) {
                                        Ok(Some(f)) => f,
                                        Ok(None) => continue,
                                        Err(err) => {
                                            warn!(%err, "Noise decrypt failed");
                                            end_reason = "decrypt_failed".to_string();
                                            break;
                                        }
                                    };
                                    if frame.stream_id != voice_stream_id {
                                        continue;
                                    }
                                    match frame.payload {
                                        ServiceFramePayload::BodyChunk(chunk) => {
                                            ndjson_buf.extend_from_slice(&chunk.data);
                                            let mut stop_now = chunk.end_body;
                                            while let Some(nl) = ndjson_buf.iter().position(|&b| b == b'\n') {
                                                let line: Vec<u8> = ndjson_buf.drain(..=nl).collect();
                                                let trimmed = std::str::from_utf8(&line).unwrap_or_default().trim();
                                                if trimmed.is_empty() {
                                                    continue;
                                                }
                                                let Ok(evt) = serde_json::from_str::<serde_json::Value>(trimmed) else {
                                                    continue;
                                                };
                                                let kind = evt.get("type").and_then(|v| v.as_str()).unwrap_or("");
                                                if kind == "hatch.voice.switch_input_hold"
                                                    && let Some(h) = evt.get("held").and_then(|v| v.as_bool())
                                                {
                                                    input_held = h;
                                                } else if kind == "input_audio_buffer.speech_started" {
                                                    // Barge-in: flush queued playback audio immediately.
                                                    downlink_queue.clear();
                                                    downlink_16k_buf.clear();
                                                    if speaking {
                                                        speaking = false;
                                                        if let Some(tx) = &events_tx {
                                                            let _ = tx.send(BackendEvent::State {
                                                                state: SessionState::Listening,
                                                                reason: None,
                                                            }).await;
                                                        }
                                                    }
                                                } else if is_remote_stop(&evt) {
                                                    info!("Muse requested call hang-up via session_control stop");
                                                    end_reason = "remote_stop".to_string();
                                                    stop_now = true;
                                                    break;
                                                } else if kind == "error"
                                                    && evt.pointer("/error/code").and_then(|v| v.as_str()) == Some("session_dead")
                                                {
                                                    end_reason = "session_dead".to_string();
                                                    stop_now = true;
                                                    break;
                                                }

                                                if let Some(pcm24) = extract_audio_pcm24k(&evt)
                                                    && !pcm24.is_empty()
                                                {
                                                    let pcm16 = resample_pcm16_linear(&pcm24, MUSE_SAMPLE_RATE, ECHO_SAMPLE_RATE);
                                                    downlink_16k_buf.extend_from_slice(&pcm16);
                                                    while downlink_16k_buf.len() >= DOWNLINK_16K_CHUNK_BYTES {
                                                        let chunk = downlink_16k_buf
                                                            .drain(..DOWNLINK_16K_CHUNK_BYTES)
                                                            .collect::<Vec<u8>>();
                                                        while downlink_queue.len() >= MAX_DOWNLINK_QUEUE_FRAMES {
                                                            downlink_queue.pop_front();
                                                        }
                                                        downlink_queue.push_back(chunk);
                                                    }
                                                }
                                            }
                                            if stop_now {
                                                break;
                                            }
                                        }
                                        ServiceFramePayload::Reset(r) => {
                                            warn!(code = r.code, reason = %r.reason, "Muse voice stream reset");
                                            end_reason = "remote_reset".to_string();
                                            break;
                                        }
                                        _ => {}
                                    }
                                }
                                Some(Ok(Message::Ping(p))) => {
                                    let _ = ws.send(Message::Pong(p)).await;
                                }
                                Some(Ok(Message::Close(_))) | None => {
                                    break;
                                }
                                Some(Err(err)) => {
                                    debug!(%err, "Muse Noise WebSocket closed");
                                    break;
                                }
                                _ => {}
                            }
                        }
                    }
                }

                // Best-effort explicit POST /voice/end-call + half-close.
                let mut end_body = json!({
                    "call_id": call_id,
                    "call_started_at": iso8601_utc_ms(started_at),
                    "call_ended_at": iso8601_utc_ms(SystemTime::now()),
                });
                if let Some(tid) = admitted_thread_id {
                    end_body["thread_id"] = json!(tid);
                }
                if let Ok((_, frames)) = noise.encrypt_http_request(
                    "POST",
                    "/voice/end-call",
                    vec![Header {
                        key: "Content-Type".to_string(),
                        value: "application/json".to_string(),
                    }],
                    serde_json::to_vec(&end_body).unwrap_or_default(),
                ) {
                    for f in frames {
                        let _ = ws.send(Message::Binary(f.into())).await;
                    }
                }
                if let Ok(frames) = noise.encrypt_body_chunk(voice_stream_id, Vec::new(), true) {
                    for f in frames {
                        let _ = ws.send(Message::Binary(f.into())).await;
                    }
                }
                let _ = tokio::time::timeout(Duration::from_secs(2), ws.close(None)).await;

                call_active_flag.store(false, Ordering::Release);
                let mut inner = inner_ref.lock().await;
                if let Some(tx) = &events_tx {
                    let _ = tx
                        .send(BackendEvent::State {
                            state: SessionState::Idle,
                            reason: Some(end_reason),
                        })
                        .await;
                }
                if inner
                    .active
                    .as_ref()
                    .is_some_and(|call| call.task.id() == tokio::task::id())
                {
                    inner.active = None;
                }
            });
            inner.active = Some(ActiveCall { cmd_tx, task });
            Ok(())
        })
    }

    fn stop_call(&self, reason: String) -> BoxFuture<'_, Result<(), BackendError>> {
        Box::pin(async move {
            self.call_active_flag.store(false, Ordering::Release);
            let (active, events_tx) = {
                let mut inner = self.inner.lock().await;
                (inner.active.take(), inner.events.clone())
            };
            if let Some(mut call) = active {
                // A stalled socket can also leave the audio command queue full.
                let shutdown = async {
                    let _ = call.cmd_tx.send(CallCommand::Stop(reason.clone())).await;
                    let _ = (&mut call.task).await;
                };
                if tokio::time::timeout(Duration::from_secs(4), shutdown)
                    .await
                    .is_err()
                {
                    warn!(%reason, "Muse call task did not finish within 4s; aborting");
                    call.task.abort();
                    let _ = call.task.await;
                    if let Some(tx) = &events_tx {
                        let _ = tx.try_send(BackendEvent::State {
                            state: SessionState::Idle,
                            reason: Some(reason),
                        });
                    }
                }
            }
            Ok(())
        })
    }

    fn send_uplink_pcm(&self, pcm: Vec<u8>) -> BoxFuture<'_, Result<bool, BackendError>> {
        Box::pin(async move {
            if !self.call_active_flag.load(Ordering::Acquire)
                || self.muted_flag.load(Ordering::Acquire)
                || self.uplink_held.load(Ordering::Acquire)
            {
                return Ok(false);
            }
            let tx = {
                let inner = self.inner.lock().await;
                inner.active.as_ref().map(|a| a.cmd_tx.clone())
            };
            Ok(tx.is_some_and(|tx| tx.try_send(CallCommand::UplinkPcm(pcm)).is_ok()))
        })
    }

    fn set_muted(&self, muted: bool) -> BoxFuture<'_, Result<(), BackendError>> {
        Box::pin(async move {
            self.muted_flag.store(muted, Ordering::Release);
            Ok(())
        })
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let _ = self.stop_call("bridge_shutdown".to_string()).await;
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stop_aborts_stalled_call_even_with_a_full_audio_queue() {
        let backend = MuseGadgetBackend::new(AppConfig::default(), None);
        let (events, mut rx) = mpsc::channel(1);
        let (cmd_tx, cmd_rx) = mpsc::channel(1);
        cmd_tx
            .try_send(CallCommand::UplinkPcm(vec![0; 640]))
            .unwrap();
        let task = tokio::spawn(async move {
            // Simulate a blocked socket write while still owning the command receiver.
            std::future::pending::<()>().await;
            drop(cmd_rx);
        });
        let handle = task.abort_handle();
        {
            let mut inner = backend.inner.lock().await;
            inner.events = Some(events);
            inner.active = Some(ActiveCall { cmd_tx, task });
        }
        backend.call_active_flag.store(true, Ordering::Release);
        tokio::time::timeout(Duration::from_secs(6), backend.stop_call("button".into()))
            .await
            .expect("stop must bound both enqueue and join")
            .unwrap();
        assert!(handle.is_finished());
        assert!(!backend.call_active_flag.load(Ordering::Acquire));
        assert!(backend.inner.lock().await.active.is_none());
        assert!(matches!(rx.try_recv(), Ok(BackendEvent::State {
            state: SessionState::Idle, reason: Some(reason)
        }) if reason == "button"));
    }

    #[test]
    fn snow_noise_xx_handshake_and_envelope_roundtrip() {
        let params: snow::params::NoiseParams = NOISE_PARAMS.parse().unwrap();
        let init_builder = snow::Builder::new(params.clone());
        let init_kp = init_builder.generate_keypair().unwrap();
        let mut init = init_builder
            .local_private_key(&init_kp.private)
            .build_initiator()
            .unwrap();

        let resp_builder = snow::Builder::new(params);
        let resp_kp = resp_builder.generate_keypair().unwrap();
        let mut resp = resp_builder
            .local_private_key(&resp_kp.private)
            .build_responder()
            .unwrap();

        let mut m1 = vec![0u8; 1024];
        let mut m2 = vec![0u8; 1024];
        let mut m3 = vec![0u8; 1024];
        let mut tmp = vec![0u8; 1024];

        let n1 = init.write_message(&[], &mut m1).unwrap();
        assert_eq!(n1, 32);
        resp.read_message(&m1[..n1], &mut tmp).unwrap();
        let n2 = resp.write_message(&[], &mut m2).unwrap();
        init.read_message(&m2[..n2], &mut tmp).unwrap();
        let n3 = init.write_message(&[], &mut m3).unwrap();
        resp.read_message(&m3[..n3], &mut tmp).unwrap();

        let mut client = NoiseSession {
            transport: init.into_transport_mode().unwrap(),
            decoder: NoiseFrameDecoder::new(),
            next_stream_id: 1,
        };
        let mut server_transport = resp.into_transport_mode().unwrap();
        let mut server_dec = NoiseFrameDecoder::new();

        // Client encrypts POST /voice/realtime
        let (sid, frames) = client
            .start_stream_request(
                "POST",
                "/voice/realtime?call_id=test",
                vec![Header {
                    key: "Content-Type".into(),
                    value: "application/x-ndjson".into(),
                }],
            )
            .unwrap();
        assert_eq!(sid, 1);
        assert_eq!(frames.len(), 1);

        let mut plain = vec![0u8; MAX_NOISE_MSG];
        let n = server_transport
            .read_message(&frames[0], &mut plain)
            .unwrap();
        let reassembled = server_dec.decode(&plain[..n]).unwrap().unwrap();
        // Verify ServiceRequest field 2 contains ServiceFrame
        let mut off = 0;
        let (f, wt) = read_key(&reassembled, &mut off).unwrap();
        assert_eq!(f, 2);
        assert_eq!(wt, WIRE_DELIMITED);
        let sf_bytes = read_delimited(&reassembled, &mut off).unwrap();
        assert!(!sf_bytes.is_empty());

        // Server sends ApplicationResponse(200) back to client
        let mut resp_proto = Vec::new();
        encode_varint_field(1, 200, &mut resp_proto);
        encode_bytes_field(3, b"{\"type\":\"hatch.voice.session\"}\n", &mut resp_proto);
        let mut sf_proto = Vec::new();
        encode_varint_field(1, 1, &mut sf_proto);
        encode_bytes_field(3, &resp_proto, &mut sf_proto);
        let mut svc_resp = Vec::new();
        encode_bytes_field(1, &sf_proto, &mut svc_resp);
        let nf = encode_noise_frames(&svc_resp);
        let cn = server_transport.write_message(&nf[0], &mut plain).unwrap();

        let decoded = client.decrypt_frame(&plain[..cn]).unwrap().unwrap();
        assert_eq!(decoded.stream_id, 1);
        match decoded.payload {
            ServiceFramePayload::Response(r) => {
                assert_eq!(r.status, 200);
                assert_eq!(r.body, b"{\"type\":\"hatch.voice.session\"}\n");
            }
            other => panic!("expected Response, got {other:?}"),
        }
    }

    #[test]
    fn resamples_16k_and_24k_proportionally() {
        let pcm16 = vec![0u8; 640 * 2]; // 40ms @ 16kHz
        let pcm24 = resample_pcm16_linear(&pcm16, 16_000, 24_000);
        assert_eq!(pcm24.len(), 960 * 2); // 40ms @ 24kHz
        let back16 = resample_pcm16_linear(&pcm24, 24_000, 16_000);
        assert_eq!(back16.len(), 640 * 2);
    }

    #[test]
    fn parses_realtime_voice_audio_and_stop_events() {
        let b64 = base64::engine::general_purpose::STANDARD.encode([1u8, 2, 3, 4]);
        let continuous = json!({
            "type": "continuous_audio_video.delta",
            "audio_delta": {"audio_frames": b64, "format": {"type": "audio/pcm", "rate": 24000}}
        });
        assert_eq!(extract_audio_pcm24k(&continuous).unwrap(), vec![1, 2, 3, 4]);

        let stop = json!({
            "type": "conversation.item.added",
            "item": {"type": "session_control", "call_id": "ctrl-1", "name": "stop"}
        });
        assert!(is_remote_stop(&stop));
    }

    #[tokio::test]
    #[ignore = "requires paired Muse Gadget credentials in ~/.config/dotdot/musegadget"]
    async fn live_muse_gadget_call_smoke() {
        let cfg = AppConfig::default();
        let backend = MuseGadgetBackend::new(cfg, None);
        let (tx, mut rx) = mpsc::channel(32);
        backend.start(tx).await.expect("start");
        backend.start_call().await.expect("start_call");
        let evt = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("listening state timeout")
            .expect("event");
        assert!(matches!(
            evt,
            BackendEvent::State {
                state: SessionState::Listening,
                ..
            }
        ));
        backend
            .send_uplink_pcm(vec![0u8; 640 * 2])
            .await
            .expect("send_uplink_pcm");
        tokio::time::sleep(Duration::from_millis(250)).await;
        backend
            .stop_call("smoke_test".into())
            .await
            .expect("stop_call");
    }
}
