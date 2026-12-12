use std::fs::OpenOptions;
use std::io::{ErrorKind, Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::io::AsyncWriteExt;
use tokio::io::unix::AsyncFd;
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::protocol::SessionState;

pub const DEFAULT_EARCON_BINARY: &str = "/usr/bin/biscuit-earcon";
const NURA_SETUP_CHIME_WAV: &str = "/usr/share/biscuit/biscuit-setup-chime.wav";
const PROACTIVE_CHIME_TONES_HZ: [f64; 2] = [880.0, 1318.5];
const PROACTIVE_CHIME_TONE: Duration = Duration::from_millis(150);
pub const EV_KEY: u16 = 1;

// ---------------------------------------------------------------------------
// LED Ring Controller (/run/biscuit-ring/control)
// ---------------------------------------------------------------------------

/// Non-blocking writer to Nura's `biscuit-ring` FIFO (`/run/biscuit-ring/control`).
///
/// Opens with `O_WRONLY | O_NONBLOCK` on every write and silently ignores
/// `ENXIO` (no reader), `EWOULDBLOCK`, `EPIPE`, and `ENOENT` so LED updates
/// never stall real-time audio loops.
#[derive(Debug, Clone)]
pub struct RingController {
    fifo_path: PathBuf,
}

impl RingController {
    pub fn new(fifo_path: impl Into<PathBuf>) -> Self {
        Self {
            fifo_path: fifo_path.into(),
        }
    }

    pub fn fifo_path(&self) -> &Path {
        &self.fifo_path
    }

    const CALL_ANIMATIONS: &[&str] =
        &["act_speaking", "act_listening", "act_thinking", "act_error"];

    pub fn command_for_state(state: SessionState) -> &'static str {
        match state {
            SessionState::Idle => "stop act_listening\n",
            SessionState::Connecting => "play act_thinking\n",
            SessionState::Listening => "play act_listening\n",
            SessionState::Speaking => "play act_speaking\n",
            SessionState::Error => "play act_error 3\n",
        }
    }

    pub fn set_state(&self, state: SessionState) -> std::io::Result<bool> {
        if state == SessionState::Idle {
            let mut any_written = false;
            for anim in Self::CALL_ANIMATIONS {
                if self.send_command(&format!("stop {anim}\n"))? {
                    any_written = true;
                }
            }
            return Ok(any_written);
        }
        self.send_command(Self::command_for_state(state))
    }

    pub fn clear(&self) -> std::io::Result<bool> {
        self.set_state(SessionState::Idle)
    }

    /// Write a raw command line to the ring FIFO without blocking.
    ///
    /// Returns `Ok(true)` if written, `Ok(false)` if the FIFO is missing or has
    /// no active reader / would block, and `Err` only on unexpected I/O errors.
    pub fn send_command(&self, cmd: &str) -> std::io::Result<bool> {
        let mut file = match OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&self.fifo_path)
        {
            Ok(f) => f,
            Err(err) if is_ignorable_fifo_error(&err) => {
                debug!(
                    path = %self.fifo_path.display(),
                    error = %err,
                    "Ring FIFO unavailable or no reader; ignoring non-blocking open"
                );
                return Ok(false);
            }
            Err(err) => return Err(err),
        };

        match file.write_all(cmd.as_bytes()) {
            Ok(()) => Ok(true),
            Err(err) if is_ignorable_fifo_error(&err) => {
                debug!(
                    path = %self.fifo_path.display(),
                    error = %err,
                    "Ring FIFO write would block or broken pipe; ignoring"
                );
                Ok(false)
            }
            Err(err) => Err(err),
        }
    }
}

fn is_ignorable_fifo_error(err: &std::io::Error) -> bool {
    if matches!(
        err.kind(),
        ErrorKind::WouldBlock | ErrorKind::BrokenPipe | ErrorKind::NotFound
    ) {
        return true;
    }
    matches!(
        err.raw_os_error(),
        Some(libc::ENXIO | libc::EWOULDBLOCK | libc::EPIPE | libc::ENOENT)
    )
}

// ---------------------------------------------------------------------------
// Hardware Mute Switch Watcher (/run/biscuit-audio/muted)
// ---------------------------------------------------------------------------

/// Parse the contents of `/run/biscuit-audio/muted` (`"1"` = muted, `"0"` = unmuted).
pub fn parse_mute_state(raw: &str) -> Option<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "on" | "muted" => Some(true),
        "0" | "false" | "off" | "unmuted" => Some(false),
        _ => None,
    }
}

/// Read-only observer for Nura's hardware mute state file (`/run/biscuit-audio/muted`).
#[derive(Debug, Clone)]
pub struct MuteWatcher {
    path: PathBuf,
    poll_interval: Duration,
}

impl MuteWatcher {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            poll_interval: Duration::from_millis(100),
        }
    }

    pub fn with_poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval;
        self
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn read_muted_opt(&self) -> Option<bool> {
        let content = std::fs::read_to_string(&self.path).ok()?;
        parse_mute_state(&content)
    }

    /// Read current mute state. Fails closed (`true`, muted) if the state file exists
    /// (or its parent directory exists) but cannot be read or parsed; defaults to `false`
    /// only when the Nura mute directory does not exist (e.g. non-Nura dev host).
    pub fn read_muted(&self) -> bool {
        if let Some(state) = self.read_muted_opt() {
            return state;
        }
        self.path.exists() || self.path.parent().is_some_and(|p| p.exists())
    }

    /// Spawn a background task that polls the mute state file, always updates `muted_flag`
    /// without ever blocking, and broadcasts transitions over `watch::Sender<bool>`.
    pub fn spawn(
        self,
        muted_flag: Arc<AtomicBool>,
        tx: watch::Sender<bool>,
        mut shutdown: watch::Receiver<bool>,
    ) -> JoinHandle<()> {
        let initial = self.read_muted();
        muted_flag.store(initial, Ordering::Release);
        let _ = tx.send(initial);

        tokio::spawn(async move {
            let mut current = initial;
            let mut ticker = tokio::time::interval(self.poll_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                tokio::select! {
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        let next = self.read_muted();
                        if next != current {
                            current = next;
                            muted_flag.store(current, Ordering::Release);
                            info!(muted = current, path = %self.path.display(), "Hardware mute state changed");
                            let _ = tx.send(current);
                        }
                    }
                }
            }
        })
    }
}

// ---------------------------------------------------------------------------
// Action Button evdev Watcher (/dev/input/eventN)
// ---------------------------------------------------------------------------

/// Linux kernel `struct input_event` layout (`<linux/input.h>`).
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct InputEvent {
    pub time: libc::timeval,
    pub type_: u16,
    pub code: u16,
    pub value: i32,
}

impl PartialEq for InputEvent {
    fn eq(&self, other: &Self) -> bool {
        self.time.tv_sec == other.time.tv_sec
            && self.time.tv_usec == other.time.tv_usec
            && self.type_ == other.type_
            && self.code == other.code
            && self.value == other.value
    }
}

impl Eq for InputEvent {}

/// Decode a single Linux `InputEvent` from raw bytes read from `/dev/input/eventN`.
pub fn decode_input_event(bytes: &[u8]) -> Option<InputEvent> {
    if bytes.len() < std::mem::size_of::<InputEvent>() {
        return None;
    }
    // SAFETY: `InputEvent` is `#[repr(C)]` consisting solely of plain integer
    // fields, and we verified `bytes.len() >= size_of::<InputEvent>()`.
    let ev = unsafe { std::ptr::read_unaligned(bytes.as_ptr().cast::<InputEvent>()) };
    Some(ev)
}

/// Returns `true` when `ev` represents a key-down press (`type == EV_KEY`, `value == 1`)
/// for `expected_keycode`.
pub fn is_action_press(ev: &InputEvent, expected_keycode: u16) -> bool {
    ev.type_ == EV_KEY && ev.code == expected_keycode && ev.value == 1
}

/// Find `/dev/input/eventN` whose `/sys/class/input/eventN/device/name` matches `device_name`.
pub fn find_input_device(device_name: &str) -> Option<PathBuf> {
    find_input_device_in(
        Path::new("/sys/class/input"),
        Path::new("/dev/input"),
        device_name,
    )
}

pub fn find_input_device_in(
    sys_class_input: &Path,
    dev_input: &Path,
    device_name: &str,
) -> Option<PathBuf> {
    let entries = std::fs::read_dir(sys_class_input).ok()?;
    let mut events: Vec<(u32, String, PathBuf)> = Vec::new();

    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(num_str) = name.strip_prefix("event")
            && let Ok(num) = num_str.parse::<u32>()
        {
            events.push((num, name, entry.path()));
        }
    }
    events.sort_by_key(|(num, _, _)| *num);

    let target = device_name.trim();
    for (_num, event_name, sys_path) in events {
        let name_file = sys_path.join("device").join("name");
        if let Ok(raw_name) = std::fs::read_to_string(&name_file)
            && raw_name.trim() == target
        {
            return Some(dev_input.join(event_name));
        }
    }
    None
}

/// Async watcher for Nura's physical action button via Linux `evdev`.
#[derive(Debug, Clone)]
pub struct ActionButtonWatcher {
    device_name: String,
    keycode: u16,
}

impl ActionButtonWatcher {
    pub fn new(device_name: impl Into<String>, keycode: u16) -> Self {
        Self {
            device_name: device_name.into(),
            keycode,
        }
    }

    pub fn spawn(
        self,
        tx: mpsc::Sender<()>,
        mut shutdown: watch::Receiver<bool>,
    ) -> JoinHandle<()> {
        tokio::spawn(async move {
            let ev_size = std::mem::size_of::<InputEvent>();
            let mut buf = vec![0u8; ev_size * 16];
            let mut warned_missing = false;

            loop {
                if *shutdown.borrow() {
                    break;
                }

                let Some(dev_path) = find_input_device(&self.device_name) else {
                    if !warned_missing {
                        warn!(
                            device_name = %self.device_name,
                            "Action button evdev device not found; will retry"
                        );
                        warned_missing = true;
                    }
                    tokio::select! {
                        _ = shutdown.changed() => {
                            if *shutdown.borrow() {
                                break;
                            }
                        }
                        _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                    }
                    continue;
                };

                let file = match OpenOptions::new()
                    .read(true)
                    .custom_flags(libc::O_NONBLOCK)
                    .open(&dev_path)
                {
                    Ok(f) => f,
                    Err(err) => {
                        if !warned_missing {
                            warn!(
                                path = %dev_path.display(),
                                error = %err,
                                "Failed to open action button evdev device; will retry"
                            );
                            warned_missing = true;
                        }
                        tokio::select! {
                            _ = shutdown.changed() => {
                                if *shutdown.borrow() {
                                    break;
                                }
                            }
                            _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                        }
                        continue;
                    }
                };

                warned_missing = false;
                // SAFETY: `file` exclusively owns this non-blocking evdev descriptor for the
                // lifetime of the `AsyncFd`.
                let async_fd = match unsafe { AsyncFd::register(file) } {
                    Ok(fd) => fd,
                    Err(err) => {
                        warn!(
                            path = %dev_path.display(),
                            error = %err,
                            "Failed to register action button fd with epoll"
                        );
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        continue;
                    }
                };

                info!(
                    path = %dev_path.display(),
                    device_name = %self.device_name,
                    keycode = self.keycode,
                    "Watching action button"
                );

                loop {
                    let mut guard = tokio::select! {
                        _ = shutdown.changed() => {
                            if *shutdown.borrow() {
                                return;
                            }
                            continue;
                        }
                        ready = async_fd.readable() => {
                            match ready {
                                Ok(g) => g,
                                Err(err) => {
                                    warn!(error = %err, "Action button epoll error");
                                    break;
                                }
                            }
                        }
                    };

                    let read_res = guard.try_io(|inner| inner.get_ref().read(&mut buf));
                    match read_res {
                        Ok(Ok(0)) => {
                            warn!(path = %dev_path.display(), "Action button device EOF");
                            break;
                        }
                        Ok(Ok(n)) => {
                            for chunk in buf[..n].chunks_exact(ev_size) {
                                if let Some(ev) = decode_input_event(chunk)
                                    && is_action_press(&ev, self.keycode)
                                {
                                    debug!(keycode = self.keycode, "Action button pressed");
                                    if tx.send(()).await.is_err() {
                                        return;
                                    }
                                }
                            }
                        }
                        Ok(Err(err)) => {
                            warn!(
                                path = %dev_path.display(),
                                error = %err,
                                "Action button read error; reopening"
                            );
                            break;
                        }
                        Err(_would_block) => continue,
                    }
                }
            }
        })
    }
}

// ---------------------------------------------------------------------------
// Speaker Playback (pw-cat / pacat)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlaybackBinary {
    PwCat(PathBuf),
    PaCat(PathBuf),
}

impl PlaybackBinary {
    pub fn path(&self) -> &Path {
        match self {
            Self::PwCat(p) | Self::PaCat(p) => p,
        }
    }

    pub fn name(&self) -> &'static str {
        match self {
            Self::PwCat(_) => "pw-cat",
            Self::PaCat(_) => "pacat",
        }
    }
}

/// Locate `pw-cat` (preferred) or `pacat` (fallback) on `PATH` or standard system dirs.
pub fn find_playback_binary() -> Option<PlaybackBinary> {
    if let Some(p) = find_executable("pw-cat") {
        return Some(PlaybackBinary::PwCat(p));
    }
    if let Some(p) = find_executable("pacat") {
        return Some(PlaybackBinary::PaCat(p));
    }
    None
}

fn find_executable(name: &str) -> Option<PathBuf> {
    let mut dirs: Vec<PathBuf> = std::env::var_os("PATH")
        .map(|p| std::env::split_paths(&p).collect())
        .unwrap_or_default();
    for fallback in ["/usr/bin", "/usr/local/bin", "/bin"] {
        let p = PathBuf::from(fallback);
        if !dirs.contains(&p) {
            dirs.push(p);
        }
    }
    for dir in dirs {
        let candidate = dir.join(name);
        if is_executable_file(&candidate) {
            return Some(candidate);
        }
    }
    None
}

fn is_executable_file(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    match std::fs::metadata(path) {
        Ok(meta) => meta.is_file() && (meta.permissions().mode() & 0o111 != 0),
        Err(_) => false,
    }
}

/// Streaming raw PCM s16le speaker playback via `pw-cat` (preferred) or `pacat`.
pub struct SpeakerPlayback {
    pipewire_runtime_dir: String,
    sample_rate: u32,
    channels: u16,
    child: Option<Child>,
    stdin: Option<ChildStdin>,
}

impl SpeakerPlayback {
    pub fn new(pipewire_runtime_dir: impl Into<String>, sample_rate: u32, channels: u16) -> Self {
        Self {
            pipewire_runtime_dir: pipewire_runtime_dir.into(),
            sample_rate,
            channels,
            child: None,
            stdin: None,
        }
    }

    pub fn is_running(&self) -> bool {
        self.stdin.is_some()
    }

    pub async fn start(&mut self) -> anyhow::Result<()> {
        if self.stdin.is_some() {
            return Ok(());
        }

        let bin = find_playback_binary()
            .ok_or_else(|| anyhow::anyhow!("neither `pw-cat` nor `pacat` found in PATH"))?;

        let mut cmd = match &bin {
            PlaybackBinary::PwCat(path) => {
                let mut c = Command::new(path);
                c.args([
                    "--playback",
                    "--raw",
                    "--rate",
                    &self.sample_rate.to_string(),
                    "--channels",
                    &self.channels.to_string(),
                    "--format",
                    "s16",
                    "-",
                ]);
                c
            }
            PlaybackBinary::PaCat(path) => {
                let mut c = Command::new(path);
                c.args([
                    "--playback",
                    "--raw",
                    &format!("--rate={}", self.sample_rate),
                    &format!("--channels={}", self.channels),
                    "--format=s16le",
                ]);
                c
            }
        };

        if !self.pipewire_runtime_dir.is_empty() {
            cmd.env("XDG_RUNTIME_DIR", &self.pipewire_runtime_dir);
        }

        cmd.stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);

        let mut child = cmd.spawn().map_err(|e| {
            anyhow::anyhow!("failed to spawn {} for speaker playback: {e}", bin.name())
        })?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| anyhow::anyhow!("{} did not provide stdin handle", bin.name()))?;

        debug!(
            binary = %bin.path().display(),
            rate = self.sample_rate,
            channels = self.channels,
            "Started speaker playback subprocess"
        );
        self.child = Some(child);
        self.stdin = Some(stdin);
        Ok(())
    }

    pub async fn write_pcm(&mut self, pcm: &[u8]) -> anyhow::Result<()> {
        if pcm.is_empty() {
            return Ok(());
        }
        if self.stdin.is_none() {
            self.start().await?;
        }
        if let Some(stdin) = self.stdin.as_mut()
            && let Err(err) = stdin.write_all(pcm).await
        {
            warn!(error = %err, "Speaker playback write failed; resetting playback subprocess");
            self.stop().await;
            return Err(err.into());
        }
        Ok(())
    }

    pub async fn stop(&mut self) {
        self.stdin.take();
        if let Some(mut child) = self.child.take() {
            let _ = tokio::time::timeout(Duration::from_millis(250), child.wait()).await;
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
    }
}

// ---------------------------------------------------------------------------
// Earcon Player (/usr/bin/biscuit-earcon)
// ---------------------------------------------------------------------------

/// Non-blocking fire-and-forget earcon player invoking `/usr/bin/biscuit-earcon <name>`.
#[derive(Debug, Clone)]
pub struct EarconPlayer {
    binary_path: PathBuf,
    pipewire_runtime_dir: String,
    enabled: bool,
}

impl EarconPlayer {
    pub fn new(pipewire_runtime_dir: impl Into<String>, enabled: bool) -> Self {
        Self {
            binary_path: PathBuf::from(DEFAULT_EARCON_BINARY),
            pipewire_runtime_dir: pipewire_runtime_dir.into(),
            enabled,
        }
    }

    pub fn with_binary(mut self, binary_path: impl Into<PathBuf>) -> Self {
        self.binary_path = binary_path.into();
        self
    }

    pub fn binary_path(&self) -> &Path {
        &self.binary_path
    }

    pub fn play(&self, name: &str) {
        if !self.enabled {
            return;
        }
        let Some(trimmed) = valid_earcon_name(name) else {
            warn!(name = %name, "Ignoring invalid earcon name");
            return;
        };
        if !self.binary_path.is_file() {
            debug!(
                path = %self.binary_path.display(),
                name = %trimmed,
                "Earcon binary not present; skipping"
            );
            return;
        }

        match self.command().arg(trimmed).spawn() {
            Ok(mut child) => {
                // Reap the short-lived child asynchronously so we never accumulate zombies.
                tokio::spawn(async move {
                    let _ = child.wait().await;
                });
            }
            Err(err) => {
                debug!(
                    path = %self.binary_path.display(),
                    name = %trimmed,
                    error = %err,
                    "Failed to spawn earcon player"
                );
            }
        }
    }

    /// Plays the chime that announces a server-initiated call, returning only once it has played.
    ///
    /// Nura's `biscuit-earcon` exits 0 without sound for unmapped names, so the named earcon is
    /// used only when it resolves to a sound file; otherwise a synthesized two-tone chime is
    /// written to `speaker`.
    pub async fn play_proactive_chime(
        &self,
        name: &str,
        speaker: &mut SpeakerPlayback,
        sample_rate: u32,
        channels: u16,
    ) -> anyhow::Result<()> {
        let name = valid_earcon_name(name);
        if let Some(name) = name
            && self.resolves_sound(name).await
        {
            return self.run_to_completion(name).await;
        }
        speaker
            .write_pcm(&proactive_chime_pcm(sample_rate, channels))
            .await?;
        speaker.stdin.take();
        let mut child = speaker.child.take().expect("write_pcm started player");
        let status = child.wait().await?;
        anyhow::ensure!(status.success(), "chime player exited with {status}");
        Ok(())
    }

    async fn resolves_sound(&self, name: &str) -> bool {
        if !self.binary_path.is_file() {
            return false;
        }
        let resolved = self
            .command()
            .kill_on_drop(true)
            .args(["--path", name])
            .stdout(Stdio::piped())
            .output()
            .await
            .is_ok_and(|out| out.status.success() && !out.stdout.trim_ascii().is_empty());
        resolved || (name == "setup_mode" && Path::new(NURA_SETUP_CHIME_WAV).is_file())
    }

    async fn run_to_completion(&self, name: &str) -> anyhow::Result<()> {
        let status = self.command().kill_on_drop(true).arg(name).status().await?;
        if !status.success() {
            anyhow::bail!("{} {name} exited with {status}", self.binary_path.display());
        }
        Ok(())
    }

    fn command(&self) -> Command {
        let mut cmd = Command::new(&self.binary_path);
        cmd.stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        if !self.pipewire_runtime_dir.is_empty() {
            cmd.env("XDG_RUNTIME_DIR", &self.pipewire_runtime_dir);
        }
        cmd
    }
}

fn valid_earcon_name(name: &str) -> Option<&str> {
    let trimmed = name.trim();
    let valid = !trimmed.is_empty()
        && trimmed
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
    valid.then_some(trimmed)
}

fn proactive_chime_pcm(sample_rate: u32, channels: u16) -> Vec<u8> {
    let tone_samples = sample_rate as usize * PROACTIVE_CHIME_TONE.as_millis() as usize / 1000;
    let fade_samples = (tone_samples / 10).max(1) as f64;
    let amplitude = 0.3 * f64::from(i16::MAX);
    let mut pcm = Vec::with_capacity(
        PROACTIVE_CHIME_TONES_HZ.len() * tone_samples * usize::from(channels) * 2,
    );
    for freq in PROACTIVE_CHIME_TONES_HZ {
        for i in 0..tone_samples {
            let envelope = (i.min(tone_samples - 1 - i) as f64 / fade_samples).min(1.0);
            let phase = std::f64::consts::TAU * freq * i as f64 / f64::from(sample_rate);
            let sample = ((phase.sin() * envelope * amplitude) as i16).to_le_bytes();
            for _ in 0..channels {
                pcm.extend_from_slice(&sample);
            }
        }
    }
    pcm
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::CString;
    use tempfile::tempdir;

    #[test]
    fn maps_session_states_to_ring_commands() {
        assert_eq!(
            RingController::command_for_state(SessionState::Idle),
            "stop act_listening\n"
        );
        assert_eq!(
            RingController::command_for_state(SessionState::Connecting),
            "play act_thinking\n"
        );
        assert_eq!(
            RingController::command_for_state(SessionState::Listening),
            "play act_listening\n"
        );
        assert_eq!(
            RingController::command_for_state(SessionState::Speaking),
            "play act_speaking\n"
        );
        assert_eq!(
            RingController::command_for_state(SessionState::Error),
            "play act_error 3\n"
        );
    }

    #[test]
    fn ring_controller_does_not_block_on_unread_fifo_or_missing_path() {
        let dir = tempdir().unwrap();

        // Missing path returns Ok(false).
        let missing = RingController::new(dir.path().join("nope"));
        assert!(!missing.set_state(SessionState::Listening).unwrap());

        // Real POSIX FIFO with no reader: O_WRONLY | O_NONBLOCK yields ENXIO -> Ok(false).
        let fifo_path = dir.path().join("control");
        let c_path = CString::new(fifo_path.to_str().unwrap()).unwrap();
        let rc = unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) };
        assert_eq!(rc, 0, "mkfifo failed");

        let ring = RingController::new(&fifo_path);
        assert!(!ring.set_state(SessionState::Speaking).unwrap());

        // Now open a reader end (non-blocking) and verify the command arrives.
        let mut reader = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&fifo_path)
            .unwrap();
        assert!(ring.set_state(SessionState::Listening).unwrap());

        let mut buf = [0u8; 64];
        let n = reader.read(&mut buf).unwrap();
        assert_eq!(&buf[..n], b"play act_listening\n");
    }

    #[test]
    fn parses_mute_state_values_and_reads_file() {
        assert_eq!(parse_mute_state("1\n"), Some(true));
        assert_eq!(parse_mute_state(" 0 "), Some(false));
        assert_eq!(parse_mute_state("muted"), Some(true));
        assert_eq!(parse_mute_state("unmuted"), Some(false));
        assert_eq!(parse_mute_state("unknown"), None);
        assert_eq!(parse_mute_state(""), None);

        let dir = tempdir().unwrap();
        // When the parent Nura runtime directory exists, missing or corrupt mute file fails closed (muted).
        let path = dir.path().join("muted");
        let watcher = MuteWatcher::new(&path);
        assert!(watcher.read_muted());

        // When the Nura directory itself doesn't exist (non-Nura dev host), default is unmuted.
        let non_nura = MuteWatcher::new(dir.path().join("no-such-dir").join("muted"));
        assert!(!non_nura.read_muted());

        std::fs::write(&path, "1\n").unwrap();
        assert!(watcher.read_muted());

        std::fs::write(&path, "corrupt\n").unwrap();
        assert!(watcher.read_muted());

        std::fs::write(&path, "0\n").unwrap();
        assert!(!watcher.read_muted());
    }

    #[test]
    fn decodes_input_event_and_matches_action_press() {
        let ev = InputEvent {
            time: libc::timeval {
                tv_sec: 1_700_000_000,
                tv_usec: 123_456,
            },
            type_: EV_KEY,
            code: 583,
            value: 1,
        };
        let bytes = unsafe {
            std::slice::from_raw_parts(
                (&ev as *const InputEvent).cast::<u8>(),
                std::mem::size_of::<InputEvent>(),
            )
        };

        let decoded = decode_input_event(bytes).expect("must decode valid InputEvent");
        assert_eq!(decoded, ev);
        assert!(is_action_press(&decoded, 583));
        assert!(!is_action_press(&decoded, 114));

        // Release (value = 0) and repeat (value = 2) must not trigger action press.
        let mut release = ev;
        release.value = 0;
        assert!(!is_action_press(&release, 583));

        let mut repeat = ev;
        repeat.value = 2;
        assert!(!is_action_press(&repeat, 583));

        // Short slice must return None.
        assert!(decode_input_event(&bytes[..bytes.len() - 1]).is_none());
    }

    #[test]
    fn finds_evdev_device_from_sysfs_tree() {
        let dir = tempdir().unwrap();
        let sys = dir.path().join("sys");
        let dev = dir.path().join("dev");
        std::fs::create_dir_all(sys.join("event0/device")).unwrap();
        std::fs::create_dir_all(sys.join("event2/device")).unwrap();
        std::fs::write(sys.join("event0/device/name"), "gpio-keys\n").unwrap();
        std::fs::write(sys.join("event2/device/name"), "mt6779-keypad\n").unwrap();

        let found = find_input_device_in(&sys, &dev, "mt6779-keypad");
        assert_eq!(found, Some(dev.join("event2")));
        assert_eq!(find_input_device_in(&sys, &dev, "missing-keypad"), None);
    }
}
