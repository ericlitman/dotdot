# dotdot

[![CI](https://github.com/buddyh/dotdot/actions/workflows/ci.yml/badge.svg)](https://github.com/buddyh/dotdot/actions/workflows/ci.yml)
[![Crates.io](https://img.shields.io/crates/v/dotdot-bridge.svg)](https://crates.io/crates/dotdot-bridge)
[![Release](https://img.shields.io/github/v/release/buddyh/dotdot)](https://github.com/buddyh/dotdot/releases/latest)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Turn a 2nd-generation Amazon Echo Dot (`biscuit`) running [Nura / postmarketOS](https://github.com/liamtw22/pmaports-biscuit/blob/main/installer/INSTALL.md) into a low-latency Wi-Fi voice satellite for **ChatGPT Dot**, **Meta Muse**, or any open, self-hosted voice AI stack — compiled into a single Rust binary (`dotdot`).

**[Watch the video demo on X →](https://x.com/buddyhadry/status/2131060566861213874)**

> **Disclaimer & Non-Affiliation**
>
> `dotdot` is an independent open-source project and is **not** affiliated with, endorsed by, or sponsored by Amazon, OpenAI, or Meta.
>
> The optional `chatgpt-dot-call` backend drives **your own** browser profile on your own machine via Chrome DevTools Protocol (CDP) and isolated PipeWire virtual audio devices. You are solely responsible for complying with the Terms of Use of any third-party service you connect. If you prefer zero browser automation, use the native `muse-gadget-call` backend (Meta's official Muse Gadget SDK protocol) or the built-in `modular-pipeline` backend (any OpenAI-compatible STT + LLM + TTS endpoints).

---

## Architecture

A single Rust binary (`dotdot`, crate `dotdot-bridge`) runs both sides of the link, with optional **multi-assistant wake-word routing** so different wake phrases route to different AI backends:

```text
+--------------------------------------------+         LAN / Tailscale          +--------------------------------------------------+
|   Echo Dot 2nd Gen (Nura / postmarketOS)   |     WebSocket (Bearer token)     |               Linux Bridge Host                  |
|                                            |                                  |                                                  |
|  Action Button (evdev mt6779-keypad:583)   |   16 kHz mono s16le PCM (20 ms)  |  dotdot bridge (:8765/ws)                        |
|  Optional Wake Words ("Hey Dot", "Hey      | <==============================> |  Routes each wake word -> configured backend     |
|    Muse", or custom via on-device          |    + JSON control / LED state    |                                                  |
|    sherpa-onnx + onnxruntime)              |                                  |  Backend A: chatgpt-dot-call                     |
|  Hardware Mute (/run/biscuit-audio/muted)  |                                  |    Isolated PipeWire bus + local Chrome CDP      |
|  LED Ring (/run/biscuit-ring/control)      |                                  |                                                  |
|  Mic Hub (/run/biscuit-mic/{assistant,     |                                  |  Backend B: muse-gadget-call (pure Rust)         |
|           call}.sock) & PipeWire playback  |                                  |    Noise XX + /voice/realtime (zero browser)     |
|                                            |                                  |                                                  |
|  OpenRC service: dotdot-satellite          |                                  |  Backend C: modular-pipeline                     |
|  (taskset -c 1-3, stored in /var/lib/dotdot)|                                 |    RMS VAD -> STT -> LLM -> TTS                  |
+--------------------------------------------+                                  +--------------------------------------------------+
```

- **Zero idle audio streaming:** Audio only leaves the Echo Dot when you press the Action button or speak a local on-device wake word.
- **Multi-assistant & custom wake words:** Configure one or more assistants (e.g., `"Hey Dot"` → ChatGPT Dot, `"Hey Muse"` → Meta Muse, or any custom phrases) in `[bridge.routes]` and `satellite.wake_word_phrase`.
- **Desktop audio isolation:** For `chatgpt-dot-call`, the bridge creates dedicated PipeWire virtual nodes (`dotdot_mic_sink`, `dotdot_mic`, `dotdot_spk_sink`) without touching your default mic or speakers. Native API backends like `muse-gadget-call` and `modular-pipeline` don't need Chrome or PipeWire at all.
- **CPU isolation on the Echo Dot:** The OpenRC service pins `dotdot satellite` to CPUs `1-3` via `taskset`, leaving CPU `0` clear for Wi-Fi, USB, and kernel IRQs.

### LED Ring States

`dotdot satellite` drives the Echo Dot's 12-LED ring via `/run/biscuit-ring/control` (coordinated with Nura's `biscuit-ring` and `biscuit-audio` services):

| State | LED Ring | Meaning |
| :--- | :--- | :--- |
| `idle` | Off | Standing by for Action button or local wake word |
| `connecting` | Spinning blue | Opening WebSocket / backend voice session |
| `listening` | Solid cyan | Active session — streaming microphone audio |
| `speaking` | Pulsing blue | Assistant audio playing back on the Echo Dot speaker |
| `muted` | Solid red | Hardware mute button engaged (`/run/biscuit-audio/muted`); uplink audio is hard-gated |
| `error` | Brief amber flash | Connection drop, auth expiry, or backend error (then returns to `idle`) |

---

## Requirements

### Echo Dot (Satellite)
- **Amazon Echo Dot (2nd Gen, `biscuit`)** unlocked with `amonet-biscuit v2` and running **Nura / postmarketOS** — follow the [pmaports-biscuit installation guide](https://github.com/liamtw22/pmaports-biscuit/blob/main/installer/INSTALL.md).
- SSH access to the Echo Dot on your LAN or Tailscale network (e.g. `biscuit-XXXX.local`).
- *(Optional)* `onnxruntime` + `libsherpa-onnx-c-api.so` + keyword-spotting model if you want hands-free wake words (see [docs/WAKEWORD.md](docs/WAKEWORD.md)). The physical Action button works out of the box with no extra packages.

### Linux Host (Bridge)
- Linux (`x86_64` or `aarch64`) on the same LAN or Tailscale network as the Echo Dot.
- **PipeWire** (`pipewire`, `pipewire-pulse`, `pactl`, `pacat`) and **Google Chrome / Chromium** — only required if you enable `chatgpt-dot-call` (not needed for `muse-gadget-call` or `modular-pipeline`).
- OpenSSH client (`ssh`) for `dotdot deploy`.

---

## Quick Start

### 1. Install `dotdot`

Download the latest prebuilt release binary (`~/.local/bin/dotdot`):

```sh
curl -fsSL https://github.com/buddyh/dotdot/releases/latest/download/install.sh | sh
```

To build this release with Cargo (Rust 1.88+), install the tagged source:

```sh
cargo install --locked --git https://github.com/buddyh/dotdot --tag v0.2.0 dotdot-bridge
```

### 2. Initialize configuration & pick your assistants

```sh
dotdot init
```

The interactive wizard detects your LAN IP and Echo Dot mDNS hostname, creates `.env` (mode `0600` with a random 32-byte `DOTDOT_TOKEN`), lets you pick **one or multiple voice assistants** (`dot`, `muse`, `modular`), and lets you accept default wake words (`"hey dot"`, `"hey muse"`) or set **custom wake words** for each assistant.

You can also script it non-interactively:

```sh
# Both ChatGPT Dot and Meta Muse with custom wake words:
dotdot init --non-interactive --assistants dot,muse \
  --wake-word dot="hey dot" \
  --wake-word muse="hey muse"
```

The first assistant handles the Action button. For several phrases on one assistant, use `--wake-word dot="hey dot, okay dot"`. Rerunning `dotdot init --non-interactive` keeps your saved phrases and routes. To change just one assistant, pass its `--wake-word` option again. Multiple assistants enable on-device wake words, which require the [sherpa-onnx library and model](docs/WAKEWORD.md) before deployment.

### 3. Connect your chosen backend(s)

- **ChatGPT Dot (`chatgpt-dot-call`):** Run `dotdot login` to open a visible Chrome window against `.chromium-profile/` and complete your one-time sign-in. Close the window once you land on your Dot page.
- **Meta Muse (`muse-gadget-call`):** Follow the 3-minute one-time BLE pairing guide in **[docs/MUSE.md](docs/MUSE.md)** (no VM hosting or browser required).
- **Modular API Pipeline (`modular-pipeline`):** Point `stt_base_url`, `llm_base_url`, and `tts_base_url` in `config.local.toml` at your OpenAI-compatible endpoints (e.g. Faster-Whisper, Ollama/llama.cpp, Kokoro/Piper). See [`config.example.toml`](config.example.toml).

### 4. Run diagnostics

```sh
dotdot doctor --check-selectors --check-ssh
```

Verifies config/token validity, PipeWire tools, Chrome profile (if using ChatGPT Dot), Muse Gadget pairing (if using Meta Muse), SSH reachability to the Echo Dot, and (with `--check-selectors`) live DOM selectors.

### 5. Deploy to the Echo Dot

Preview the deployment plan first, then push:

```sh
dotdot deploy --dry-run
dotdot deploy
```

`dotdot deploy` uses `deploy.satellite_binary_path` if set, then looks for a local `target/aarch64-unknown-linux-musl/release/dotdot` build. Otherwise it downloads the latest GitHub release and checks its digest when `SHA256SUMS.txt` and `sha256sum` are available. It sends the satellite settings and bridge token, installs the optional wake-word files and [OpenRC service](deploy/openrc/dotdot-satellite.initd), and starts `dotdot-satellite`.

> **Why `/var/lib/dotdot` instead of `/opt`?** On Nura / postmarketOS for the Echo Dot 2, `/opt` is a tiny ~14 MB persist partition. Keep `deploy.remote_dir` (and any wake-word models) under `/var/lib/dotdot` on the root filesystem.

### 6. Start the bridge

Run in the foreground to watch live logs:

```sh
dotdot bridge
```

Or install and enable the systemd user service ([`deploy/systemd/dotdot-bridge.service`](deploy/systemd/dotdot-bridge.service)):

```sh
dotdot install-service
# Optional: keep the user bridge running across reboots before desktop login
sudo loginctl enable-linger "$USER"
```

Press the Action button (or speak your wake word) on your Echo Dot — the ring turns cyan and you're talking.

---

## Upgrading

Upgrading `dotdot` preserves your existing `config.local.toml`, `.env`, `.chromium-profile/`, paired Muse credentials, and on-device wake-word models:

```sh
# 1. Upgrade the host binary (verifies SHA-256 checksum)
curl -fsSL https://github.com/buddyh/dotdot/releases/latest/download/install.sh | sh

# 2. Restart the host bridge service (if using systemd --user)
systemctl --user restart dotdot-bridge

# 3. From the directory containing config.local.toml, check the binary source and deploy
dotdot deploy --dry-run
dotdot deploy
```

> **Upgrading from `v0.1.x`?** Existing `config.local.toml` files remain 100% compatible. If you enabled on-device wake words in `v0.1.x`, we strongly recommend changing `wake_word_threads = 2` to **`wake_word_threads = 1`** in your `config.local.toml` before running `dotdot deploy` — this eliminates ONNX Runtime thread-pool spin-waiting on the Echo Dot and cuts idle CPU usage by ~65% for smoother audio playback.

See [CHANGELOG.md](CHANGELOG.md) for release notes.

---

## Hands-Free Wake Words & Multi-Assistant Routing

Out of the box, sessions start and stop with the Echo Dot's physical Action button (`enable_action_button = true`, `enable_wake_word = false`).

With on-device open-vocabulary keyword spotting (`sherpa-onnx` + `onnxruntime`), you can listen for **one or multiple custom phrases** simultaneously — e.g. `"Hey Dot"` for ChatGPT Dot and `"Hey Muse"` for Meta Muse (or any custom phrase like `"Hey Jarvis"`):

```toml
[bridge]
backend = "chatgpt-dot-call"   # default for Action button presses

[bridge.routes]
hey_dot = "chatgpt-dot-call"
hey_muse = "muse-gadget-call"

[satellite]
enable_wake_word = true
wake_word_phrase = "hey dot, hey muse"
wake_word_threads = 1
```

When a wake word starts a ChatGPT Dot call, the bridge sends one visible message in the chat before starting voice. It includes the browser’s local time when available and asks for a brief greeting. The Action button starts voice without sending a message.

No audio leaves the Echo Dot while listening for wake words. See **[docs/WAKEWORD.md](docs/WAKEWORD.md)** for full `sherpa-onnx` installation instructions and **[docs/MUSE.md](docs/MUSE.md)** for Meta Muse pairing.

---

## Server-Initiated Calls (HTTP API)

The bridge serves a small JSON API on the same port as the satellite WebSocket. Every request needs `Authorization: Bearer $DOTDOT_TOKEN`.

| Request | Result |
| :--- | :--- |
| `GET /api/devices` | Connected Echo Dots with `muted`, `allow_server_initiated_calls`, and `in_call` |
| `POST /api/calls` `{"device_id": "echo-dot-1", "prompt": "optional opening"}` | Starts a call on that device and returns its `call_id` |
| `POST /api/calls/stop` | Ends the active call (`stopped`), or returns `idle` if none is active |

An Echo Dot answers only if its config sets `allow_server_initiated_calls = true` and hardware mute is off. It chimes before it opens the microphone. After the opening, the device has 15 seconds by default for a spoken reply. A sustained reply switches the call to the normal idle timeout.

For ChatGPT Dot, the bridge sends a nonempty opening in chat before starting voice. When available, the browser's local date and time appear in a prefix that asks ChatGPT Dot to use the time silently unless asked. If the bridge cannot send the opening, it does not start voice. If voice setup fails, the opening may remain in chat.

The modular pipeline reads the opening aloud. Muse accepts calls with an empty or omitted prompt.

By default, the bridge counts a reply after 120 ms of consecutive microphone frames at or above 450 RMS on the 16-bit PCM scale. On local and server-initiated calls, the same rule resets the idle timer. Each additional frame at or above the threshold keeps the call active. A quieter frame or muting the active device restarts the count.

To tune this for your room, set `mic_activity_rms_threshold` (greater than 0 and at most 32768) and `mic_activity_min_ms` (positive whole milliseconds) in `[bridge]`. These settings do not filter audio sent to the backend.

```sh
curl -H "Authorization: Bearer $DOTDOT_TOKEN" -d '{"device_id":"echo-dot-1"}' http://127.0.0.1:8765/api/calls
```

---

## CLI Reference

| Command | Description |
| :--- | :--- |
| `dotdot init [--assistants dot,muse] [--wake-word dot="hey jarvis"] [--non-interactive]` | Interactive/scriptable setup creating `config.local.toml`, custom wake-word routes, and `.env` |
| `dotdot login` | Launch visible Chrome/Chromium against `.chromium-profile/` for one-time ChatGPT Dot login |
| `dotdot doctor [--check-selectors] [--check-ssh]` | Check local prerequisites, PipeWire, Chrome profile, Muse Gadget pairing, SSH connectivity, and optional CDP selectors |
| `dotdot deploy [--dry-run]` | Ship the `aarch64-musl` binary, satellite config, OpenRC service, and optional wake-word files to the Echo Dot |
| `dotdot bridge [--config <PATH>] [--dotenv <PATH>]` | Run the Wi-Fi voice bridge on the Linux host |
| `dotdot install-service` | Install and enable the `dotdot-bridge` systemd user unit |
| `dotdot satellite run [--config <PATH>] [--dotenv <PATH>] [--log-file <PATH>]` | Run the on-device Echo Dot satellite daemon (invoked by OpenRC) |
| `dotdot satellite check [--config <PATH>]` | Verify Nura sockets, LED ring FIFO, evdev button, and optional `sherpa-onnx` wake-word engine on the Echo Dot |

Configuration options are documented inline in [`config.example.toml`](config.example.toml).

---

## Security & Privacy

`dotdot` is designed for private LAN or Tailscale networks with constant-time Bearer token authentication, hard-gated hardware mute enforcement, isolated PipeWire nodes, and local-only wake-word detection.

Read **[docs/SECURITY.md](docs/SECURITY.md)** for the full threat model, hardening recommendations, and vulnerability reporting instructions.

---

## Development

Requires Rust 1.88+ (edition 2024):

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

See **[CONTRIBUTING.md](CONTRIBUTING.md)** for repository layout, `aarch64-unknown-linux-musl` cross-compilation instructions (including the required `-C target-feature=-crt-static` flag for `dlopen`), and PR guidelines.

---

## Credits

This project stands on the shoulders of the Echo Dot / postmarketOS and open-speech communities:

- [R0rt1z2/amonet](https://github.com/R0rt1z2/amonet) — bootloader unlock for MediaTek Echo devices (`amonet-biscuit`)
- [bboe/firebreak](https://github.com/bboe/firebreak) — Echo Dot hardware exploration & tooling
- [liamtw22/pmaports-biscuit](https://github.com/liamtw22/pmaports-biscuit) — Nura / postmarketOS port, mic hub, PipeWire, and LED ring daemons for the Echo Dot 2nd Gen
- [k2-fsa/sherpa-onnx](https://github.com/k2-fsa/sherpa-onnx) — lightweight open-vocabulary ONNX keyword spotting
- [facebookincubator/muse-gadget-sdk](https://github.com/facebookincubator/muse-gadget-sdk) — official Meta Muse Gadget protocol specification

---

## License

MIT — see [LICENSE](LICENSE).
