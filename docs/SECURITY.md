# Security Policy & Threat Model

This document describes the security assumptions, privacy invariants, hardening recommendations, and vulnerability disclosure process for `dotdot`.

---

## Threat Model

`dotdot` connects an Echo Dot 2nd Gen (running Nura / postmarketOS) to a Linux host running `dotdot bridge` over a single WebSocket connection carrying raw 16 kHz PCM audio and JSON control messages.

### In Scope
- Protecting the bridge WebSocket endpoint against unauthorized LAN clients via a shared secret Bearer token.
- Preventing idle microphone audio from leaving the Echo Dot before an explicit user trigger.
- Enforcing the Echo Dot's physical hardware mute state as a hard privacy boundary.
- Isolating bridge voice audio from the host desktop's default microphone and speakers via dedicated PipeWire virtual nodes.
- Keeping credentials, tokens, and browser cookies out of source control and out of config TOML files.

### Out of Scope
- **Exposing plaintext `ws://` to the public internet.** `dotdot bridge` intentionally speaks plain WebSocket (`ws://`) without built-in TLS to stay simple and fast on a private network. Do **not** port-forward port `8765` to the public internet without a TLS-terminating reverse proxy (`wss://`) or an encrypted overlay network.
- Compromised root access on either the Linux bridge host or the Echo Dot itself.

---

## Network Boundary (LAN / Tailscale)

- Run `dotdot` on a **trusted private LAN** or over an encrypted mesh VPN such as **Tailscale** or **WireGuard**.
- `satellite.bridge_url` accepts both `ws://` and `wss://` (with `rustls` + WebPKI roots compiled in). If you traverse an untrusted network, terminate TLS in front of `dotdot bridge` (for example with Caddy or nginx) and set `bridge.host = "127.0.0.1"`.
- On a multi-user or guest-accessible Wi-Fi network, bind `bridge.host` to your specific LAN or Tailscale interface IP and restrict TCP port `8765` with your host firewall (`ufw`, `nftables`, `firewalld`) so only your Echo Dot(s) can connect.

---

## Constant-Time Bearer Token Authentication

- Every WebSocket upgrade to `/ws` and every HTTP control request under `/api/` must present `Authorization: Bearer <token>`. The bridge checks the token before it reads a request body, and rejects bodies larger than 64 KiB.
- The expected secret is loaded from the environment variable named by `bridge.auth_token_env` (default `DOTDOT_TOKEN`), resolved from the process environment or `.env` — never embedded directly in `config.local.toml`.
- Token comparison uses constant-time byte equality via the [`subtle`](https://crates.io/crates/subtle) crate to mitigate timing side-channel attacks.
- `dotdot init` generates a cryptographically random token for `.env`. Rotate it by regenerating `DOTDOT_TOKEN` in `.env` and re-running `dotdot deploy`.

---

## Audio & Hardware Mute Privacy Invariants

1. **No continuous cloud/bridge audio streaming:** While `idle`, `dotdot satellite` does **not** stream microphone audio to `dotdot bridge`. Audio streaming begins only when triggered by:
   - Pressing the physical Action button (`mt6779-keypad`, keycode `583`), or
   - Detecting the configured wake word **locally on the Echo Dot** via `sherpa-onnx`, or
   - A server-initiated call (`POST /api/calls`) that the Echo Dot accepts. The Echo Dot accepts only when `satellite.allow_server_initiated_calls = true` (default `false`) and hardware mute is off. It always plays a chime before it opens the microphone (even when `play_earcons = false`) and refuses the call if the chime fails. Any other `connecting` or `listening` state from the bridge keeps the microphone closed.
2. **Hardware mute enforcement:** The Echo Dot's physical mute button state is read from Nura's `/run/biscuit-audio/muted`. While muted:
   - The Echo Dot LED ring stays solid red.
   - Microphone uplink frames are hard-gated and never transmitted while muted.
   - The mute state is propagated to the bridge backend (`ControlMessage::Mute`).
   - Server-initiated calls are refused. Hardware mute takes precedence over `allow_server_initiated_calls`.
3. **Bounded session duration:** `bridge.idle_timeout_sec` (default `90` s) and `bridge.max_call_duration_sec` (default `1800` s) automatically close idle or runaway voice sessions. A server-initiated call also ends if nobody replies within `bridge.proactive_reply_timeout_sec` (default `15` s) of the assistant's opening.
4. **Per-device isolation:** With several Echo Dots connected, call audio and state go only to the device that owns the call. Another device disconnecting or pressing its button does not affect that call.

---

## PipeWire & Browser Isolation

- `dotdot bridge` creates three dedicated virtual PipeWire nodes (`dotdot_mic_sink`, `dotdot_mic`, `dotdot_spk_sink`) and launches Chrome/Chromium with `PULSE_SOURCE=dotdot_mic` and `PULSE_SINK=dotdot_spk_sink`.
- Your host's default desktop microphone and speakers are **never** modified or captured.
- Chrome's DevTools Protocol (CDP) remote debugging endpoint is bound to loopback (`127.0.0.1`) on an ephemeral port. Because loopback DevTools is unauthenticated, run `dotdot bridge` only on a trusted single-user host (or inside a dedicated network namespace/container on shared machines).
- On teardown, `dotdot` unloads only the PipeWire module IDs it loaded.

---

## Secret & Profile Hygiene

The following paths contain sensitive credentials or session cookies and are listed in `.gitignore`:

- `.env` — contains `DOTDOT_TOKEN` and optional `STT_API_KEY` / `LLM_API_KEY` / `TTS_API_KEY`.
- `config.local.toml` — contains local network addresses and SSH host names.
- `.chromium-profile/` — contains persistent browser cookies and authentication tokens for `chatgpt-dot-call`.

Recommended filesystem permissions on the host and Echo Dot:

```sh
chmod 600 .env config.local.toml
chmod 700 .chromium-profile
```

Never attach `.env`, `.chromium-profile/`, raw `DOTDOT_TOKEN` values, or CDP WebSocket URLs to issues or pull requests.

---

## Reporting a Vulnerability

If you discover a security vulnerability in `dotdot`, please report it privately using **GitHub Security Advisories**:

- <https://github.com/buddyh/dotdot/security/advisories/new>

Please do **not** open a public GitHub issue for suspected security vulnerabilities.

Include as much detail as possible (affected component, reproduction steps, and potential impact). `dotdot` is a volunteer-maintained open-source project, so reports are triaged and addressed on a **best-effort basis** with no guaranteed response SLA.
