# On-Device Wake Word Guide (`"Hey Dot"`)

`dotdot` supports optional **on-device, open-vocabulary wake-word detection** on the Echo Dot 2nd Gen (Nura / postmarketOS, `aarch64` musl) using [`sherpa-onnx`](https://github.com/k2-fsa/sherpa-onnx) and `onnxruntime`.

- **100% local:** Idle microphone audio is processed strictly on the Echo Dot's Cortex-A53 cores (pinned to CPUs `1-3` by OpenRC) and is never streamed over Wi-Fi until the wake word triggers.
- **Zero overhead when disabled:** `dotdot` loads `libsherpa-onnx-c-api.so` dynamically via `dlopen` (`libloading`) only when `satellite.enable_wake_word = true`. If you only want Action-button activation, you do not need anything in this guide.
- **Storage note:** On Nura, `/opt` is a tiny ~14 MB persist partition. Store all binaries, shared libraries, and wake-word models under `/var/lib/dotdot`.

---

## Pinned Versions

| Component | Version / Artifact |
| :--- | :--- |
| `sherpa-onnx` C API | `v2.0.4` (`libsherpa-onnx-c-api.so`, `aarch64-linux-musl`) |
| `onnxruntime` | Alpine `edge/community` `aarch64` package (`apk add onnxruntime`) |
| Keyword-spotting model | `sherpa-onnx-kws-zipformer-gigaspeech-3.3M-2024-01-01` |
| Zig (if cross-compiling) | `0.17.1` (targeting `aarch64-linux-musl`) |

---

## Step 1: Install `onnxruntime` on the Echo Dot

SSH into your Echo Dot and install Alpine's native `aarch64` `onnxruntime` runtime package:

```sh
ssh biscuit-XXXX.local "sudo apk update && sudo apk add onnxruntime"
```

Verify that `libonnxruntime.so` is present:

```sh
ssh biscuit-XXXX.local "ls -lh /usr/lib/libonnxruntime.so*"
```

---

## Step 2: Obtain `libsherpa-onnx-c-api.so` (`v2.0.4`, `aarch64-linux-musl`)

`sherpa-onnx` upstream publishes glibc Linux ARM64 wheels/tarballs, which cannot be loaded on Alpine/postmarketOS (musl). You have two options:

### Option A: Use a prebuilt `aarch64-linux-musl` shared library (fastest)

If you have a prebuilt `libsherpa-onnx-c-api.so` (`v2.0.4`, linked against Alpine's `libonnxruntime.so`):

1. Either set `deploy.sherpa_lib_path` in `config.local.toml` so `dotdot deploy` uploads it automatically:
   ```toml
   [deploy]
   sherpa_lib_path = "/path/to/libsherpa-onnx-c-api.so"
   ```
2. Or copy it manually to `/var/lib/dotdot/lib/libsherpa-onnx-c-api.so` (or `/usr/local/lib/libsherpa-onnx-c-api.so`) on the Echo Dot:
   ```sh
   ssh biscuit-XXXX.local "sudo mkdir -p /var/lib/dotdot/lib"
   scp libsherpa-onnx-c-api.so biscuit-XXXX.local:/tmp/
   ssh biscuit-XXXX.local "sudo mv /tmp/libsherpa-onnx-c-api.so /var/lib/dotdot/lib/ && sudo chmod 755 /var/lib/dotdot/lib/libsherpa-onnx-c-api.so"
   ```

> If `deploy.sherpa_lib_path` is left empty and `enable_wake_word = true`, `dotdot deploy` checks that `libsherpa-onnx-c-api.so` is already present in `/var/lib/dotdot/lib`, `/usr/local/lib`, or `/usr/lib` on the Echo Dot. Set `deploy.sherpa_lib_path` to upload a local cross-compiled `.so` automatically.

### Option B: Cross-compile `libsherpa-onnx-c-api.so` (`v2.0.4`) with Zig on a Linux host

Building `sherpa-onnx` natively on the Echo Dot is slow and tight on RAM. Cross-compiling on an `x86_64` Linux host with **Zig** + **CMake** + **Ninja** takes under a minute and links directly against Alpine's `onnxruntime` headers and shared library:

```bash
#!/usr/bin/env bash
set -euo pipefail

WORKDIR="${PWD}/cross-sherpa"
SHERPA_TAG="v2.0.4"
ZIG_VERSION="0.17.1"

mkdir -p "$WORKDIR/sysroot" "$WORKDIR/tools"

# 1. Download Zig (provides a self-contained aarch64-linux-musl C/C++ cross-compiler)
if [ ! -x "$WORKDIR/tools/zig/zig" ]; then
  curl -fsSL "https://ziglang.org/download/${ZIG_VERSION}/zig-x86_64-linux-${ZIG_VERSION}.tar.xz" -o "$WORKDIR/zig.tar.xz"
  mkdir -p "$WORKDIR/tools/zig"
  tar -xJf "$WORKDIR/zig.tar.xz" -C "$WORKDIR/tools/zig" --strip-components=1
  rm -f "$WORKDIR/zig.tar.xz"
fi

# 2. Fetch Alpine edge aarch64 onnxruntime + onnxruntime-dev packages for the sysroot
if [ ! -f "$WORKDIR/sysroot/usr/lib/libonnxruntime.so" ]; then
  BASE="https://dl-cdn.alpinelinux.org/alpine/edge/community/aarch64"
  PKGS=$(curl -fsSL "$BASE/" | grep -oE 'onnxruntime(-dev)?-[0-9][^"]+\.apk' | sort -u)
  for pkg in $PKGS; do
    curl -fsSL "$BASE/$pkg" | tar -xzf - -C "$WORKDIR/sysroot" 2>/dev/null || true
  done
fi

# 3. Clone sherpa-onnx at pinned tag v2.0.4
if [ ! -d "$WORKDIR/src/.git" ]; then
  git clone --depth 1 --branch "$SHERPA_TAG" https://github.com/k2-fsa/sherpa-onnx.git "$WORKDIR/src"
fi

# 4. Create zig cc / zig c++ wrapper scripts targeting aarch64-linux-musl
cat > "$WORKDIR/tools/cc-aarch64-musl" <<EOF
#!/usr/bin/env bash
exec "$WORKDIR/tools/zig/zig" cc -target aarch64-linux-musl "\$@"
EOF
cat > "$WORKDIR/tools/cxx-aarch64-musl" <<EOF
#!/usr/bin/env bash
exec "$WORKDIR/tools/zig/zig" c++ -target aarch64-linux-musl "\$@"
EOF
chmod +x "$WORKDIR/tools/cc-aarch64-musl" "$WORKDIR/tools/cxx-aarch64-musl"

# 5. Cross-compile only the C API shared library
export SHERPA_ONNXRUNTIME_INCLUDE_DIR="$WORKDIR/sysroot/usr/include/onnxruntime"
export SHERPA_ONNXRUNTIME_LIB_DIR="$WORKDIR/sysroot/usr/lib"

cmake -G Ninja -S "$WORKDIR/src" -B "$WORKDIR/build" \
  -DCMAKE_SYSTEM_NAME=Linux \
  -DCMAKE_SYSTEM_PROCESSOR=aarch64 \
  -DCMAKE_C_COMPILER="$WORKDIR/tools/cc-aarch64-musl" \
  -DCMAKE_CXX_COMPILER="$WORKDIR/tools/cxx-aarch64-musl" \
  -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_CXX_FLAGS="-include cstdint" \
  -DBUILD_SHARED_LIBS=ON \
  -DSHERPA_ONNX_ENABLE_C_API=ON \
  -DSHERPA_ONNX_ENABLE_BINARY=OFF \
  -DSHERPA_ONNX_ENABLE_TTS=OFF \
  -DSHERPA_ONNX_ENABLE_SPEAKER_DIARIZATION=OFF \
  -DSHERPA_ONNX_ENABLE_PORTAUDIO=OFF \
  -DSHERPA_ONNX_ENABLE_WEBSOCKET=OFF \
  -DSHERPA_ONNX_ENABLE_TESTS=OFF \
  -DSHERPA_ONNX_BUILD_C_API_EXAMPLES=OFF \
  -DSHERPA_ONNX_ENABLE_CHECK=OFF \
  -DSHERPA_ONNX_USE_PRE_INSTALLED_ONNXRUNTIME_IF_AVAILABLE=ON

cmake --build "$WORKDIR/build" --target sherpa-onnx-c-api -j "$(nproc)"
file "$WORKDIR/build/lib/libsherpa-onnx-c-api.so"
```

Point `deploy.sherpa_lib_path` in `config.local.toml` to `$WORKDIR/build/lib/libsherpa-onnx-c-api.so`.

---

## Step 3: Download the Keyword-Spotting Model

Download `sherpa-onnx-kws-zipformer-gigaspeech-3.3M-2024-01-01` (~3.3M int8 Zipformer transducer trained on GigaSpeech) into `/var/lib/dotdot/models/` on the Echo Dot:

```sh
ssh biscuit-XXXX.local '
  set -eu
  sudo mkdir -p /var/lib/dotdot/models
  cd /tmp
  curl -fsSL -O https://github.com/k2-fsa/sherpa-onnx/releases/download/kws-models/sherpa-onnx-kws-zipformer-gigaspeech-3.3M-2024-01-01.tar.bz2
  sudo tar -xjf sherpa-onnx-kws-zipformer-gigaspeech-3.3M-2024-01-01.tar.bz2 -C /var/lib/dotdot/models
  rm -f sherpa-onnx-kws-zipformer-gigaspeech-3.3M-2024-01-01.tar.bz2
  ls -lh /var/lib/dotdot/models/sherpa-onnx-kws-zipformer-gigaspeech-3.3M-2024-01-01
'
```

You should see `encoder-epoch-12-avg-2-chunk-16-left-64.int8.onnx`, `decoder-epoch-12-avg-2-chunk-16-left-64.int8.onnx`, `joiner-epoch-12-avg-2-chunk-16-left-64.int8.onnx`, `tokens.txt`, and `bpe.model`.

---

## Step 4: Enable & Customize the Wake Phrase

Edit `[satellite]` in `config.local.toml`:

```toml
[satellite]
enable_wake_word = true
wake_word_model = "/var/lib/dotdot/models/sherpa-onnx-kws-zipformer-gigaspeech-3.3M-2024-01-01"
wake_word_phrase = "hey dot"
wake_word_threshold = 0.25
wake_word_score = 1.5
wake_word_threads = 1
```

### Custom Phrases & Explicit SentencePiece `▁` Tokens

The GigaSpeech 3.3M model uses a BPE / SentencePiece vocabulary (`tokens.txt`, uppercase tokens prefixed with the Unicode Lower One Eighth Block character `▁`, `U+2581`).

- **Plain English phrases** (e.g., `wake_word_phrase = "hey dot"` or `"okay computer"`): `dotdot` automatically tokenizes simple words against the model's `tokens.txt` using dynamic-programming shortest-tokenization subword encoding.
- **Explicit SentencePiece tokens** (recommended for unusual words, names, or tighter precision): You can supply pre-tokenized `▁`-prefixed tokens directly (matching `sherpa-onnx`'s `keywords.txt` format) whenever a word isn't split the way you expect. For example:
  - `"hey dot"` → `▁HEY ▁DOT`
  - `"hey dot"` with a phonetic fallback or custom name → inspect `tokens.txt` to pick exact subword pieces, e.g.:
    ```sh
    grep -E '^(▁HEY|▁DOT|▁AL|EX|A) ' /var/lib/dotdot/models/sherpa-onnx-kws-zipformer-gigaspeech-3.3M-2024-01-01/tokens.txt
    ```
  - You can pass explicit `▁` tokens directly in `wake_word_phrase` (e.g., `wake_word_phrase = "▁HEY ▁DOT"` or `wake_word_phrase = "▁HEY ▁CL AU DE"`), and `dotdot` preserves them verbatim.
  - For multiple assistants, use one tokenized phrase per line with an explicit `@label` matching a key in `[bridge.routes]`. Use the same format for all phrases. Several pronunciations can share a label when they route to the same assistant.

> **Tip:** Multi-syllable phrases (2–3 syllables like `"hey dot"` or `"okay dot"`) have far fewer false triggers than a single short word.

---

## Step 5: Tuning Sensitivity & CPU Usage

| Option | Default | Range | Effect |
| :--- | :--- | :--- | :--- |
| `wake_word_threshold` | `0.25` | `(0.0, 1.0]` | Minimum acoustic probability to trigger. **Raise** (e.g. `0.35`–`0.45`) to reduce false wakes; **lower** (e.g. `0.15`–`0.20`) if it misses quiet speech across the room. |
| `wake_word_score` | `1.5` | `(0.0, 20.0]` | Boosting score added to keyword token paths during beam search. **Raise** (e.g. `2.0`–`2.5`) for short/rare words that fail to fire; **lower** (e.g. `1.0`–`1.2`) if similar-sounding words trigger falsely. |
| `wake_word_threads` | `1` | `1..=8` | ONNX Runtime intra-op thread count. A single thread reduces idle CPU use and leaves more time for audio playback on the Echo Dot 2. |

---

## Step 6: Deploy & Verify with `dotdot satellite check`

Deploy the updated config and restart the service:

```sh
dotdot deploy
```

Then run the on-device self-check directly on the Echo Dot:

```sh
ssh biscuit-XXXX.local "/var/lib/dotdot/dotdot satellite check --config /var/lib/dotdot/config.local.toml"
```

`dotdot satellite check` verifies:
1. Nura sockets and FIFOs (`/run/biscuit-mic/assistant.sock`, `/run/biscuit-mic/call.sock`, `/run/biscuit-ring/control`, `/run/biscuit-audio/muted`).
2. Action button evdev device (`mt6779-keypad`).
3. Dynamic loading of `libsherpa-onnx-c-api.so` + `libonnxruntime.so`.
4. Loading of the Zipformer KWS model and tokenization of `wake_word_phrase`.

If everything reports OK, say **"Hey Dot"** — the LED ring should spin blue and then glow solid cyan as the session connects.

---

## Troubleshooting

- **`dlopen` fails with `cannot open shared object file` or `symbol not found`:**
  - Confirm `dotdot` itself was built dynamically against musl (`file /var/lib/dotdot/dotdot` must show `interpreter /lib/ld-musl-aarch64.so.1`, **not** `statically linked`). See [CONTRIBUTING.md](../CONTRIBUTING.md).
  - Confirm `apk add onnxruntime` is installed and `libsherpa-onnx-c-api.so` is in `/var/lib/dotdot/lib/` or `/usr/local/lib/`.
- **High CPU or Wi-Fi audio stutter:**
  - Verify the OpenRC service is running under `taskset -c 1-3` (`deploy/openrc/dotdot-satellite.initd`) and use `wake_word_threads = 1`.
- **No triggers when speaking `"Hey Dot"`:**
  - Check that hardware mute is off (`/run/biscuit-audio/muted` should not be muted; ring should not be red).
  - Temporarily lower `wake_word_threshold` to `0.15` or raise `wake_word_score` to `2.0`, restart `dotdot-satellite`, and inspect `/tmp/dotdot-satellite.log`.

## Hey T3

Run `dotdot init --non-interactive --assistants t3` to enable the spoken phrase “Hey T3”. The default spelling `hey tee three @hey_t3` gives the English model pronounceable words and routes the result as `hey_t3`. The pinned vocabulary tokenizes it as `▁HE Y ▁T E E ▁THREE @hey_t3`. To try another pronunciation, use `dotdot init --non-interactive --wake-word 't3=hey t three @hey_t3'` after enabling T3. Keep the label when adjusting the phrase.

Follow the [T3 setup guide](T3.md) before testing. With a test project, try three wakes followed by short tasks, waiting for idle each time. Check for exactly three threads. Also try “Hey Siri” and “Hey TV” three times each and check that neither launches a task. If either wakes the device, raise the threshold or choose a more distinctive phrase.
