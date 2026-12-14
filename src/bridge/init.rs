use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::net::{IpAddr, UdpSocket};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::Path;
use std::process::Command;

use anyhow::{Context, Result, bail};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use rand::RngCore;

use crate::config::{AppConfig, BackendKind, normalize_route_key, parse_dotenv_file};
use crate::satellite::wakeword::{SENTENCEPIECE_UNDERLINE, WakePhrase};

/// Auto-detect the primary outbound LAN IPv4 address using the standard UDP socket trick.
pub fn detect_lan_ipv4() -> Option<String> {
    let sock = UdpSocket::bind("0.0.0.0:0").ok()?;
    sock.connect("8.8.8.8:80").ok()?;
    let addr = sock.local_addr().ok()?;
    match addr.ip() {
        IpAddr::V4(v4) if !v4.is_loopback() && !v4.is_unspecified() => Some(v4.to_string()),
        _ => None,
    }
}

/// Best-effort discovery of a `biscuit-*.local` Echo Dot via `avahi-browse` or `~/.ssh/config`.
pub fn discover_biscuit_host() -> Option<String> {
    if let Some(host) = discover_via_avahi() {
        return Some(host);
    }
    discover_via_ssh_config()
}

fn discover_via_avahi() -> Option<String> {
    use std::io::Read;
    use std::process::Stdio;
    use std::time::{Duration, Instant};

    let mut child = Command::new("avahi-browse")
        .args(["-r", "-p", "-t", "_ssh._tcp"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;

    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                if !status.success() {
                    return None;
                }
                break;
            }
            Ok(None) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(50));
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    }

    let mut stdout = String::new();
    child.stdout.take()?.read_to_string(&mut stdout).ok()?;
    for line in stdout.lines() {
        // Parseable resolved lines start with '=':
        // =;iface;protocol;name;type;domain;hostname;address;port;txt
        if !line.starts_with('=') {
            continue;
        }
        let fields: Vec<&str> = line.split(';').collect();
        if fields.len() >= 7 {
            let hostname = fields[6].trim();
            if hostname.to_ascii_lowercase().starts_with("biscuit-") && hostname.ends_with(".local")
            {
                return Some(hostname.to_string());
            }
        }
    }
    None
}

fn discover_via_ssh_config() -> Option<String> {
    let home = std::env::var("HOME").ok()?;
    let ssh_cfg = Path::new(&home).join(".ssh/config");
    let text = fs::read_to_string(ssh_cfg).ok()?;
    for line in text.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed
            .strip_prefix("Host ")
            .or_else(|| trimmed.strip_prefix("host "))
        {
            for alias in rest.split_whitespace() {
                if alias == "biscuit" || alias.starts_with("biscuit-") {
                    return Some(alias.to_string());
                }
            }
        }
    }
    None
}

/// Generate a cryptographically random 32-byte URL-safe base64 bearer token (43 chars).
pub fn generate_bearer_token() -> String {
    let mut bytes = [0u8; 32];
    rand::rng().fill_bytes(&mut bytes);
    URL_SAFE_NO_PAD.encode(bytes)
}

/// Ensure `dotenv_path` contains a non-empty `token_env` value with `0600` permissions.
/// Preserves existing non-empty tokens and unrelated variables. Returns `true` if a new token was generated.
pub fn ensure_dotenv_token(dotenv_path: &Path, token_env: &str) -> Result<bool> {
    if let Some(parent) = dotenv_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create directory {}", parent.display()))?;
    }

    let existing_map = parse_dotenv_file(dotenv_path);
    if existing_map
        .get(token_env)
        .is_some_and(|v| !v.trim().is_empty())
    {
        // Enforce 0600 permissions even on pre-existing .env files.
        if dotenv_path.exists() {
            fs::set_permissions(dotenv_path, fs::Permissions::from_mode(0o600)).with_context(
                || {
                    format!(
                        "failed to set 0600 permissions on {}",
                        dotenv_path.display()
                    )
                },
            )?;
        }
        return Ok(false);
    }

    let token = generate_bearer_token();
    let mut content = if dotenv_path.is_file() {
        fs::read_to_string(dotenv_path).unwrap_or_default()
    } else {
        "# dotdot secrets (mode 0600; never commit)\n".to_string()
    };
    if !content.is_empty() && !content.ends_with('\n') {
        content.push('\n');
    }
    content.push_str(&format!("{token_env}={token}\n"));

    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .mode(0o600)
        .open(dotenv_path)
        .with_context(|| format!("failed to write {}", dotenv_path.display()))?;
    file.write_all(content.as_bytes())
        .with_context(|| format!("failed writing secrets to {}", dotenv_path.display()))?;
    file.flush()?;
    fs::set_permissions(dotenv_path, fs::Permissions::from_mode(0o600))
        .with_context(|| format!("failed to chmod 0600 {}", dotenv_path.display()))?;

    Ok(true)
}

fn prompt_line(label: &str, default: &str) -> Result<String> {
    print!("{label} [{default}]: ");
    io::stdout().flush()?;
    let mut input = String::new();
    io::stdin().read_line(&mut input)?;
    let trimmed = input.trim();
    if trimmed.is_empty() {
        Ok(default.to_string())
    } else {
        Ok(trimmed.to_string())
    }
}

fn prompt_yes_no(label: &str, default: bool) -> Result<bool> {
    let hint = if default { "Y/n" } else { "y/N" };
    print!("{label} [{hint}]: ");
    io::stdout().flush()?;
    let mut input = String::new();
    io::stdin().read_line(&mut input)?;
    let trimmed = input.trim().to_ascii_lowercase();
    Ok(match trimmed.as_str() {
        "" => default,
        "y" | "yes" => true,
        "n" | "no" => false,
        _ => default,
    })
}

/// Options controlling `dotdot init` assistant and wake-word configuration.
#[derive(Debug, Clone, Default)]
pub struct InitOptions {
    pub non_interactive: bool,
    /// Comma-separated list of assistants to enable (e.g. `"dot,muse"`). First becomes default.
    pub assistants: Option<String>,
    /// Repeatable `backend=phrase` overrides (e.g. `dot=hey jarvis`, `muse=hey buddy`).
    pub wake_words: Vec<String>,
}

fn available_assistants_hint() -> String {
    BackendKind::all()
        .iter()
        .map(BackendKind::short_name)
        .collect::<Vec<_>>()
        .join(", ")
}

/// Parse a comma-separated list of assistant names/aliases (e.g. `"dot, muse"`).
/// Preserves order and removes duplicates; the first entry becomes the default backend.
pub fn parse_assistants_list(raw: &str) -> Result<Vec<BackendKind>> {
    let mut selected = Vec::new();
    for part in raw.split(',') {
        let token = part.trim();
        if token.is_empty() {
            continue;
        }
        let kind = BackendKind::parse_name(token).ok_or_else(|| {
            anyhow::anyhow!(
                "unsupported assistant `{token}`; expected one or more of: {}",
                available_assistants_hint()
            )
        })?;
        if !selected.contains(&kind) {
            selected.push(kind);
        }
    }
    if selected.is_empty() {
        bail!(
            "at least one assistant must be selected ({})",
            available_assistants_hint()
        );
    }
    Ok(selected)
}

/// Parse repeatable `backend=phrase` CLI overrides into a map.
pub fn parse_wake_word_overrides(entries: &[String]) -> Result<HashMap<BackendKind, String>> {
    let mut out = HashMap::new();
    for entry in entries {
        let Some((raw_backend, raw_phrase)) = entry.split_once('=') else {
            bail!(
                "invalid --wake-word `{entry}`; expected `backend=phrase` (e.g. `dot=hey jarvis`)"
            );
        };
        let kind = BackendKind::parse_name(raw_backend).ok_or_else(|| {
            anyhow::anyhow!(
                "unknown backend `{raw_backend}` in --wake-word `{entry}`; expected one of: {}",
                available_assistants_hint()
            )
        })?;
        let phrase = raw_phrase.trim();
        if phrase.is_empty() {
            bail!("wake-word phrase cannot be empty in `{entry}`");
        }
        out.insert(kind, phrase.to_string());
    }
    Ok(out)
}

fn existing_wake_word_for_backend(cfg: &AppConfig, kind: BackendKind) -> String {
    // A route label can represent several spoken phrases, including phonetic aliases.
    let phrases = cfg
        .satellite
        .wake_word_phrase
        .split([',', '\n'])
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .filter(|entry| {
            let label = WakePhrase::parse(entry).map(|keyword| keyword.label());
            cfg.bridge.resolve_backend_for_keyword(label.as_deref()) == kind
        })
        .collect::<Vec<_>>();
    if phrases.is_empty() {
        return kind.default_wake_word().to_string();
    }
    join_wake_words(&phrases)
}

fn join_wake_words(phrases: &[&str]) -> String {
    // sherpa consumes verbatim SentencePiece input one keyword per line.
    if phrases.iter().any(|p| p.contains(SENTENCEPIECE_UNDERLINE)) {
        phrases.join("\n")
    } else {
        phrases.join(", ")
    }
}

fn configure_wake_words(
    cfg: &mut AppConfig,
    enabled: bool,
    wake_words: &[(BackendKind, String)],
) -> Result<()> {
    let mut routes = HashMap::new();
    let mut phrases = Vec::new();
    let tokenized = wake_words
        .iter()
        .any(|(_, p)| p.contains(SENTENCEPIECE_UNDERLINE));
    for (kind, phrase) in wake_words {
        if phrase.trim_matches([',', ' ', '\n', '\t']).is_empty() {
            bail!("missing wake phrase for {}", kind.display_name());
        }
        for entry in phrase
            .split([',', '\n'])
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let Some(keyword) = WakePhrase::parse(entry) else {
                bail!("missing wake phrase for {}", kind.display_name());
            };
            if tokenized && !entry.contains(SENTENCEPIECE_UNDERLINE) {
                bail!("use either plain phrases or SentencePiece tokens for all wake words");
            }
            if tokenized && wake_words.len() > 1 && keyword.explicit_label.is_none() {
                bail!(
                    "add an explicit @label to each tokenized wake word for multi-assistant routing"
                );
            }
            let key = normalize_route_key(&keyword.label());
            if key.is_empty() {
                bail!("empty wake label for {}", kind.display_name());
            }
            if let Some(previous) = routes.insert(key.clone(), *kind)
                && previous != *kind
            {
                bail!("wake label `{key}` is assigned to both {previous} and {kind}");
            }
            phrases.push(entry);
        }
    }
    cfg.bridge.routes = routes;
    cfg.satellite.enable_wake_word = enabled;
    cfg.satellite.wake_word_phrase = join_wake_words(&phrases);
    Ok(())
}

/// Guided `dotdot init` setup with default options.
pub fn run_init(config_path: &Path, dotenv_path: &Path, non_interactive: bool) -> Result<()> {
    run_init_with_options(
        config_path,
        dotenv_path,
        InitOptions {
            non_interactive,
            ..Default::default()
        },
    )
}

/// Guided `dotdot init` setup: detects LAN IP and Echo Dot mDNS host, selects one or more
/// assistants (defaulting wake words to `"hey dot"`, `"hey muse"`, etc. with custom overrides),
/// creates `.env` (0600) with a 32-byte URL-safe bearer token, and writes `config.local.toml`.
pub fn run_init_with_options(
    config_path: &Path,
    dotenv_path: &Path,
    options: InitOptions,
) -> Result<()> {
    let existing = config_path.is_file();
    let mut cfg = if existing {
        AppConfig::load(config_path).with_context(|| {
            format!(
                "existing config {} is invalid; fix or back it up before running `dotdot init`",
                config_path.display()
            )
        })?
    } else {
        AppConfig::default()
    };

    let detected_ip = detect_lan_ipv4().unwrap_or_else(|| "127.0.0.1".to_string());
    let detected_ssh = discover_biscuit_host().unwrap_or_else(|| "biscuit".to_string());
    let cli_wake_overrides = parse_wake_word_overrides(&options.wake_words)?;

    let existing_assistants: Vec<BackendKind> = cfg.bridge.active_backends();
    let default_assistants_str = existing_assistants
        .iter()
        .map(BackendKind::short_name)
        .collect::<Vec<_>>()
        .join(", ");

    let (lan_ip, port, selected_assistants, ssh_host, enable_wake_word, assistant_wake_words) =
        if options.non_interactive {
            let assistants = match &options.assistants {
                Some(raw) => parse_assistants_list(raw)?,
                None => existing_assistants,
            };
            let enable_wake = cfg.satellite.enable_wake_word
                || assistants.len() > 1
                || assistants.contains(&BackendKind::T3Thread)
                || !cli_wake_overrides.is_empty();
            let mut wake_pairs: Vec<(BackendKind, String)> = Vec::new();
            for &kind in &assistants {
                let phrase = cli_wake_overrides
                    .get(&kind)
                    .cloned()
                    .unwrap_or_else(|| existing_wake_word_for_backend(&cfg, kind));
                wake_pairs.push((kind, phrase));
            }
            (
                detected_ip,
                cfg.bridge.port,
                assistants,
                detected_ssh,
                enable_wake,
                wake_pairs,
            )
        } else {
            println!("dotdot interactive setup");
            println!("Detected LAN IPv4: {detected_ip}");
            println!("Detected Echo Dot SSH host: {detected_ssh}");
            println!();
            println!("Available voice assistants:");
            for kind in BackendKind::all() {
                println!(
                    "  - {:<8} ({}, default wake word: \"{}\")",
                    kind.short_name(),
                    kind.display_name(),
                    kind.default_wake_word()
                );
            }
            println!();

            let ip = prompt_line("Bridge LAN IP / hostname for Echo Dot", &detected_ip)?;
            let port_str = prompt_line("Bridge WebSocket port", &cfg.bridge.port.to_string())?;
            let port: u16 = port_str
                .parse()
                .with_context(|| format!("invalid port `{port_str}`"))?;

            let assistants = match &options.assistants {
                Some(raw) => parse_assistants_list(raw)?,
                None => {
                    let hint = available_assistants_hint();
                    let raw = prompt_line(
                        &format!(
                            "Voice assistants (comma-separated: {hint}; first is Action-button default)"
                        ),
                        &default_assistants_str,
                    )?;
                    parse_assistants_list(&raw)?
                }
            };

            let ssh = prompt_line(
                "Echo Dot SSH host (e.g. biscuit or biscuit-XXXX.local)",
                &detected_ssh,
            )?;

            let default_wake = cfg.satellite.enable_wake_word
                || assistants.len() > 1
                || assistants.contains(&BackendKind::T3Thread)
                || !cli_wake_overrides.is_empty();
            let wake = prompt_yes_no("Enable on-device wake words via sherpa-onnx?", default_wake)?;

            let mut wake_pairs: Vec<(BackendKind, String)> = Vec::new();
            for &kind in &assistants {
                let default_phrase = cli_wake_overrides
                    .get(&kind)
                    .cloned()
                    .unwrap_or_else(|| existing_wake_word_for_backend(&cfg, kind));
                let phrase = if wake {
                    prompt_line(
                        &format!("Wake word for {}", kind.display_name()),
                        &default_phrase,
                    )?
                } else {
                    default_phrase
                };
                wake_pairs.push((kind, phrase));
            }

            (ip, port, assistants, ssh, wake, wake_pairs)
        };

    if let Some(kind) = cli_wake_overrides
        .keys()
        .find(|kind| !selected_assistants.contains(kind))
    {
        bail!(
            "--wake-word specifies unselected assistant `{}`",
            kind.short_name()
        );
    }
    if !existing || !options.non_interactive {
        cfg.satellite.bridge_url = format!("ws://{lan_ip}:{port}/ws");
        cfg.deploy.ssh_host = ssh_host;
    }
    cfg.bridge.port = port;
    cfg.bridge.backend = selected_assistants[0];
    let preserve_wake_settings = existing
        && options.non_interactive
        && options.assistants.is_none()
        && cli_wake_overrides.is_empty();
    if !preserve_wake_settings {
        configure_wake_words(&mut cfg, enable_wake_word, &assistant_wake_words)?;
        if !enable_wake_word && selected_assistants.len() == 1 && cli_wake_overrides.is_empty() {
            cfg.bridge.routes.clear();
        }
    }
    cfg.validate()?;

    let generated = ensure_dotenv_token(dotenv_path, &cfg.bridge.auth_token_env)?;

    if let Some(parent) = config_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create directory {}", parent.display()))?;
    }
    let rendered = toml::to_string_pretty(&cfg).context("failed to serialize config TOML")?;
    fs::write(config_path, rendered)
        .with_context(|| format!("failed to write {}", config_path.display()))?;

    println!("Wrote config: {}", config_path.display());
    println!(
        "Secrets file: {} ({}, mode 0600)",
        dotenv_path.display(),
        if generated {
            "generated new 32-byte bearer token"
        } else {
            "kept existing bearer token"
        }
    );
    println!("Bridge URL:   {}", cfg.satellite.bridge_url);
    println!(
        "Default:      {} (Action button)",
        cfg.bridge.backend.as_str()
    );
    if cfg.satellite.enable_wake_word {
        let route_summary = assistant_wake_words
            .iter()
            .map(|(k, p)| format!("\"{p}\" -> {}", k.as_str()))
            .collect::<Vec<_>>()
            .join(", ");
        println!("Wake words:   {route_summary}");
    }
    println!("SSH target:   {}", cfg.deploy.ssh_host);
    println!();
    println!("Next steps:");
    let mut step = 1usize;
    if selected_assistants.contains(&BackendKind::ChatgptDotCall) {
        println!(
            "  {step}. dotdot login --config {}   # one-time ChatGPT Dot sign-in",
            config_path.display()
        );
        step += 1;
    }
    if selected_assistants.contains(&BackendKind::MuseGadgetCall) {
        println!(
            "  {step}. Pair Meta Muse once into {} (see docs/MUSE.md)",
            cfg.resolve_muse_gadget_state_dir().display()
        );
        step += 1;
    }
    if selected_assistants.contains(&BackendKind::T3Thread) {
        println!(
            "  {step}. Configure transcription and run dotdot t3 login --config {} --url <T3-MCP-URL> (see docs/T3.md)",
            config_path.display()
        );
        step += 1;
    }
    println!("  {step}. dotdot doctor --config {}", config_path.display());
    step += 1;
    println!("  {step}. dotdot deploy --config {}", config_path.display());
    step += 1;
    println!("  {step}. dotdot bridge --config {}", config_path.display());

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn generates_url_safe_32_byte_tokens() {
        let t1 = generate_bearer_token();
        let t2 = generate_bearer_token();
        assert_eq!(t1.len(), 43); // 32 bytes base64url without padding
        assert_ne!(t1, t2);
        assert!(
            t1.chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        );
    }

    #[test]
    fn non_interactive_init_writes_valid_config_and_0600_dotenv() {
        let dir = tempdir().unwrap();
        let cfg_path = dir.path().join("config.local.toml");
        let env_path = dir.path().join(".env");

        run_init(&cfg_path, &env_path, true).unwrap();

        let loaded = AppConfig::load(&cfg_path).expect("generated config must load and validate");
        assert_eq!(loaded.bridge.port, 8765);
        assert!(loaded.satellite.bridge_url.starts_with("ws://"));

        let meta = fs::metadata(&env_path).unwrap();
        assert_eq!(meta.permissions().mode() & 0o777, 0o600);

        let first_tok = parse_dotenv_file(&env_path)
            .get("DOTDOT_TOKEN")
            .cloned()
            .expect("DOTDOT_TOKEN must be set");
        assert_eq!(first_tok.len(), 43);

        // Re-running init preserves existing token.
        let regenerated = ensure_dotenv_token(&env_path, "DOTDOT_TOKEN").unwrap();
        assert!(!regenerated);
        let second_tok = parse_dotenv_file(&env_path)
            .get("DOTDOT_TOKEN")
            .cloned()
            .unwrap();
        assert_eq!(first_tok, second_tok);
    }

    #[test]
    fn init_supports_multi_assistant_selection_and_custom_wake_words() {
        let dir = tempdir().unwrap();
        let cfg_path = dir.path().join("config.local.toml");
        let env_path = dir.path().join(".env");

        run_init_with_options(
            &cfg_path,
            &env_path,
            InitOptions {
                non_interactive: true,
                assistants: Some("dot, muse".to_string()),
                wake_words: vec!["dot=hey jarvis".to_string(), "muse=hey buddy".to_string()],
            },
        )
        .unwrap();

        let loaded = AppConfig::load(&cfg_path).expect("multi-assistant config must validate");
        assert_eq!(loaded.bridge.backend, BackendKind::ChatgptDotCall);
        assert!(loaded.satellite.enable_wake_word);
        assert_eq!(loaded.satellite.wake_word_phrase, "hey jarvis, hey buddy");
        assert_eq!(
            loaded
                .bridge
                .resolve_backend_for_keyword(Some("HEY JARVIS")),
            BackendKind::ChatgptDotCall
        );
        assert_eq!(
            loaded.bridge.resolve_backend_for_keyword(Some("HEY BUDDY")),
            BackendKind::MuseGadgetCall
        );
        assert_eq!(
            loaded.bridge.resolve_backend_for_keyword(None),
            BackendKind::ChatgptDotCall
        );
    }

    #[test]
    fn rerunning_init_preserves_aliases_labels_and_tuning() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("config.local.toml");
        let env = dir.path().join(".env");
        let dot = "hey dot, okay dot :2 #0.2 @desk";
        let muse = "hey muse!, hello music @music-room, hello muse @music-room";
        run_init_with_options(
            &path,
            &env,
            InitOptions {
                non_interactive: true,
                assistants: Some("dot,muse".into()),
                wake_words: vec![format!("dot={dot}"), format!("muse={muse}")],
            },
        )
        .unwrap();
        run_init(&path, &env, true).unwrap();
        let cfg = AppConfig::load(&path).unwrap();
        assert_eq!(cfg.satellite.wake_word_phrase, format!("{dot}, {muse}"));
        assert_eq!(cfg.bridge.routes.len(), 4);
        assert_eq!(cfg.bridge.routes["desk"], BackendKind::ChatgptDotCall);
        assert_eq!(cfg.bridge.routes["hey_muse"], BackendKind::MuseGadgetCall);
        assert_eq!(cfg.bridge.routes["music_room"], BackendKind::MuseGadgetCall);

        run_init_with_options(
            &path,
            &env,
            InitOptions {
                non_interactive: true,
                wake_words: vec!["dot=hello computer".into()],
                ..Default::default()
            },
        )
        .unwrap();
        let updated = AppConfig::load(&path).unwrap();
        assert_eq!(
            updated.satellite.wake_word_phrase,
            format!("hello computer, {muse}")
        );
        assert!(!updated.bridge.routes.contains_key("desk"));
    }

    #[test]
    fn rejects_conflicting_labels_before_overwriting_config() {
        let mut cfg = AppConfig::default();
        let result = configure_wake_words(
            &mut cfg,
            true,
            &[
                (BackendKind::ChatgptDotCall, "hey dot".into()),
                (BackendKind::MuseGadgetCall, "okay muse @Hey-Dot".into()),
            ],
        );
        assert!(result.is_err());
        assert!(cfg.bridge.routes.is_empty());
    }

    #[test]
    fn init_keeps_tokenized_keywords_on_separate_lines() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("config.local.toml");
        let env = dir.path().join(".env");
        run_init_with_options(
            &path,
            &env,
            InitOptions {
                non_interactive: true,
                assistants: Some("dot,muse".into()),
                wake_words: vec![
                    "dot=▁HE Y ▁DO T @desk".into(),
                    "muse=▁HE Y ▁MU SE @music".into(),
                ],
            },
        )
        .unwrap();
        run_init(&path, &env, true).unwrap();
        let cfg = AppConfig::load(&path).unwrap();
        assert_eq!(
            cfg.satellite.wake_word_phrase,
            "▁HE Y ▁DO T @desk\n▁HE Y ▁MU SE @music"
        );
        assert_eq!(cfg.bridge.routes["music"], BackendKind::MuseGadgetCall);
    }

    #[test]
    fn parse_assistants_list_deduplicates_and_rejects_unknown() {
        let parsed = parse_assistants_list("muse, dot, muse-gadget-call").unwrap();
        assert_eq!(
            parsed,
            vec![BackendKind::MuseGadgetCall, BackendKind::ChatgptDotCall]
        );
        assert!(parse_assistants_list("unknown-ai").is_err());
    }
}
