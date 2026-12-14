use std::path::Path;
use std::process::Command;

use anyhow::Result;

use crate::backends::chatgpt_dot;
use crate::cdp::find_chrome_binary;
use crate::config::{AppConfig, BackendKind, resolve_optional_secret};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckStatus {
    Ok,
    Warn,
    Fail,
    Skip,
}

impl CheckStatus {
    pub fn label(self) -> &'static str {
        match self {
            Self::Ok => "OK",
            Self::Warn => "WARN",
            Self::Fail => "FAIL",
            Self::Skip => "SKIP",
        }
    }
}

#[derive(Debug, Clone)]
pub struct CheckRow {
    pub check: String,
    pub status: CheckStatus,
    pub detail: String,
}

#[derive(Debug, Default)]
pub struct DoctorReport {
    pub rows: Vec<CheckRow>,
}

impl DoctorReport {
    pub fn push(
        &mut self,
        check: impl Into<String>,
        status: CheckStatus,
        detail: impl Into<String>,
    ) {
        self.rows.push(CheckRow {
            check: check.into(),
            status,
            detail: detail.into(),
        });
    }

    pub fn has_failures(&self) -> bool {
        self.rows.iter().any(|r| r.status == CheckStatus::Fail)
    }

    pub fn render_table(&self) -> String {
        let check_width = self
            .rows
            .iter()
            .map(|r| r.check.len())
            .max()
            .unwrap_or(10)
            .max(10);
        let mut out = String::new();
        out.push_str(&format!(
            "{:<width$}  {:<6}  {}\n",
            "CHECK",
            "STATUS",
            "DETAIL",
            width = check_width
        ));
        out.push_str(&format!(
            "{:-<width$}  {:-<6}  {:-<40}\n",
            "",
            "",
            "",
            width = check_width
        ));
        for row in &self.rows {
            out.push_str(&format!(
                "{:<width$}  {:<6}  {}\n",
                row.check,
                row.status.label(),
                row.detail,
                width = check_width
            ));
        }
        out
    }

    pub fn print_table(&self) {
        print!("{}", self.render_table());
    }
}

fn command_exists(bin: &str) -> bool {
    Command::new("sh")
        .args(["-c", &format!("command -v {bin} >/dev/null 2>&1")])
        .status()
        .is_ok_and(|s| s.success())
}

fn check_pipewire_server() -> Result<String, String> {
    let out = Command::new("pactl")
        .arg("info")
        .output()
        .map_err(|e| format!("failed to run pactl info: {e}"))?;
    if !out.status.success() {
        return Err(String::from_utf8_lossy(&out.stderr).trim().to_string());
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let server = stdout
        .lines()
        .find(|l| l.starts_with("Server Name:"))
        .map(|l| l.trim().to_string())
        .unwrap_or_else(|| "PipeWire/PulseAudio reachable".to_string());
    Ok(server)
}

/// Non-mutating host and deployment diagnostics for `dotdot doctor`.
pub async fn run_doctor(
    config: &AppConfig,
    dotenv_path: Option<&Path>,
    check_selectors: bool,
    check_ssh: bool,
) -> Result<DoctorReport> {
    let mut report = DoctorReport::default();

    // 1. Config summary.
    let cfg_label = config
        .config_path
        .as_ref()
        .map(|p| p.display().to_string())
        .unwrap_or_else(|| "<in-memory>".to_string());
    match config.validate() {
        Ok(()) => report.push(
            "config",
            CheckStatus::Ok,
            format!(
                "{cfg_label} (backend={}, listen={}:{}, satellite={})",
                config.bridge.backend.as_str(),
                config.bridge.host,
                config.bridge.port,
                config.satellite.bridge_url
            ),
        ),
        Err(err) => report.push("config", CheckStatus::Fail, err.to_string()),
    }

    // 2. Bearer token status (never prints token value!).
    let token_var = &config.bridge.auth_token_env;
    let dotenv_note = dotenv_path
        .map(|p| format!(" via env/{}", p.display()))
        .unwrap_or_else(|| " via process env".to_string());
    match config.resolve_bridge_token(dotenv_path) {
        Ok(_) => report.push(
            "auth-token",
            CheckStatus::Ok,
            format!("{token_var}=SET{dotenv_note}"),
        ),
        Err(_) => report.push(
            "auth-token",
            CheckStatus::Fail,
            format!("{token_var}=UNSET{dotenv_note} (run `dotdot init`)"),
        ),
    }

    // Optional modular API keys (never prints values!).
    if config.bridge.backend == BackendKind::ModularPipeline {
        let mp = &config.backends.modular_pipeline;
        let stt = if resolve_optional_secret(&mp.stt_api_key_env, dotenv_path).is_some() {
            "SET"
        } else {
            "UNSET"
        };
        let llm = if resolve_optional_secret(&mp.llm_api_key_env, dotenv_path).is_some() {
            "SET"
        } else {
            "UNSET"
        };
        let tts = if resolve_optional_secret(&mp.tts_api_key_env, dotenv_path).is_some() {
            "SET"
        } else {
            "UNSET"
        };
        report.push(
            "modular-keys",
            CheckStatus::Ok,
            format!(
                "{}={stt}, {}={llm}, {}={tts}",
                mp.stt_api_key_env, mp.llm_api_key_env, mp.tts_api_key_env
            ),
        );
    }

    let active = config.bridge.active_backends();
    if active.contains(&BackendKind::T3Thread) {
        let mp = &config.backends.modular_pipeline;
        let valid = url::Url::parse(&mp.stt_base_url)
            .is_ok_and(|u| matches!(u.scheme(), "http" | "https"))
            && !mp.stt_model.trim().is_empty();
        let key = if resolve_optional_secret(&mp.stt_api_key_env, dotenv_path).is_some() {
            "SET"
        } else {
            "UNSET"
        };
        if valid {
            report.push(
                "t3-stt",
                CheckStatus::Ok,
                format!("Speech endpoint configured (key {key}, no audio sent)"),
            );
        } else {
            report.push(
                "t3-stt",
                CheckStatus::Fail,
                "Check stt_base_url and stt_model in backends.modular_pipeline",
            );
        }
        match crate::backends::t3_mcp::check(&config.backends.t3_thread).await {
            Ok(summary) => report.push("t3-mcp", CheckStatus::Ok, summary),
            Err(e) => report.push(
                "t3-mcp",
                CheckStatus::Fail,
                format!("{e}. Check T3 settings and run dotdot t3 login"),
            ),
        }
    }
    let uses_dot = active.contains(&BackendKind::ChatgptDotCall);
    let needs_browser_audio = uses_dot;

    // 3. PipeWire tools (pactl, pacat) and live audio daemon check.
    let has_pactl = command_exists("pactl");
    let has_pacat = command_exists("pacat");
    if has_pactl && has_pacat {
        match check_pipewire_server() {
            Ok(server) => report.push(
                "pipewire",
                CheckStatus::Ok,
                format!("pactl + pacat found ({server})"),
            ),
            Err(err) => report.push(
                "pipewire",
                if needs_browser_audio {
                    CheckStatus::Fail
                } else {
                    CheckStatus::Warn
                },
                format!("pactl/pacat found, but daemon check failed: {err}"),
            ),
        }
    } else {
        let missing = match (has_pactl, has_pacat) {
            (false, false) => "pactl, pacat",
            (false, true) => "pactl",
            (true, false) => "pacat",
            (true, true) => "",
        };
        report.push(
            "pipewire",
            if needs_browser_audio {
                CheckStatus::Fail
            } else {
                CheckStatus::Skip
            },
            format!("missing binary: {missing} (install pulseaudio-utils / pipewire-pulse)"),
        );
    }

    // 4. Chrome/Chromium binary.
    match find_chrome_binary(&config.backends.chatgpt_dot_call.executable_path) {
        Ok(bin) => report.push("chrome", CheckStatus::Ok, bin.display().to_string()),
        Err(err) => report.push(
            "chrome",
            if needs_browser_audio {
                CheckStatus::Fail
            } else {
                CheckStatus::Skip
            },
            err.to_string(),
        ),
    }

    // 5. Chrome profile directory (ChatGPT Dot).
    let profile_dir = config.resolve_profile_dir();
    if profile_dir.is_dir() {
        let has_default =
            profile_dir.join("Default").is_dir() || profile_dir.join("Local State").is_file();
        if has_default {
            report.push(
                "profile-dir",
                CheckStatus::Ok,
                format!("{} (initialized)", profile_dir.display()),
            );
        } else {
            report.push(
                "profile-dir",
                if uses_dot {
                    CheckStatus::Warn
                } else {
                    CheckStatus::Skip
                },
                format!(
                    "{} (exists, but no Chrome profile yet; run `dotdot login`)",
                    profile_dir.display()
                ),
            );
        }
    } else {
        report.push(
            "profile-dir",
            if uses_dot {
                CheckStatus::Warn
            } else {
                CheckStatus::Skip
            },
            format!(
                "{} (not created yet; run `dotdot login`)",
                profile_dir.display()
            ),
        );
    }

    // 5b. Paired Muse Gadget API credentials, when configured.
    if active.contains(&BackendKind::MuseGadgetCall) {
        let state_dir = config.resolve_muse_gadget_state_dir();
        match crate::backends::muse_gadget::load_pairing_state(&state_dir) {
            Ok((_, pairing)) => report.push(
                "muse-gadget",
                CheckStatus::Ok,
                format!(
                    "{} (paired node_id={})",
                    state_dir.display(),
                    pairing.node_id
                ),
            ),
            Err(err) => report.push(
                "muse-gadget",
                CheckStatus::Fail,
                format!("{} ({err})", state_dir.display()),
            ),
        }
    }

    // 6. Optional headless CDP selector probe (--check-selectors).
    if check_selectors {
        if uses_dot {
            match chatgpt_dot::probe_selectors(config, None).await {
                Ok(probe) => {
                    if !probe.authenticated {
                        report.push(
                            "selectors",
                            CheckStatus::Fail,
                            format!("redirected to auth ({}); run `dotdot login`", probe.url),
                        );
                    } else if let Some(sel) = probe.matched_call_button {
                        report.push(
                            "selectors",
                            CheckStatus::Ok,
                            format!(
                                "authenticated at {}; matched call button `{sel}`",
                                probe.url
                            ),
                        );
                    } else if let Some(sel) = probe.matched_active_call {
                        report.push(
                            "selectors",
                            CheckStatus::Ok,
                            format!(
                                "authenticated at {}; active call control `{sel}`",
                                probe.url
                            ),
                        );
                    } else {
                        report.push(
                            "selectors",
                            CheckStatus::Fail,
                            format!(
                                "authenticated at {}, but no configured call_button/active_call selector matched",
                                probe.url
                            ),
                        );
                    }
                }
                Err(err) => report.push("selectors", CheckStatus::Fail, err.to_string()),
            }
        } else {
            report.push(
                "selectors",
                CheckStatus::Skip,
                "no browser-based backend configured".to_string(),
            );
        }
    } else {
        report.push(
            "selectors",
            CheckStatus::Skip,
            "not run (pass --check-selectors to probe browser voice DOM)".to_string(),
        );
    }

    // 7. Optional SSH reachability check (--check-ssh).
    if check_ssh {
        let host = &config.deploy.ssh_host;
        let out = tokio::process::Command::new("ssh")
            .args([
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=5",
                "--",
                host,
                "uname -m && ls -d /run/biscuit-mic 2>/dev/null || true",
            ])
            .output()
            .await;
        match out {
            Ok(res) if res.status.success() => {
                let info = String::from_utf8_lossy(&res.stdout)
                    .lines()
                    .map(str::trim)
                    .filter(|l| !l.is_empty())
                    .collect::<Vec<_>>()
                    .join(", ");
                report.push(
                    "ssh-target",
                    CheckStatus::Ok,
                    format!("{host} reachable ({info})"),
                );
            }
            Ok(res) => {
                let err = String::from_utf8_lossy(&res.stderr).trim().to_string();
                report.push(
                    "ssh-target",
                    CheckStatus::Fail,
                    format!("{host} unreachable: {err}"),
                );
            }
            Err(err) => {
                report.push(
                    "ssh-target",
                    CheckStatus::Fail,
                    format!("failed to invoke ssh for {host}: {err}"),
                );
            }
        }
    } else {
        report.push(
            "ssh-target",
            CheckStatus::Skip,
            format!(
                "not run (pass --check-ssh to test {})",
                config.deploy.ssh_host
            ),
        );
    }

    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[tokio::test]
    async fn doctor_never_leaks_secret_token() {
        let dir = tempdir().unwrap();
        let env_path = dir.path().join(".env");
        let secret = "super-sensitive-do-not-print-987654321";
        std::fs::write(&env_path, format!("DOTDOT_TOKEN={secret}\n")).unwrap();

        let mut cfg = AppConfig::default();
        cfg.bridge.backend = BackendKind::ModularPipeline;
        cfg.bridge.auth_token_env = "DOTDOT_TOKEN".to_string();

        let report = run_doctor(&cfg, Some(&env_path), false, false)
            .await
            .unwrap();
        let table = report.render_table();

        assert!(table.contains("DOTDOT_TOKEN=SET"));
        assert!(
            !table.contains(secret),
            "doctor output must never leak secret"
        );
    }
}
