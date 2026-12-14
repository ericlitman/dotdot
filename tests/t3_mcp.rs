use std::process::Command;

#[test]
fn login_rejects_insecure_remote_before_sign_in() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("config.toml");
    std::fs::write(&config, "").unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_dotdot"))
        .args([
            "t3",
            "login",
            "--url",
            "http://bridge.example/mcp",
            "--config",
        ])
        .arg(config)
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("HTTPS"));
}

mod common;
use std::os::unix::fs::PermissionsExt;
use std::process::Stdio;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use url::Url;

async fn sign_in(code: &str) -> (tempfile::TempDir, common::Fake, std::process::Output) {
    let dir = tempfile::tempdir().unwrap();
    let server = common::Fake::start().await;
    let config = dir.path().join("config.toml");
    std::fs::write(&config, "# preserve me\n").unwrap();
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_dotdot"))
        .args([
            "t3",
            "login",
            "--callback-port",
            "0",
            "--url",
            &format!("{}/mcp", server.base),
            "--config",
        ])
        .arg(config)
        .env("XDG_CONFIG_HOME", dir.path())
        .env("RUST_LOG", "warn")
        .kill_on_drop(true)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let auth = loop {
        match lines.next_line().await.unwrap() {
            Some(line) if line.starts_with("http") => break Url::parse(&line).unwrap(),
            Some(_) => continue,
            None => panic!(
                "{}",
                String::from_utf8_lossy(&child.wait_with_output().await.unwrap().stderr)
            ),
        }
    };
    let query: std::collections::HashMap<_, _> = auth.query_pairs().collect();
    assert_eq!(query["code_challenge_method"], "S256");
    let mut callback = Url::parse(&query["redirect_uri"]).unwrap();
    callback
        .query_pairs_mut()
        .append_pair("code", code)
        .append_pair("iss", &server.base)
        .append_pair(
            "state",
            if code == "invalid" {
                "wrong"
            } else {
                &query["state"]
            },
        );
    let _ = child.stdin.take().unwrap().write_all(b"2\n").await;
    reqwest::get(callback).await.unwrap();
    let output = child.wait_with_output().await.unwrap();
    (dir, server, output)
}

#[tokio::test]
async fn login_persists_only_verified_project_and_private_grant() {
    let (dir, server, out) = sign_in("ok").await;
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let file = dir.path().join("dotdot/t3.json");
    assert_eq!(file.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    let config = std::fs::read_to_string(dir.path().join("config.toml")).unwrap();
    assert!(
        config.contains("# preserve me")
            && config.contains("second")
            && !config.contains("fake-grant")
    );
    let calls = server.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[2]["name"], "t3_project_read");
    assert_eq!(calls[2]["arguments"]["projectId"], "second");
}

#[tokio::test]
async fn readonly_or_invalid_state_never_persist() {
    for code in ["readonly", "invalid"] {
        let (dir, server, out) = sign_in(code).await;
        assert!(!out.status.success());
        assert!(!dir.path().join("dotdot/t3.json").exists());
        assert!(server.calls.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn doctor_checks_routed_project_after_restart_without_submitting() {
    let (dir, server, out) = sign_in("ok").await;
    assert!(out.status.success());
    let path = dir.path().join("config.toml");
    let mut cfg = dotdot_bridge::config::AppConfig::load(&path).unwrap();
    use dotdot_bridge::config::BackendKind;
    cfg.bridge.backend = BackendKind::ModularPipeline;
    cfg.bridge
        .routes
        .insert("hey_t3".into(), BackendKind::T3Thread);
    for changed in [false, true] {
        if changed {
            cfg.backends.t3_thread.mcp_url = format!("{}/mcp", common::Fake::start().await.base);
        }
        std::fs::write(&path, toml::to_string(&cfg).unwrap()).unwrap();
        let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_dotdot"))
            .args(["doctor", "--config"])
            .arg(&path)
            .env("XDG_CONFIG_HOME", dir.path())
            .env("DOTDOT_TOKEN", "dummy-voice-token")
            .output()
            .await
            .unwrap();
        let report = String::from_utf8_lossy(&output.stdout);
        assert!(!report.contains("fake-grant") && !report.contains("dummy-voice-token"));
        assert!(report.contains("t3-mcp"), "{report}");
        assert_eq!(report.contains("Project second"), !changed, "{report}");
        assert_eq!(output.status.success(), !changed, "{report}");
    }
    let calls = server.calls.lock().unwrap();
    assert_eq!(calls.len(), 4);
    assert_eq!(calls[3]["name"], "t3_project_read");
}
