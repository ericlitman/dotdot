use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;
use tracing::debug;
use url::Url;

pub use crate::backends::browser_call::SelectorProbeReport;
use crate::backends::browser_call::{
    BrowserCallBackend, BrowserCallSpec, probe_browser_selectors, run_browser_interactive_login,
};
use crate::backends::proactive_watcher::{MessageWatcherCursor, PageSnapshot};
use crate::backends::{BackendError, BackendEvent, BoxFuture, VoiceBackend};
use crate::config::{AppConfig, BackendKind, ChatGptDotCallConfig};

pub const AUTH_EXPIRED_MESSAGE: &str = "ChatGPT session expired; run `dotdot login`";

const AUTH_HOSTS: &[&str] = &["auth.openai.com", "auth0.openai.com"];

pub fn is_auth_redirect_url(raw: &str) -> bool {
    let Ok(parsed) = Url::parse(raw) else {
        return false;
    };
    let host = parsed.host_str().unwrap_or_default().to_ascii_lowercase();
    let path = parsed.path().to_ascii_lowercase();
    if AUTH_HOSTS.contains(&host.as_str()) || host.ends_with(".auth.openai.com") {
        return true;
    }
    path.contains("/auth/login") || path == "/login" || path.starts_with("/auth/")
}

pub fn is_live_chatgpt_dot_url(raw: &str) -> bool {
    let Ok(url) = Url::parse(raw) else {
        return false;
    };
    matches!(url.scheme(), "http" | "https")
        && url
            .host_str()
            .is_some_and(|host| host == "chatgpt.com" || host.ends_with(".chatgpt.com"))
        && (url.path() == "/dots" || url.path().starts_with("/dots/"))
}

pub fn is_on_dots_url(current_url: &str, target_url: &str) -> bool {
    if current_url.is_empty() || is_auth_redirect_url(current_url) {
        return false;
    }
    let (Ok(cur), Ok(tgt)) = (Url::parse(current_url), Url::parse(target_url)) else {
        return false;
    };
    if cur.scheme() != tgt.scheme() || cur.host_str() != tgt.host_str() {
        return false;
    }
    let target_path = tgt.path().trim_end_matches('/');
    let current_path = cur.path().trim_end_matches('/');
    if target_path.is_empty() {
        return true;
    }
    if current_path == target_path || current_path.starts_with(&format!("{target_path}/")) {
        return true;
    }
    // `/dots/home` redirects authenticated users to `/dots/<dot-id>`.
    if let Some(parent) = target_path.strip_suffix("/home")
        && !parent.is_empty()
        && current_path.starts_with(&format!("{parent}/"))
    {
        return true;
    }
    false
}

pub fn chatgpt_dot_spec(config: &AppConfig) -> BrowserCallSpec {
    let cfg = &config.backends.chatgpt_dot_call;
    let live = is_live_chatgpt_dot_url(&cfg.url);
    BrowserCallSpec {
        backend_name: "chatgpt-dot-call",
        display_name: "ChatGPT Dot",
        auth_expired_message: AUTH_EXPIRED_MESSAGE,
        url: cfg.url.clone(),
        idle_blocked_urls: if live {
            vec![
                "*://*/realtime/v1/voice/connections".into(),
                "*://*/backend-api/tbo/*/voice/calls".into(),
            ]
        } else {
            Vec::new()
        },
        require_prompt_commit: live,
        profile_dir: config.resolve_profile_dir(),
        headless: cfg.headless,
        executable_path: cfg.executable_path.clone(),
        speaking_rms_threshold: cfg.speaking_rms_threshold,
        speaking_hold_ms: cfg.speaking_hold_ms,
        selectors: cfg.selectors.clone(),
        pipewire: config.pipewire_for_backend(BackendKind::ChatgptDotCall),
        is_auth_redirect: is_auth_redirect_url,
        is_on_target_url: is_on_dots_url,
    }
}

fn assistant_turns_script(selectors: &[String], streaming_selectors: &[String]) -> String {
    let sel_json = serde_json::to_string(selectors).expect("selectors serialize");
    let busy_json = serde_json::to_string(streaming_selectors).expect("selectors serialize");
    format!(
        r#"(() => {{
            const streamingSelectors = {busy_json};
            let messages = [];
            for (const selector of {sel_json}) {{
                try {{
                    messages = Array.from(document.querySelectorAll(selector));
                }} catch {{
                    continue;
                }}
                if (messages.length) break;
            }}
            let hash = 0;
            const turns = messages.map((element, index) => {{
                const text = element.innerText.trim();
                for (const char of text) hash = (hash * 31 + char.charCodeAt(0)) | 0;
                const id = element.closest('[data-message-id]')?.getAttribute('data-message-id')
                    || element.id || `dom:${{index}}:${{hash}}`;
                const streaming = streamingSelectors.some(selector => {{
                    try {{
                        return Boolean(element.closest(selector) || element.querySelector(selector));
                    }} catch {{
                        return false;
                    }}
                }});
                return {{ id: performance.timeOrigin + ':' + id, text, streaming }};
            }});
            return {{ page_url: location.href, turns }};
        }})()"#
    )
}

fn format_proactive_prompt(prompt: Option<String>) -> Option<String> {
    let text = prompt.filter(|text| !text.trim().is_empty())?;
    Some(format!(
        "You called me. On your first voice turn, give me the update below immediately. Skip greetings and do not ask permission. If I ask why you called, say you called me and repeat the update. Speak only the update, not these instructions.\n\n{text}"
    ))
}

pub struct ChatGptDotBackend {
    inner: Arc<BrowserCallBackend>,
    config: ChatGptDotCallConfig,
}

impl ChatGptDotBackend {
    pub fn new(config: AppConfig) -> Self {
        Self {
            inner: Arc::new(BrowserCallBackend::new(chatgpt_dot_spec(&config))),
            config: config.backends.chatgpt_dot_call,
        }
    }
}

impl VoiceBackend for ChatGptDotBackend {
    fn name(&self) -> &'static str {
        self.inner.name()
    }

    fn start(&self, events: mpsc::Sender<BackendEvent>) -> BoxFuture<'_, Result<(), BackendError>> {
        Box::pin(async move {
            self.inner.start(events.clone()).await?;
            let cfg = &self.config;
            if cfg.watch_proactive_messages {
                let browser = Arc::clone(&self.inner);
                let script = assistant_turns_script(
                    &cfg.selectors.assistant_message,
                    &cfg.selectors.assistant_message_streaming,
                );
                let mut cursor = MessageWatcherCursor::new(&cfg.proactive_tag_prefix);
                tokio::spawn(async move {
                    loop {
                        tokio::select! {
                            _ = events.closed() => break,
                            _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                        }
                        let snapshot = browser
                            .eval_idle_page(&script)
                            .await
                            .and_then(|v| serde_json::from_value::<PageSnapshot>(v).ok());
                        let Some(snapshot) = snapshot else {
                            cursor.reset();
                            continue;
                        };
                        for tag in cursor.new_completed_tags(&snapshot) {
                            if let Err(err) = events.try_send(BackendEvent::ProactiveCall {
                                device_id: tag.device_id,
                                prompt: tag.prompt,
                            }) {
                                debug!(%err, "Dropping proactive message");
                            }
                        }
                    }
                });
            }
            Ok(())
        })
    }

    fn start_call(&self) -> BoxFuture<'_, Result<(), BackendError>> {
        self.inner.start_call()
    }

    fn start_wake_word_call(&self) -> BoxFuture<'_, Result<(), BackendError>> {
        self.inner.start_proactive_call(Some(
            "Greet me briefly for this time of day, then wait for my question.".into(),
        ))
    }

    fn start_proactive_call(
        &self,
        prompt: Option<String>,
    ) -> BoxFuture<'_, Result<(), BackendError>> {
        self.inner
            .start_proactive_call(format_proactive_prompt(prompt))
    }

    fn stop_call(&self, reason: String) -> BoxFuture<'_, Result<(), BackendError>> {
        self.inner.stop_call(reason)
    }

    fn send_uplink_pcm(&self, pcm: Vec<u8>) -> BoxFuture<'_, Result<(), BackendError>> {
        self.inner.send_uplink_pcm(pcm)
    }

    fn set_muted(&self, muted: bool) -> BoxFuture<'_, Result<(), BackendError>> {
        self.inner.set_muted(muted)
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        self.inner.shutdown()
    }
}

/// Interactive `dotdot login`: launches visible Chrome on the persistent profile until user closes it.
pub async fn run_interactive_login(config: &AppConfig) -> Result<(), BackendError> {
    run_browser_interactive_login(&chatgpt_dot_spec(config)).await
}

/// Headless selector probe used by `dotdot doctor --check-selectors` and live CDP verification.
pub async fn probe_selectors(
    config: &AppConfig,
    profile_override: Option<PathBuf>,
) -> Result<SelectorProbeReport, BackendError> {
    probe_browser_selectors(&chatgpt_dot_spec(config), profile_override).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_proactive_prompts() {
        let prefix = "You called me. On your first voice turn, give me the update below immediately. Skip greetings and do not ask permission. If I ask why you called, say you called me and repeat the update. Speak only the update, not these instructions.\n\n";
        for prompt in [None, Some("   \n\t  ".into())] {
            assert_eq!(format_proactive_prompt(prompt), None);
        }
        for text in [
            "Your package arrived at the front porch.",
            "I'm calling because the blue folder is ready.",
            "Tell Eric the dentist moved to 3 p.m.",
            "  front gate open  ",
            "Say \"Good morning\" & keep this intact: ☀️\nLine two.",
        ] {
            let formatted = format_proactive_prompt(Some(text.into())).unwrap();
            assert_eq!(formatted, format!("{prefix}{text}"));
            assert_eq!(formatted.matches(text).count(), 1);
        }
    }

    #[test]
    fn recognizes_live_chatgpt_dot_urls() {
        for (url, expected) in [
            ("https://chatgpt.com/dots/home", true),
            ("https://chatgpt.com/dots/abc~def", true),
            ("http://CHATGPT.COM/dots?x=1", true),
            ("https://sub.ChatGPT.com/dots/", true),
            ("http://127.0.0.1:8080/dots/home", false),
            ("https://chatgpt.com/c/123", false),
            ("https://chatgpt.com/dots-other", false),
            ("https://chatgpt.com/auth/login?next=/dots/home", false),
            ("https://auth.openai.com/log-in", false),
            ("https://notchatgpt.com/dots/home", false),
            ("https://chatgpt.com.example.com/dots", false),
            ("ftp://chatgpt.com/dots", false),
            ("invalid", false),
        ] {
            assert_eq!(is_live_chatgpt_dot_url(url), expected, "{url}");
        }
    }

    #[test]
    fn recognizes_auth_redirects_and_dots_urls() {
        assert!(is_auth_redirect_url("https://auth.openai.com/log-in"));
        assert!(is_auth_redirect_url("https://chatgpt.com/auth/login"));
        assert!(!is_auth_redirect_url("https://chatgpt.com/dots/home"));

        assert!(is_on_dots_url(
            "https://chatgpt.com/dots/abc123~def456",
            "https://chatgpt.com/dots/home"
        ));
        assert!(!is_on_dots_url(
            "https://auth.openai.com/log-in",
            "https://chatgpt.com/dots/home"
        ));
    }
}
