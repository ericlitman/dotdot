//! Outside-agent access to T3 Code. Only the bridge owns the OAuth grant.
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow, ensure};
use oauth2::TokenResponse;
use rmcp::model::CallToolRequestParams;
use rmcp::service::RunningService;
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::auth::{AuthorizationManager, AuthorizationRequest, AuthorizationSession};
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use rmcp::{RoleClient, ServiceExt};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::time::timeout;
use url::Url;

use crate::config::{AppConfig, T3Config};

const LOGIN: &str = "Run dotdot t3 login on the bridge with Supervised access";
const TIMEOUT: Duration = Duration::from_secs(20);
type Client = RunningService<RoleClient, ()>;

#[derive(Serialize, Deserialize)]
struct Grant {
    resource: String,
    project_id: String,
    access_token: String,
    expires_at: u64,
}

fn now() -> Result<u64> {
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs())
}

fn endpoint(raw: &str) -> Result<Url> {
    let url = Url::parse(raw).context("Expected the T3 Code MCP URL from Sharing & access")?;
    let local = matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
    ensure!(
        url.scheme() == "https" || (local && url.scheme() == "http"),
        "T3 requires HTTPS or loopback HTTP"
    );
    ensure!(
        url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
            && url.path() == "/mcp",
        "Use the T3 Code /mcp URL without credentials, query or fragment"
    );
    Ok(url)
}

fn grant_path() -> Result<PathBuf> {
    let base = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".config")))
        .context("No user config directory for T3")?;
    Ok(base.join("dotdot/t3.json"))
}

fn atomic_write(path: &Path, data: &[u8]) -> Result<()> {
    let dir = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(dir)?;
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
    file.write_all(data)?;
    file.persist(path)?;
    Ok(())
}

fn read_grant(cfg: &T3Config) -> Result<Grant> {
    let url = endpoint(&cfg.mcp_url)?;
    let grant: Grant = serde_json::from_slice(&fs::read(grant_path()?).context(LOGIN)?)
        .map_err(|_| anyhow!(LOGIN))?;
    ensure!(grant.expires_at > now()?, "T3 sign-in expired. {LOGIN}");
    ensure!(
        grant.resource == url.as_str()
            && !cfg.project_id.trim().is_empty()
            && grant.project_id == cfg.project_id
            && !grant.access_token.is_empty(),
        LOGIN
    );
    Ok(grant)
}

fn install_tls() {
    // Share the ring provider used by the other dotdot transports.
    #[allow(deprecated)] // Match the existing reqwest 0.12 ring backend on musl.
    let _ = rustls::crypto::ring::default_provider().install_default();
}

async fn authorize(url: &Url, port: u16) -> Result<Grant> {
    install_tls();
    let listener = TcpListener::bind(("127.0.0.1", port)).await?;
    let redirect = format!("http://{}/callback", listener.local_addr()?);
    let mut manager = AuthorizationManager::new_allowing_private_addresses(url.clone())
        .await
        .map_err(|_| {
            anyhow!("Could not initialize T3 authorization. Check the system CA certificates")
        })?;
    let metadata = manager
        .resolve_metadata()
        .await
        .map_err(|_| anyhow!("T3 OAuth discovery failed"))?
        .metadata;
    let origin = url.origin();
    ensure!(
        metadata.issuer.as_deref() == Some(origin.ascii_serialization().as_str())
            && [
                &metadata.authorization_endpoint,
                &metadata.token_endpoint,
                metadata
                    .registration_endpoint
                    .as_ref()
                    .context("T3 did not offer OAuth registration")?
            ]
            .iter()
            .all(|s| Url::parse(s).is_ok_and(|u| u.origin() == origin)),
        "Unexpected T3 OAuth issuer or endpoint"
    );
    manager.set_metadata(metadata);
    let request = AuthorizationRequest::new(&redirect)
        .with_client_name("dotdot")
        .with_scopes(["orchestration:read", "orchestration:operate"]);
    let session = AuthorizationSession::new(manager, request)
        .await
        .map_err(|_| anyhow!("T3 OAuth registration failed"))?;
    let auth_url = Url::parse(session.get_authorization_url())?;
    ensure!(
        auth_url
            .query_pairs()
            .any(|(k, v)| k == "resource" && v == url.as_str()),
        "Unexpected T3 resource"
    );
    println!("Open this URL and choose Supervised access:\n{auth_url}");
    io::stdout().flush()?;
    let (mut socket, _) = listener.accept().await?;
    let mut line = String::new();
    BufReader::new((&mut socket).take(16384))
        .read_line(&mut line)
        .await?;
    let path = line
        .strip_prefix("GET /callback?")
        .and_then(|s| s.split_once(' '))
        .map(|(q, _)| q)
        .context("Expected a T3 OAuth callback")?;
    let callback = format!("{redirect}?{path}");
    let _ = socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nCache-Control: no-store\r\nConnection: close\r\n\r\nReturn to dotdot to finish setup.").await;
    drop(socket);
    let token = session
        .handle_callback_url(&callback)
        .await
        .map_err(|_| anyhow!("T3 authorization denied or callback invalid"))?;
    ensure!(
        token
            .scopes()
            .is_some_and(|scopes| scopes.iter().any(|s| s.as_str() == "orchestration:operate")),
        LOGIN
    );
    Ok(Grant {
        resource: url.to_string(),
        project_id: String::new(),
        access_token: token.access_token().secret().to_owned(),
        expires_at: now()?
            .checked_add(token.expires_in().context("No T3 grant expiry")?.as_secs())
            .context("Invalid expiry")?,
    })
}

async fn connect(grant: &Grant) -> Result<Client> {
    install_tls();
    let http = reqwest13::Client::builder()
        .redirect(reqwest13::redirect::Policy::none())
        .retry(reqwest13::retry::never())
        .build()?;
    let cfg = StreamableHttpClientTransportConfig::with_uri(grant.resource.clone())
        .auth_header(grant.access_token.clone())
        .reinit_on_expired_session(false);
    ().serve(StreamableHttpClientTransport::with_client(http, cfg))
        .await
        .map_err(|_| anyhow!("Cannot connect to T3 MCP. Check the URL and grant. {LOGIN}"))
}

async fn call(client: &Client, name: &'static str, args: Value) -> Result<Value> {
    let params = CallToolRequestParams::new(name).with_arguments(serde_json::from_value(args)?);
    let reply = client
        .peer()
        .call_tool(params)
        .await
        .map_err(|_| anyhow!("T3 {name} did not return a receipt"))?;
    ensure!(
        reply.is_error != Some(true),
        "T3 rejected {name}. Check project, model, supervised access and workspace settings"
    );
    reply
        .structured_content
        .context("Missing structured T3 response")
}

async fn verify(client: &Client, id: &str) -> Result<String> {
    let tools = client
        .list_all_tools()
        .await
        .map_err(|_| anyhow!("Cannot list T3 tools"))?;
    let tool = tools
        .iter()
        .find(|t| t.name == "t3_thread_launch")
        .context(LOGIN)?;
    let fields = tool
        .input_schema
        .get("properties")
        .context("Missing T3 launch schema")?;
    ensure!(
        [
            "projectId",
            "title",
            "message",
            "runtimeMode",
            "clientRequestId"
        ]
        .iter()
        .all(|key| fields.get(key).is_some()),
        "Incompatible T3 launch schema"
    );
    let project = call(client, "t3_project_read", json!({"projectId":id})).await?;
    ensure!(project["id"] == id, "Unexpected T3 project");
    Ok(format!(
        "Project {id}, model {}",
        project["defaultModelSelection"]["model"]
            .as_str()
            .unwrap_or("inherited")
    ))
}

async fn choose(client: &Client) -> Result<String> {
    let mut cursor = 0;
    let mut ids = Vec::new();
    loop {
        let page = timeout(
            TIMEOUT,
            call(
                client,
                "t3_project_list",
                json!({"cursor":cursor,"limit":100}),
            ),
        )
        .await??;
        for project in page["projects"]
            .as_array()
            .context("Invalid T3 project list")?
        {
            let id = project["id"].as_str().context("Missing project ID")?;
            ids.push(id.to_owned());
            println!(
                "{}) {} {} ({id})",
                ids.len(),
                project["title"],
                project["workspaceRoot"]
            );
        }
        let Some(next) = page["nextCursor"].as_u64() else {
            break;
        };
        ensure!(next > cursor, "Invalid T3 project cursor");
        cursor = next;
    }
    ensure!(!ids.is_empty(), "Add a project to T3 first");
    print!("Choose a project number (uses T3's workspace settings and may share the checkout): ");
    io::stdout().flush()?;
    let mut input = String::new();
    io::stdin().read_line(&mut input)?;
    let index = input
        .trim()
        .parse::<usize>()?
        .checked_sub(1)
        .context("Invalid selection")?;
    ids.get(index).cloned().context("Invalid project selection")
}

pub async fn login(path: &Path, raw: Option<String>, id: Option<String>, port: u16) -> Result<()> {
    let cfg = AppConfig::load(path)?;
    let url = endpoint(raw.as_deref().unwrap_or(&cfg.backends.t3_thread.mcp_url))?;
    ensure!(
        id.as_ref().is_none_or(|id| !id.trim().is_empty()),
        "Expected a T3 project ID"
    );
    let mut grant = timeout(Duration::from_secs(300), authorize(&url, port))
        .await
        .context("T3 login timed out")??;
    let client = timeout(TIMEOUT, connect(&grant)).await??;
    grant.project_id = match id {
        Some(id) => id,
        None => choose(&client).await?,
    };
    let summary = timeout(TIMEOUT, verify(&client, &grant.project_id)).await??;
    let mut doc = fs::read_to_string(path)?.parse::<toml_edit::DocumentMut>()?;
    doc["backends"]["t3_thread"]["mcp_url"] = toml_edit::value(url.as_str());
    doc["backends"]["t3_thread"]["project_id"] = toml_edit::value(&grant.project_id);
    atomic_write(&grant_path()?, &serde_json::to_vec(&grant)?)?;
    atomic_write(path, doc.to_string().as_bytes())?;
    println!("T3 ready. {summary}.");
    Ok(())
}

pub async fn check(cfg: &T3Config) -> Result<String> {
    let grant = read_grant(cfg)?;
    timeout(TIMEOUT, async {
        let client = connect(&grant).await?;
        let mut info = verify(&client, &grant.project_id).await?;
        if grant.expires_at.saturating_sub(now()?) < 3 * 86400 {
            info.push_str(". Sign-in expires within three days. Run dotdot t3 login");
        }
        Ok(info)
    })
    .await?
}

pub(super) fn ready(cfg: &T3Config) -> Result<()> {
    read_grant(cfg).map(|_| ())
}

fn receipt<'a>(result: &'a Value, project: &str) -> Result<&'a str> {
    let id = result["threadId"]
        .as_str()
        .filter(|id| !id.trim().is_empty())
        .context("No T3 thread ID")?;
    ensure!(result["projectId"] == project, "Unexpected T3 project");
    ensure!(
        result["runId"]
            .as_str()
            .is_some_and(|id| !id.trim().is_empty())
            && matches!(
                result["status"].as_str(),
                Some("preparing" | "queued" | "starting" | "running" | "waiting" | "completed")
            ),
        "Check thread {id} in T3. No active run was confirmed"
    );
    Ok(id)
}

/// The last cancellation check belongs after connection setup and before tools/call.
pub(super) async fn launch(
    cfg: &T3Config,
    task: &str,
    request_id: uuid::Uuid,
    dispatch: impl FnOnce() -> bool,
) -> Result<()> {
    let message = task.trim();
    ensure!(!message.is_empty(), "No task to send");
    let title: String = message
        .lines()
        .next()
        .unwrap_or_default()
        .chars()
        .take(80)
        .collect();
    let args = json!({
        "projectId":cfg.project_id, "title":title, "message":message,
        "runtimeMode":"approval-required", "clientRequestId":request_id.to_string()
    });
    let grant = read_grant(cfg)?;
    let client = timeout(TIMEOUT, connect(&grant))
        .await
        .context("T3 connection timed out")??;
    ensure!(dispatch(), "Voice call cancelled");
    let result = timeout(TIMEOUT, call(&client, "t3_thread_launch", args))
        .await
        .context("T3 reply timed out. Check T3 before repeating")?
        .context("Check T3 before repeating")?;
    let id = receipt(&result, &cfg.project_id).context("Check T3 before repeating")?;
    tracing::info!(thread_id = id, "T3 accepted voice task");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn acceptance_requires_matching_project_and_live_run() {
        let mut result = json!({"threadId":"t","projectId":"p","runId":"r","status":null});
        assert!(receipt(&result, "p").is_err());
        for status in [
            "failed",
            "interrupted",
            "rolled_back",
            "cancelled",
            "unknown",
        ] {
            result["status"] = json!(status);
            assert!(receipt(&result, "p").is_err());
        }
        for status in [
            "preparing",
            "queued",
            "starting",
            "running",
            "waiting",
            "completed",
        ] {
            result["status"] = json!(status);
            assert_eq!(receipt(&result, "p").unwrap(), "t");
            assert!(receipt(&result, "other").is_err());
        }
        result["runId"] = Value::Null;
        assert!(receipt(&result, "p").is_err());
    }
}
