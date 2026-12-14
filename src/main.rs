use std::fs::OpenOptions;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use tracing_subscriber::EnvFilter;

use dotdot_bridge::backends::chatgpt_dot::{probe_selectors, run_interactive_login};
use dotdot_bridge::backends::create_backends;
use dotdot_bridge::bridge::deploy::run_deploy;
use dotdot_bridge::bridge::doctor::run_doctor;
use dotdot_bridge::bridge::init::{InitOptions, run_init_with_options};
use dotdot_bridge::bridge::server::BridgeServer;
use dotdot_bridge::bridge::service::run_install_service;
use dotdot_bridge::config::{AppConfig, BackendKind, resolve_dotenv_path};
use dotdot_bridge::satellite::{run_satellite_check, run_satellite_daemon};

#[derive(Parser, Debug)]
#[command(
    name = "dotdot",
    version,
    about = "Turn a 2nd-gen Amazon Echo Dot (postmarketOS/Nura) into a Wi-Fi voice satellite"
)]
struct Cli {
    /// Enable verbose debug logging.
    #[arg(short, long, global = true)]
    verbose: bool,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Guided setup: generates .env token, selects assistants & custom wake words, and writes config.local.toml.
    Init {
        #[arg(long, default_value = "config.local.toml")]
        config: PathBuf,
        #[arg(long, default_value = ".env")]
        dotenv: PathBuf,
        /// Accept detected defaults without prompting.
        #[arg(long)]
        non_interactive: bool,
        /// Comma-separated voice assistants to enable (e.g. `dot`, `muse`, `dot,muse`, `dot,t3`, `modular`).
        #[arg(long)]
        assistants: Option<String>,
        /// Custom wake-word mappings (`backend=phrase`, repeatable, e.g. `--wake-word dot="hey jarvis" --wake-word muse="hey muse"`).
        #[arg(long = "wake-word")]
        wake_words: Vec<String>,
    },
    /// Set up the T3 Code connection on the bridge.
    T3 {
        #[command(subcommand)]
        command: T3Command,
    },
    /// Open visible Chrome for one-time ChatGPT Dot sign-in.
    Login {
        #[arg(long, default_value = "config.local.toml")]
        config: PathBuf,
    },
    /// Check config, secrets, PipeWire, Chrome profile, Muse pairing, selectors, and SSH reachability.
    Doctor {
        #[arg(long, default_value = "config.local.toml")]
        config: PathBuf,
        #[arg(long)]
        dotenv: Option<PathBuf>,
        /// Launch headless Chrome against the persistent profile to verify live DOM selectors.
        #[arg(long)]
        check_selectors: bool,
        /// Test non-interactive SSH connectivity to the Echo Dot.
        #[arg(long)]
        check_ssh: bool,
        /// Override Chromium profile directory (e.g. a cloned profile for non-disruptive checks).
        #[arg(long)]
        profile_override: Option<PathBuf>,
    },
    /// Deploy the single-binary satellite (and optional sherpa-onnx wake word) to the Echo Dot.
    Deploy {
        #[arg(long, default_value = "config.local.toml")]
        config: PathBuf,
        #[arg(long)]
        dotenv: Option<PathBuf>,
        /// Print the deployment plan without making SSH calls.
        #[arg(long)]
        dry_run: bool,
    },
    /// Run the host Wi-Fi voice bridge server.
    Bridge {
        #[arg(long, default_value = "config.local.toml")]
        config: PathBuf,
        #[arg(long)]
        dotenv: Option<PathBuf>,
    },
    /// Install and enable the host systemd --user bridge service.
    InstallService {
        #[arg(long, default_value = "config.local.toml")]
        config: PathBuf,
        #[arg(long)]
        dotenv: Option<PathBuf>,
        #[arg(long)]
        dry_run: bool,
    },
    /// Echo Dot (Nura / postmarketOS) satellite commands.
    Satellite {
        #[command(subcommand)]
        command: SatelliteCommands,
    },
}

#[derive(Subcommand, Debug)]
enum SatelliteCommands {
    /// Verify Echo Dot Nura hardware paths, auth token, and optional wake-word runtime.
    Check {
        #[arg(long, default_value = "/var/lib/dotdot/config.local.toml")]
        config: PathBuf,
        #[arg(long)]
        dotenv: Option<PathBuf>,
        /// Exit non-zero if any required hardware or auth check is MISSING.
        #[arg(long)]
        strict: bool,
    },
    /// Run the Echo Dot satellite daemon.
    Run {
        #[arg(long, default_value = "/var/lib/dotdot/config.local.toml")]
        config: PathBuf,
        #[arg(long)]
        dotenv: Option<PathBuf>,
        /// Optional log file path (recommend /tmp/dotdot-satellite.log on Echo Dot).
        #[arg(long)]
        log_file: Option<PathBuf>,
    },
}

#[derive(Subcommand, Debug)]
enum T3Command {
    /// Authorize dotdot and select the project for voice tasks.
    Login {
        #[arg(long, default_value = "config.local.toml")]
        config: PathBuf,
        /// T3 Code MCP URL from Sharing & access. Reuses the saved URL if omitted.
        #[arg(long)]
        url: Option<String>,
        /// Exact project ID. Omit to select from a list.
        #[arg(long)]
        project_id: Option<String>,
        /// Port on 127.0.0.1 for the browser callback.
        #[arg(long, default_value_t = 47831)]
        callback_port: u16,
    },
}

fn init_logging(verbose: bool, log_file: Option<&Path>) -> Result<()> {
    let filter = if verbose {
        EnvFilter::new("debug")
    } else {
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"))
    };

    // MCP traces can contain private messages and authorization data.
    let filter = filter.add_directive("rmcp=off".parse()?);
    if let Some(path) = log_file {
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .with_context(|| format!("failed to open log file {}", path.display()))?;
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_ansi(false)
            .with_writer(std::sync::Mutex::new(file))
            .init();
    } else {
        tracing_subscriber::fmt().with_env_filter(filter).init();
    }
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let log_file = match &cli.command {
        Commands::Satellite {
            command: SatelliteCommands::Run { log_file, .. },
        } => log_file.as_deref(),
        _ => None,
    };

    if let Err(err) = init_logging(cli.verbose, log_file) {
        eprintln!("Failed to initialize logging: {err:#}");
        return ExitCode::FAILURE;
    }

    match run(cli).await {
        Ok(code) => code,
        Err(err) => {
            eprintln!("error: {err:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> Result<ExitCode> {
    match cli.command {
        Commands::Init {
            config,
            dotenv,
            non_interactive,
            assistants,
            wake_words,
        } => {
            run_init_with_options(
                &config,
                &dotenv,
                InitOptions {
                    non_interactive,
                    assistants,
                    wake_words,
                },
            )?;
            Ok(ExitCode::SUCCESS)
        }
        Commands::T3 {
            command:
                T3Command::Login {
                    config,
                    url,
                    project_id,
                    callback_port,
                },
        } => {
            dotdot_bridge::backends::t3_mcp::login(&config, url, project_id, callback_port).await?;
            Ok(ExitCode::SUCCESS)
        }
        Commands::Login { config } => {
            let cfg = AppConfig::load(&config)?;
            let active = cfg.bridge.active_backends();
            if active.contains(&BackendKind::ChatgptDotCall) {
                run_interactive_login(&cfg).await?;
            } else if active.contains(&BackendKind::MuseGadgetCall) {
                anyhow::bail!(
                    "`muse-gadget-call` uses paired Muse Gadget SDK credentials in {} (no Chrome login needed); see docs/MUSE.md to pair via `musegadget pair`",
                    cfg.resolve_muse_gadget_state_dir().display()
                );
            } else if active.contains(&BackendKind::T3Thread) {
                anyhow::bail!("Use `dotdot t3 login` for T3 Code (see docs/T3.md)");
            } else {
                anyhow::bail!("`modular-pipeline` does not require browser login");
            }
            Ok(ExitCode::SUCCESS)
        }
        Commands::Doctor {
            config,
            dotenv,
            check_selectors,
            check_ssh,
            profile_override,
        } => {
            let cfg = AppConfig::load(&config)?;
            let dotenv_path = resolve_dotenv_path(&config, dotenv.as_deref());
            if check_selectors && profile_override.is_some() {
                let report = probe_selectors(&cfg, profile_override).await?;
                println!(
                    "Selector probe: url={} authenticated={} call_button={:?} active_call={:?}",
                    report.url,
                    report.authenticated,
                    report.matched_call_button,
                    report.matched_active_call
                );
                let ok = report.authenticated
                    && (report.matched_call_button.is_some()
                        || report.matched_active_call.is_some());
                return Ok(if ok {
                    ExitCode::SUCCESS
                } else {
                    ExitCode::FAILURE
                });
            }
            let report =
                run_doctor(&cfg, dotenv_path.as_deref(), check_selectors, check_ssh).await?;
            report.print_table();
            Ok(if report.has_failures() {
                ExitCode::FAILURE
            } else {
                ExitCode::SUCCESS
            })
        }
        Commands::Deploy {
            config,
            dotenv,
            dry_run,
        } => {
            let cfg = AppConfig::load(&config)?;
            let dotenv_path = resolve_dotenv_path(&config, dotenv.as_deref());
            run_deploy(&cfg, dotenv_path.as_deref(), dry_run).await?;
            Ok(ExitCode::SUCCESS)
        }
        Commands::Bridge { config, dotenv } => {
            let cfg = AppConfig::load(&config)?;
            let dotenv_path = resolve_dotenv_path(&config, dotenv.as_deref());
            let token = cfg.resolve_bridge_token(dotenv_path.as_deref())?;
            let backends = create_backends(&cfg, dotenv_path);
            let server = BridgeServer::new_routed(cfg, token, backends);
            server.run().await?;
            Ok(ExitCode::SUCCESS)
        }
        Commands::InstallService {
            config,
            dotenv,
            dry_run,
        } => {
            let dotenv_path = resolve_dotenv_path(&config, dotenv.as_deref());
            let unit_path = run_install_service(&config, dotenv_path.as_deref(), dry_run)?;
            if !dry_run {
                println!("Installed and enabled {}", unit_path.display());
            }
            Ok(ExitCode::SUCCESS)
        }
        Commands::Satellite { command } => match command {
            SatelliteCommands::Check {
                config,
                dotenv,
                strict,
            } => {
                let cfg = AppConfig::load(&config)?;
                let dotenv_path = resolve_dotenv_path(&config, dotenv.as_deref());
                let code = run_satellite_check(&cfg, dotenv_path.as_deref(), strict)?;
                Ok(if code == 0 {
                    ExitCode::SUCCESS
                } else {
                    ExitCode::FAILURE
                })
            }
            SatelliteCommands::Run {
                config,
                dotenv,
                log_file: _,
            } => {
                let cfg = AppConfig::load(&config)?;
                let dotenv_path = resolve_dotenv_path(&config, dotenv.as_deref());
                run_satellite_daemon(cfg, dotenv_path.as_deref()).await?;
                Ok(ExitCode::SUCCESS)
            }
        },
    }
}
