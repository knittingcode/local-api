mod config;
mod contract;
mod http;
mod supervisor;
mod wire;

use anyhow::{Context, Result, bail, ensure};
use config::{Approval, Paths};
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet, env, fs, os::unix::fs::PermissionsExt, path::Path, process::ExitCode,
    sync::Arc, time::Duration,
};
use supervisor::Registry;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, UnixListener, UnixStream},
    signal::unix::{SignalKind, signal},
    sync::{Semaphore, mpsc, oneshot},
    time::timeout,
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

const HELP: &str = "local-api 0.1.0
  serve [--port PORT]
  init
  status
  doctor
  plugins list
  plugins inspect ID
  plugins install BUNDLE [--alias] [--scope SCOPE ...]
  plugins enable ID
  plugins disable ID

Set LOCAL_API_PORT to override port 8765 and LOCAL_API_TIMEOUT_MS
to set the request budget (1–30000, default 5000).
Installing a bundle explicitly approves its locally staged artifacts.
Specify each operation or event permission to grant with --scope.";

#[tokio::main]
async fn main() -> ExitCode {
    if let Err(error) = run().await {
        eprintln!("local-api: {error:#}");
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}

async fn run() -> Result<()> {
    let arguments: Vec<_> = env::args().skip(1).collect();
    let command: Vec<_> = arguments.iter().map(String::as_str).collect();
    if matches!(command.as_slice(), [] | ["help" | "--help" | "-h"]) {
        println!("{HELP}");
        return Ok(());
    }
    if command == ["--version"] {
        println!("local-api {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    let paths = Paths::from_env()?;
    match command.as_slice() {
        ["init"] => paths.initialize()?,
        ["serve"] => serve(paths, port(None)?).await?,
        ["serve", "--port", value] => serve(paths, port(Some(value))?).await?,
        ["status"] => print_json(&snapshot(&paths).await?)?,
        ["doctor"] => {
            check_paths(&paths)?;
            let status = snapshot(&paths)
                .await
                .context("engine control socket unavailable")?;
            print_json(&status)?;
            let failed = status["plugins"]
                .as_array()
                .context("missing plugin diagnostics")?
                .iter()
                .any(|entry| entry["enabled"] == true && entry["state"] != "ready");
            ensure!(!failed, "one or more enabled plugins are unavailable");
        }
        ["plugins", "list"] => print_json(&snapshot(&paths).await?["plugins"])?,
        ["plugins", "inspect", id] => {
            ensure!(config::valid_id(id), "invalid plugin ID");
            let status = snapshot(&paths).await?;
            let entry = status["plugins"]
                .as_array()
                .context("missing plugin diagnostics")?
                .iter()
                .find(|entry| entry["id"] == *id)
                .context("plugin is not installed")?;
            print_json(entry)?;
        }
        ["plugins", operation @ ("enable" | "disable"), id] => {
            paths.initialize()?;
            let _lock = config::lock(&paths.config.join("settings.lock"))?;
            let mut approval = Approval::load(&paths, id)?;
            approval.enabled = *operation == "enable";
            approval.store(&paths)?;
            tracing::info!(
                plugin = *id,
                enabled = approval.enabled,
                "plugin policy changed"
            );
            println!("{id} {operation}d");
        }
        ["plugins", "install", bundle, options @ ..] => {
            let mut alias = false;
            let mut scopes = BTreeSet::new();
            let mut flags = options.iter();
            while let Some(flag) = flags.next() {
                match *flag {
                    "--alias" => alias = true,
                    "--scope" => {
                        let scope = flags.next().context("--scope requires a permission name")?;
                        scopes.insert((*scope).to_owned());
                    }
                    _ => bail!("unknown install option"),
                }
            }
            paths.initialize()?;
            let id = contract::install(&paths, Path::new(bundle), alias, scopes)?;
            println!("Approved and enabled {id}");
        }
        _ => bail!("invalid command, see local-api --help"),
    }
    Ok(())
}

fn port(override_port: Option<&str>) -> Result<u16> {
    let configured = env::var("LOCAL_API_PORT").ok();
    let port = override_port
        .or(configured.as_deref())
        .unwrap_or("8765")
        .parse()?;
    ensure!(port != 0, "port must be nonzero");
    Ok(port)
}

fn check_paths(paths: &Paths) -> Result<()> {
    config::verify_private_dir(&paths.config)?;
    config::verify_private_dir(&paths.data)?;
    config::verify_private_dir(&paths.runtime)?;
    let read = config::token_digest(&paths.config.join("read.token"))?;
    let write = config::token_digest(&paths.config.join("write.token"))?;
    ensure!(read != write, "read and write tokens must differ");
    Ok(())
}

async fn serve(paths: Paths, port: u16) -> Result<()> {
    tracing_subscriber::fmt()
        .json()
        .with_current_span(false)
        .init();
    let budget: u64 = env::var("LOCAL_API_TIMEOUT_MS")
        .unwrap_or_else(|_| "5000".into())
        .parse()?;
    ensure!((1..=30_000).contains(&budget), "invalid request budget");
    paths.initialize()?;
    check_paths(&paths)?;
    let _lock = config::lock(&paths.runtime.join("engine.lock"))?;
    let http = TcpListener::bind(std::net::SocketAddr::from(([127, 0, 0, 1], port)))
        .await
        .context("bind loopback HTTP listener")?;
    let control = paths.control();
    match fs::remove_file(&control) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let local = UnixListener::bind(&control).context("bind owner control socket")?;
    let _control_cleanup = ControlFile(&control);
    fs::set_permissions(&control, fs::Permissions::from_mode(0o600))?;

    let registry = Registry::default();
    let stop = CancellationToken::new();
    let app = http::Http {
        paths: paths.clone(),
        registry: registry.clone(),
        port,
        budget: Duration::from_millis(budget),
        stop: stop.clone(),
        ingress: Arc::new(Semaphore::new(128)),
        subscribers: Arc::new(Semaphore::new(64)),
    }
    .router();
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    let tasks = TaskTracker::new();
    let (refresh, requests) = mpsc::channel(16);
    tasks.spawn(supervisor::reconcile(
        paths,
        registry.clone(),
        stop.clone(),
        requests,
    ));
    let connections = Arc::new(Semaphore::new(128));
    let controls = Arc::new(Semaphore::new(16));
    tracing::info!(port, "loopback API listening");
    let result = loop {
        tokio::select! {
            _ = interrupt.recv() => break Ok(()),
            _ = terminate.recv() => break Ok(()),
            accepted = http.accept() => match accepted {
                Ok((stream, _)) => {
                    let Ok(permit) = Arc::clone(&connections).try_acquire_owned() else { continue };
                    let service = TowerToHyperService::new(app.clone());
                    let stop = stop.clone();
                    tasks.spawn(async move {
                        let _permit = permit;
                        let mut builder = hyper::server::conn::http1::Builder::new();
                        builder.timer(TokioTimer::new()).header_read_timeout(Duration::from_secs(5))
                            .max_buf_size(16_384).keep_alive(false);
                        let connection = builder.serve_connection(TokioIo::new(stream), service);
                        tokio::pin!(connection);
                        tokio::select! {
                            _ = &mut connection => {}
                            _ = stop.cancelled() => {
                                connection.as_mut().graceful_shutdown();
                                let _ = timeout(Duration::from_secs(3), &mut connection).await;
                            }
                        }
                    });
                }
                Err(error) => break Err(error.into()),
            },
            accepted = local.accept() => match accepted {
                Ok((stream, _)) => {
                    let Ok(permit) = Arc::clone(&controls).try_acquire_owned() else { continue };
                    if !stream.peer_cred().is_ok_and(|credentials| credentials.uid() == config::uid()) {
                        continue;
                    }
                    let registry = registry.clone();
                    let refresh = refresh.clone();
                    tasks.spawn(async move {
                        let _permit = permit;
                        let _ = timeout(Duration::from_secs(2), control_status(stream, registry, port, refresh)).await;
                    });
                }
                Err(error) => break Err(error.into()),
            },
        }
    };
    stop.cancel();
    tasks.close();
    tasks.wait().await;
    result
}

struct ControlFile<'a>(&'a Path);

impl Drop for ControlFile<'_> {
    fn drop(&mut self) {
        let _ = fs::remove_file(self.0);
    }
}

async fn control_status(
    mut stream: UnixStream,
    registry: Registry,
    port: u16,
    refresh: mpsc::Sender<oneshot::Sender<()>>,
) -> Result<()> {
    let mut command = [0; 7];
    stream.read_exact(&mut command).await?;
    ensure!(&command == b"status\n", "invalid control request");
    // Include approvals committed before this request, even between poll ticks.
    let (completed, reconciled) = oneshot::channel();
    refresh
        .send(completed)
        .await
        .context("registry unavailable")?;
    reconciled.await.context("registry refresh interrupted")?;
    let plugins: Vec<_> = registry
        .read()
        .unwrap()
        .values()
        .map(|entry| entry.status())
        .collect();
    let value =
        json!({"status":"ready","version":env!("CARGO_PKG_VERSION"),"port":port,"plugins":plugins});
    stream.write_all(&serde_json::to_vec(&value)?).await?;
    stream.shutdown().await?;
    Ok(())
}

async fn snapshot(paths: &Paths) -> Result<Value> {
    config::verify_private_dir(&paths.runtime)?;
    timeout(Duration::from_secs(3), async {
        let mut stream = UnixStream::connect(paths.control()).await?;
        ensure!(
            stream.peer_cred()?.uid() == config::uid(),
            "unexpected control socket owner"
        );
        stream.write_all(b"status\n").await?;
        let mut bytes = Vec::new();
        stream.take(4 * 1024 * 1024).read_to_end(&mut bytes).await?;
        Ok(serde_json::from_slice(&bytes)?)
    })
    .await?
}

fn print_json(value: &Value) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(value)?);
    Ok(())
}
