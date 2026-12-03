use crate::{
    config::{Approval, Paths},
    contract::{Fields, Plugin, Route},
    wire::{self, Fatal, Worker},
};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs,
    os::{fd::AsRawFd, unix::process::CommandExt},
    sync::{Arc, RwLock},
    time::{Duration, Instant},
};
use tokio::{
    net::UnixStream,
    process::{Child, Command},
    sync::{broadcast, mpsc, oneshot},
    time::{interval, sleep, timeout},
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use uuid::Uuid;

pub type Registry = Arc<RwLock<BTreeMap<String, Arc<Entry>>>>;

pub struct Entry {
    pub approval: Approval,
    pub plugin: Option<Plugin>,
    pub state: RwLock<State>,
    stop: CancellationToken,
}

pub struct State {
    pub phase: &'static str,
    pub session: Option<Arc<Session>>,
    pub launches: u64,
}

impl Entry {
    pub fn status(&self) -> Value {
        let state = self.state.read().unwrap();
        json!({
            "id":self.approval.id, "enabled": self.approval.enabled, "state": state.phase,
            "launches": state.launches, "release": self.plugin.as_ref().map(|p| &p.manifest.release),
            "mount": self.plugin.as_ref().map(|p| &p.mount),
            "contractSha256": self.plugin.as_ref().map(|p| &p.manifest.contract.sha256),
            "activeOperations": state.session.as_ref().map(|s| &s.operations),
            "activeTopics": state.session.as_ref().map(|s| &s.topics),
            "approvedScopes": self.approval.approved_scopes,
        })
    }

    fn set(&self, phase: &'static str, session: Option<Arc<Session>>) {
        let mut state = self.state.write().unwrap();
        if let Some(old) = state.session.take() {
            old.closed.cancel();
        }
        if self.stop.is_cancelled() {
            if let Some(session) = session {
                session.closed.cancel();
            }
            state.phase = "withdrawn";
        } else {
            state.phase = phase;
            state.session = session;
        }
    }
}

pub struct Session {
    pub operations: BTreeSet<String>,
    pub topics: BTreeSet<String>,
    pub calls: mpsc::Sender<Call>,
    pub events: broadcast::Sender<Event>,
    pub closed: CancellationToken,
}

#[derive(Clone)]
pub struct Event {
    pub topic: String,
    pub data: Value,
}

pub struct Call {
    pub route: Arc<Route>,
    pub path: Fields,
    pub query: Fields,
    pub body: Option<Value>,
    pub deadline: Instant,
    pub reply: oneshot::Sender<Outcome>,
}

pub enum Outcome {
    Response(u16, Option<Value>),
    Error(u16),
}

pub async fn reconcile(
    paths: Paths,
    registry: Registry,
    stop: CancellationToken,
    mut refresh: mpsc::Receiver<oneshot::Sender<()>>,
) {
    let tracker = TaskTracker::new();
    let mut timer = interval(Duration::from_secs(1));
    loop {
        let completed = tokio::select! {
            _ = stop.cancelled() => break,
            _ = timer.tick() => None,
            Some(completed) = refresh.recv() => Some(completed),
        };
        let mut approvals = BTreeMap::new();
        match fs::read_dir(paths.approvals()) {
            Ok(files) => {
                for file in files.flatten() {
                    let name = file.file_name();
                    let Some(id) = name.to_str().filter(|id| crate::config::valid_id(id)) else {
                        continue;
                    };
                    match Approval::load(&paths, id) {
                        Ok(approval) => {
                            approvals.insert(id.to_owned(), approval);
                        }
                        Err(_) => tracing::warn!(plugin = id, "invalid approval record"),
                    }
                    if approvals.len() > 64 {
                        tracing::warn!("installed plugin limit exceeded");
                        approvals.clear();
                        break;
                    }
                }
            }
            Err(_) => tracing::warn!("approval directory unavailable"),
        }

        // Withdraw changed sessions immediately and compile replacements without
        // holding the registry lock across filesystem reads or schema compilation.
        let missing: Vec<_> = {
            let mut entries = registry.write().unwrap();
            entries.retain(|id, entry| {
                let keep = approvals.get(id) == Some(&entry.approval);
                if keep {
                    approvals.remove(id);
                }
                if !keep {
                    entry.stop.cancel();
                    entry.set("withdrawn", None);
                }
                keep
            });
            approvals.into_values().collect()
        };
        for approval in missing {
            if stop.is_cancelled() {
                break;
            }
            let plugin = Plugin::load(&paths, &approval).ok();
            let phase = if plugin.is_none() {
                "invalid_bundle"
            } else if approval.enabled {
                "starting"
            } else {
                "disabled"
            };
            let entry = Arc::new(Entry {
                approval,
                plugin,
                stop: stop.child_token(),
                state: RwLock::new(State {
                    phase,
                    session: None,
                    launches: 0,
                }),
            });
            registry
                .write()
                .unwrap()
                .insert(entry.approval.id.clone(), Arc::clone(&entry));
            if phase == "starting" {
                tracker.spawn(supervise(paths.clone(), entry));
            }
        }
        if let Some(completed) = completed {
            let _ = completed.send(());
        }
    }
    tracker.close();
    tracker.wait().await;
}

async fn supervise(paths: Paths, entry: Arc<Entry>) {
    let mut failures = VecDeque::new();
    loop {
        if entry.stop.is_cancelled() {
            break;
        }
        entry.state.write().unwrap().launches += 1;
        entry.set("starting", None);
        let start = Instant::now();
        let phase = run_worker(&paths, &entry).await;
        entry.set(phase, None);
        tracing::info!(
            plugin = entry.approval.id,
            state = phase,
            "worker lifecycle changed"
        );
        if entry.stop.is_cancelled()
            || matches!(
                phase,
                "incompatible" | "registration_denied" | "invalid_bundle"
            )
        {
            break;
        }
        let now = Instant::now();
        if now.duration_since(start) >= Duration::from_secs(300) {
            failures.clear();
        }
        failures.retain(|at| now.duration_since(*at) < Duration::from_secs(300));
        failures.push_back(now);
        if failures.len() >= 5 {
            entry.set("circuit_open", None);
            break;
        }
        let jitter = u64::from(Uuid::new_v4().as_bytes()[0]) * 2;
        let delay = Duration::from_secs((1_u64 << (failures.len() - 1)).min(60))
            + Duration::from_millis(jitter);
        tokio::select! {
            _ = entry.stop.cancelled() => break,
            _ = sleep(delay) => {},
        }
    }
}

async fn run_worker(paths: &Paths, entry: &Entry) -> &'static str {
    // Recheck the approved bytes before every launch, including crash recovery.
    let Ok(plugin) = Plugin::load(paths, &entry.approval) else {
        return "invalid_bundle";
    };
    let workdir = paths.runtime.join(format!("worker-{}", Uuid::new_v4()));
    if crate::config::private_dir(&workdir).is_err() {
        return "launch_failed";
    }
    let phase = match spawn(&plugin, &workdir) {
        Ok((mut child, channel)) => {
            let result = tokio::select! {
                _ = entry.stop.cancelled() => "stopped",
                result = connection(entry, &plugin, channel) => result,
            };
            entry.set(result, None);
            kill_group(&mut child).await;
            result
        }
        Err(_) => "launch_failed",
    };
    let _ = fs::remove_dir_all(workdir);
    phase
}

fn spawn(plugin: &Plugin, workdir: &std::path::Path) -> Result<(Child, UnixStream)> {
    let (engine, worker) = std::os::unix::net::UnixStream::pair()?;
    engine.set_nonblocking(true)?;
    let channel = UnixStream::from_std(engine)?;
    let fd = worker.as_raw_fd();
    let mut command = std::process::Command::new(&plugin.executable);
    command
        .current_dir(workdir)
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .process_group(0);
    // SAFETY: pre_exec uses only async-signal-safe libc calls and errno.
    unsafe {
        command.pre_exec(move || {
            // Mark inherited non-stdio handles close-on-exec before allowing fd 3.
            if libc::syscall(
                libc::SYS_close_range,
                3_u32,
                u32::MAX,
                libc::CLOSE_RANGE_CLOEXEC,
            ) < 0
            {
                return Err(std::io::Error::last_os_error());
            }
            if (if fd == 3 {
                libc::fcntl(fd, libc::F_SETFD, 0)
            } else {
                libc::dup2(fd, 3)
            }) < 0
            {
                return Err(std::io::Error::last_os_error());
            }
            let core = libc::rlimit {
                rlim_cur: 0,
                rlim_max: 0,
            };
            let handles = libc::rlimit {
                rlim_cur: 128,
                rlim_max: 128,
            };
            let address_space = libc::rlimit {
                rlim_cur: 1024 * 1024 * 1024,
                rlim_max: 1024 * 1024 * 1024,
            };
            for (resource, limit) in [
                (libc::RLIMIT_CORE, core),
                (libc::RLIMIT_NOFILE, handles),
                (libc::RLIMIT_AS, address_space),
            ] {
                if libc::setrlimit(resource, &limit) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
            }
            Ok(())
        });
    }
    let child = Command::from(command).kill_on_drop(true).spawn()?;
    Ok((child, channel))
}

async fn kill_group(child: &mut Child) {
    if let Some(pid) = child.id() {
        // SAFETY: the freshly spawned worker is leader of its own process group.
        unsafe {
            libc::kill(-(pid as i32), libc::SIGKILL);
        }
    }
    let _ = child.wait().await;
}

async fn connection(entry: &Entry, plugin: &Plugin, mut channel: UnixStream) -> &'static str {
    let session_id = Uuid::new_v4().to_string();
    let registration = handshake(plugin, &mut channel, &session_id).await;
    let (operations, topics) = match registration {
        Ok(active) => active,
        Err(fatal) => {
            let _ = wire::send(&mut channel, &json!({"type":"fatal","code":fatal})).await;
            return match fatal {
                Fatal::Incompatible => "incompatible",
                Fatal::RegistrationDenied => "registration_denied",
                _ => "handshake_failed",
            };
        }
    };
    let (calls, inbox) = mpsc::channel(32);
    let (events, _) = broadcast::channel(64);
    let session = Arc::new(Session {
        operations,
        topics,
        calls,
        events,
        closed: CancellationToken::new(),
    });
    if entry.stop.is_cancelled() {
        return "stopped";
    }
    entry.set("ready", Some(Arc::clone(&session)));
    tracing::info!(
        plugin = entry.approval.id,
        session = session_id,
        "worker registered"
    );
    if exchange(
        channel,
        &session_id,
        &session,
        plugin,
        &entry.approval,
        inbox,
    )
    .await
    .is_ok()
    {
        "disconnected"
    } else {
        "protocol_or_transport_error"
    }
}

async fn handshake(
    plugin: &Plugin,
    channel: &mut UnixStream,
    session_id: &str,
) -> Result<(BTreeSet<String>, BTreeSet<String>), Fatal> {
    let greeting = timeout(wire::DEADLINE, wire::receive(channel))
        .await
        .map_err(|_| Fatal::ProtocolError)?
        .map_err(|_| Fatal::ProtocolError)?;
    let Worker::Hello {
        plugin_id,
        release,
        versions,
    } = greeting
    else {
        return Err(Fatal::ProtocolError);
    };
    if plugin_id != plugin.manifest.plugin_id || release != plugin.manifest.release {
        return Err(Fatal::RegistrationDenied);
    }
    if versions.is_empty()
        || versions.len() > 16
        || versions.iter().collect::<BTreeSet<_>>().len() != versions.len()
        || !versions.iter().all(|version| {
            version.split_once('.').is_some_and(|(major, minor)| {
                major
                    .parse::<u32>()
                    .is_ok_and(|value| value > 0 && value.to_string() == major)
                    && minor
                        .parse::<u32>()
                        .is_ok_and(|value| value.to_string() == minor)
            })
        })
    {
        return Err(Fatal::ProtocolError);
    }
    if !versions.iter().any(|version| version == "1.0")
        || !plugin
            .manifest
            .wire_versions
            .iter()
            .any(|version| version == "1.0")
    {
        return Err(Fatal::Incompatible);
    }
    wire::send(
        channel,
        &json!({"type":"welcome","version":"1.0","sessionId":session_id}),
    )
    .await
    .map_err(|_| Fatal::ProtocolError)?;
    let registration = timeout(wire::DEADLINE, wire::receive(channel))
        .await
        .map_err(|_| Fatal::ProtocolError)?
        .map_err(|_| Fatal::ProtocolError)?;
    let Worker::Register {
        session_id: claimed,
        contract_sha256,
        operations,
        topics,
    } = registration
    else {
        return Err(Fatal::ProtocolError);
    };
    if claimed != session_id || contract_sha256 != plugin.manifest.contract.sha256 {
        return Err(Fatal::RegistrationDenied);
    }
    let operations = subset(operations, |name| {
        plugin.routes.iter().any(|route| route.id == name)
    })?;
    let topics = subset(topics, |name| plugin.events.contains_key(name))?;
    wire::send(
        channel,
        &json!({"type":"registered","sessionId":session_id}),
    )
    .await
    .map_err(|_| Fatal::ProtocolError)?;
    Ok((operations, topics))
}

fn subset(values: Vec<String>, declared: impl Fn(&str) -> bool) -> Result<BTreeSet<String>, Fatal> {
    let count = values.len();
    let selected: BTreeSet<_> = values.into_iter().collect();
    if selected.len() != count || !selected.iter().all(|name| declared(name)) {
        return Err(Fatal::RegistrationDenied);
    }
    Ok(selected)
}

async fn exchange(
    channel: UnixStream,
    id: &str,
    session: &Session,
    plugin: &Plugin,
    approval: &Approval,
    mut calls: mpsc::Receiver<Call>,
) -> Result<()> {
    let (mut reader, mut writer) = channel.into_split();
    let (inbound, mut incoming) = mpsc::channel(64);
    let (outbound, mut outgoing) = mpsc::channel::<Value>(64);
    // Keep a partially read frame alive across dispatch, deadline and heartbeat ticks.
    let read = async {
        loop {
            let message = match wire::receive(&mut reader).await {
                Ok(message) => message,
                Err(error) => return Err(error),
            };
            if inbound.try_send(message).is_err() {
                return Err(anyhow::anyhow!("inbound queue overflow"));
            }
        }
    };
    let write = async {
        while let Some(message) = outgoing.recv().await {
            wire::send(&mut writer, &message).await?;
        }
        Ok(())
    };
    let dispatch = async {
        let mut pending = BTreeMap::<String, Call>::new();
        let mut tick = interval(Duration::from_millis(50));
        let mut next_ping = Instant::now() + Duration::from_secs(10);
        let mut pong: Option<(String, Instant)> = None;
        let mut tokens = 100.0_f64;
        let mut last_publish = Instant::now();
        loop {
            tokio::select! {
                _ = session.closed.cancelled() => return Ok(()),
                call = calls.recv() => {
                    let Some(call) = call else { return Ok(()) };
                    if call.reply.is_closed() { continue; }
                    let remaining = call.deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        let _ = call.reply.send(Outcome::Error(504));
                        continue;
                    }
                    if pending.len() >= 32 {
                        let _ = call.reply.send(Outcome::Error(503));
                        continue;
                    }
                    let request = Uuid::new_v4().to_string();
                    let mut frame = json!({"type":"invoke","sessionId":id,"id":request,
                        "operationId":call.route.id,"path":call.path,"query":call.query,
                        "budgetMs":remaining.as_millis().clamp(1,30_000)});
                    if let Some(body) = &call.body { frame["body"] = body.clone(); }
                    if outbound.try_send(frame).is_err() {
                        let _ = call.reply.send(Outcome::Error(503));
                        anyhow::bail!("outbound queue overflow");
                    }
                    pending.insert(request, call);
                }
                message = incoming.recv() => {
                    match message.context("worker link closed")? {
                        Worker::Result { session_id, id: request, status, body } => {
                            ensure!(session_id == id && wire::valid_id(&request), "invalid result identity");
                            if let Some(call) = pending.remove(&request) {
                                let valid = call.route.valid_response(status, body.as_ref());
                                let outcome = if !valid { Outcome::Error(502) }
                                    else if Instant::now() >= call.deadline { Outcome::Error(504) }
                                    else { Outcome::Response(status, body) };
                                let _ = call.reply.send(outcome);
                                ensure!(valid, "invalid response");
                            }
                        }
                        Worker::Failure { session_id, id: request, code } => {
                            ensure!(session_id == id && wire::valid_id(&request), "invalid failure identity");
                            if let Some(call) = pending.remove(&request) {
                                let status = match code {
                                    wire::Failure::Unavailable => 503,
                                    wire::Failure::Timeout => 504,
                                    wire::Failure::Internal => 502,
                                };
                                let _ = call.reply.send(Outcome::Error(status));
                            }
                        }
                        Worker::Publish { session_id, topic, data } => {
                            ensure!(session_id == id && session.topics.contains(&topic), "invalid publication identity");
                            let spec = &plugin.events[&topic];
                            ensure!(spec.schema.is_valid(&data), "invalid event payload");
                            let now = Instant::now();
                            tokens = (tokens + now.duration_since(last_publish).as_secs_f64() * 100.0).min(100.0);
                            last_publish = now;
                            ensure!(tokens >= 1.0, "publication rate limit exceeded");
                            tokens -= 1.0;
                            if approval.approved_scopes.contains(&spec.scope) {
                                let _ = session.events.send(Event { topic, data });
                            }
                        }
                        Worker::Pong { session_id, id: request } => {
                            ensure!(session_id == id && pong.as_ref().is_some_and(|(expected, deadline)|
                                expected == &request && Instant::now() < *deadline), "unexpected pong");
                            pong = None;
                        }
                        Worker::Fatal { code } => {
                            tracing::debug!(?code, "worker sent fatal frame");
                            return Ok(());
                        }
                        _ => anyhow::bail!("unexpected message in active session"),
                    }
                }
                _ = tick.tick() => {
                    let now = Instant::now();
                    let expired: Vec<_> = pending.iter().filter(|(_,call)|
                        now >= call.deadline || call.reply.is_closed()).map(|(key,_)| key.clone()).collect();
                    for key in expired {
                        if let Some(call) = pending.remove(&key) {
                            let _ = call.reply.send(Outcome::Error(504));
                        }
                        outbound.try_send(json!({"type":"cancel","sessionId":id,"id":key})).context("cancel queue overflow")?;
                    }
                    ensure!(pong.as_ref().is_none_or(|(_,deadline)| now < *deadline), "pong timeout");
                    if now >= next_ping && pong.is_none() {
                        let ping = Uuid::new_v4().to_string();
                        outbound.try_send(json!({"type":"ping","sessionId":id,"id":ping})).context("ping queue overflow")?;
                        pong = Some((ping, now + wire::DEADLINE));
                        next_ping = now + Duration::from_secs(10);
                    }
                }
            }
        }
    };
    tokio::select! {
        result = read => result,
        result = write => result,
        result = dispatch => result,
    }
}
