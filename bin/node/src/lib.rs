pub mod config;
mod heartbeat;
mod signals;

use config::NodeConfig;
use heartbeat::{send_beat, HeartbeatHandle};

use dashmap::DashMap;
use sp1_cluster_artifact::ArtifactClient;
use sp1_cluster_common::proto::{
    self, server_message, CloseRequest, CompleteTaskRequest, FailTaskRequest, TaskData, WorkerType,
};
use sp1_cluster_worker::client::WorkerServiceClient;
use sp1_cluster_worker::config::cluster_worker_config;
use sp1_cluster_worker::metrics::WorkerMetrics;
use sp1_cluster_worker::SP1ClusterWorker;
use sp1_prover::build::{groth16_circuit_artifacts_dir, plonk_circuit_artifacts_dir};
use sp1_prover::worker::{TaskMetadata, WorkerClient};
use sp1_prover::SP1ProverComponents;
use sp1_sdk::install::try_install_circuit_artifacts;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use sysinfo::{MemoryRefreshKind, RefreshKind, System};
use tokio::task::{AbortHandle, JoinError, JoinHandle};
use tokio_util::sync::CancellationToken;

pub async fn run(
    node_config: NodeConfig,
    artifact_client: impl ArtifactClient,
    token: CancellationToken,
    metrics: Option<Arc<WorkerMetrics>>,
) -> eyre::Result<()> {
    // Processes that embed the node skip its main, so the setup happens here.
    signals::run_signal_handlers_on_alt_stack()?;

    if let Some(metrics) = metrics.clone() {
        tokio::spawn(gather_memory_metrics(metrics, token.clone()));
    }

    // The wrap tasks (`Groth16Wrap` / `PlonkWrap`) are CPU tasks, so any worker
    // that is not GPU-only can be handed one. A GPU-only worker never is, which
    // is why the download has always been skipped for it.
    if serves_wrap_tasks(node_config.worker_type) {
        download_artifacts_for_cpu_workers().await?;
        verify_wrap_artifacts()?;
    }

    // Connect to server only after artifacts are ready.
    let worker_client = WorkerServiceClient::new(
        node_config.coordinator_rpc.clone(),
        node_config.worker_id.clone(),
        node_config.worker_type,
        node_config.location.clone(),
        node_config.cluster_access_token.clone(),
    )
    .await?;

    match node_config.worker_type {
        #[cfg(not(feature = "gpu"))]
        WorkerType::Gpu => panic!("The \"gpu\" feature must be enabled to use WorkerType::Gpu"),
        #[cfg(not(feature = "gpu"))]
        WorkerType::All => panic!("The \"gpu\" feature must be enabled to use WorkerType::All"),
        #[cfg(feature = "gpu")]
        WorkerType::Gpu | WorkerType::All => {
            run_gpu_worker(node_config, token, metrics, artifact_client, worker_client).await?
        }
        _ => run_cpu_worker(node_config, token, metrics, artifact_client, worker_client).await?,
    }
    Ok(())
}

async fn download_artifacts_for_cpu_workers() -> eyre::Result<()> {
    let start_time = std::time::Instant::now();
    tracing::info!("Downloading circuit artifacts before connecting to server");

    tokio::try_join!(install_artifacts("groth16"), install_artifacts("plonk"))?;

    let elapsed = start_time.elapsed();
    tracing::info!(
        "Circuit artifacts ready after {:.1} seconds",
        elapsed.as_secs_f64()
    );

    Ok(())
}

// Flattens the spawned task's own result so `try_join!` fails on the first
// install error instead of waiting for the other download.
async fn install_artifacts(kind: &'static str) -> eyre::Result<()> {
    tracing::info!("Downloading {kind} artifacts");
    let result = tokio::task::spawn(try_install_circuit_artifacts(kind)).await?;
    if let Err(e) = &result {
        tracing::error!("failed to install {kind} circuit artifacts: {e:#}");
    }
    result
        .map(|_| ())
        .map_err(|e| eyre::eyre!("failed to install {kind} circuit artifacts: {e:#}"))
}

/// Whether this worker can be handed a `Groth16Wrap` or `PlonkWrap` task.
///
/// Both map to `WorkerType::Cpu` (`WorkerType::from_task_type`), and the
/// coordinator only offers a task to a worker whose type matches or is `All`.
/// A GPU-only worker is therefore never assigned a wrap, which is why it has
/// no use for the wrap artifacts. `WorkerType::None` is excluded too: the
/// coordinator assigns it no tasks at all, so it has no reason to pull the
/// artifacts down.
fn serves_wrap_tasks(worker_type: WorkerType) -> bool {
    matches!(worker_type, WorkerType::Cpu | WorkerType::All)
}

/// The files the gnark FFI opens by exact name inside the artifact directory.
///
/// Taken from `sp1-recursion-gnark-ffi`'s Go side (`go/sp1/prove_groth16.go`,
/// `go/sp1/prove_plonk.go`), which opens each with `os.Open` and `panic`s when
/// one is absent. `sp1-prover`'s `get_groth16_vkey_hash` reads `groth16_vk.bin`
/// too. A Go panic is not catchable from Rust — it aborts the process — so a
/// node that reaches the wrap without these dies mid-task and loses every task
/// it holds, including other proofs' work.
const GROTH16_ARTIFACT_FILES: &[&str] = &[
    "constraints.json",
    "groth16_circuit.bin",
    "groth16_pk.bin",
    "groth16_vk.bin",
];

const PLONK_ARTIFACT_FILES: &[&str] = &[
    "constraints.json",
    "plonk_circuit.bin",
    "plonk_pk.bin",
    "plonk_vk.bin",
];

/// The entries of `required` that are absent from `dir`.
///
/// The install's `.complete` marker is deliberately not consulted: it records
/// that *an* extraction finished, not that these files are present. A cache
/// baked into an image, or a hand-populated `SP1_*_CIRCUIT_PATH`, can carry a
/// complete-looking directory without them.
fn missing_artifact_files(dir: &Path, required: &[&str]) -> Vec<String> {
    required
        .iter()
        .filter(|name| !dir.join(name).is_file())
        .map(|name| (*name).to_string())
        .collect()
}

/// Fails fast, before the worker connects, when the wrap artifacts are unusable.
///
/// Without this the failure surfaces later and much worse: gnark panics inside
/// whichever node happens to draw the first wrap, taking that node's process
/// down with it. Naming the missing files and the directory here turns a
/// mid-proof crash into a startup error the operator can act on.
fn verify_wrap_artifacts() -> eyre::Result<()> {
    // `sp1_prover` resolves these through `anyhow`; normalise to `eyre` here so
    // this crate doesn't need `anyhow` as a direct dependency.
    let systems: [(&str, &str, eyre::Result<PathBuf>, &[&str]); 2] = [
        (
            "groth16",
            "SP1_GROTH16_CIRCUIT_PATH",
            groth16_circuit_artifacts_dir().map_err(|e| eyre::eyre!("{e}")),
            GROTH16_ARTIFACT_FILES,
        ),
        (
            "plonk",
            "SP1_PLONK_CIRCUIT_PATH",
            plonk_circuit_artifacts_dir().map_err(|e| eyre::eyre!("{e}")),
            PLONK_ARTIFACT_FILES,
        ),
    ];

    for (system, env_var, dir, required) in systems {
        let dir = dir?;
        let missing = missing_artifact_files(&dir, required);
        if !missing.is_empty() {
            eyre::bail!(
                "{system} wrap artifacts are incomplete at {} (missing: {}). The wrap step \
                 passes this directory straight to gnark, which aborts the node process when a \
                 file is missing. Delete the directory and restart to re-download, or set \
                 {env_var} to a complete artifact set.",
                dir.display(),
                missing.join(", "),
            );
        }
    }

    Ok(())
}

async fn gather_memory_metrics(metrics: Arc<WorkerMetrics>, token: CancellationToken) {
    loop {
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(60)) => {
                let memory = System::new_with_specifics(
                    RefreshKind::nothing().with_memory(MemoryRefreshKind::everything()),
                );
                let used_memory = memory.used_memory();
                let total_memory = memory.total_memory();
                metrics.memory_usage_bytes.set(used_memory as f64);
                metrics
                    .memory_usage_percent
                    .set(used_memory as f64 / total_memory as f64 * 100.0);
            },
            _ = token.cancelled() => {
                break
            }
        }
    }
}

pub async fn run_cpu_worker(
    node_config: NodeConfig,
    token: CancellationToken,
    metrics: Option<Arc<WorkerMetrics>>,
    artifact_client: impl ArtifactClient,
    worker_client: WorkerServiceClient,
) -> eyre::Result<()> {
    run_worker_inner(
        node_config,
        token,
        worker_client.clone(),
        Arc::new(SP1ClusterWorker::new(
            Arc::new(
                sp1_prover::worker::cpu_worker_builder()
                    .with_config(|conf| *conf = cluster_worker_config())
                    .with_artifact_client(artifact_client)
                    .with_worker_client(worker_client)
                    .build()
                    .await
                    .map_err(|e| eyre::eyre!("failed to build cpu worker: {e}"))?,
            ),
            metrics,
        )),
    )
    .await
}

#[cfg(feature = "gpu")]
pub async fn run_gpu_worker(
    node_config: NodeConfig,
    token: CancellationToken,
    metrics: Option<Arc<WorkerMetrics>>,
    artifact_client: impl ArtifactClient,
    worker_client: WorkerServiceClient,
) -> eyre::Result<()> {
    if let Some(metrics) = metrics.clone() {
        metrics.num_gpu_workers.set(1.0);
    }
    sp1_gpu_cudart::spawn(move |t| async move {
        run_worker_inner(
            node_config,
            token,
            worker_client.clone(),
            Arc::new(SP1ClusterWorker::new(
                Arc::new(
                    sp1_gpu_prover::cuda_worker_builder(t)
                        .await
                        .with_config(|conf| *conf = cluster_worker_config())
                        .with_artifact_client(artifact_client)
                        .with_worker_client(worker_client)
                        .build()
                        .await
                        .map_err(|e| eyre::eyre!("failed to build gpu worker: {e}"))?,
                ),
                metrics,
            )),
        )
        .await
    })
    .await
    .unwrap()
}

pub(crate) struct ActiveTask {
    pub data: TaskData,
    pub started_at: Instant,
    pub work: AbortHandle,
    /// Outlives cancellation of `work`, so a task that finished can still report it.
    pub reporter: JoinHandle<()>,
    /// Stamped by the sweep's abort; tells the reporter to fail the task, and
    /// anchors the escalation grace so a late sweep can't shorten it.
    pub aborted_at: Arc<OnceLock<Instant>>,
}

/// Drops the task's entry unless a redelivery already replaced it. A cancelled task
/// reuses its key, so the successor's entry must keep its heartbeat and timeout.
fn drop_if_current(
    tasks: &DashMap<(String, String), ActiveTask>,
    key: &(String, String),
    work_id: tokio::task::Id,
) -> Option<((String, String), ActiveTask)> {
    tasks.remove_if(key, |_, active| active.work.id() == work_id)
}

/// What the reporter owes the coordinator once a task's work future resolves.
pub(crate) enum Report {
    Complete(TaskMetadata),
    Fail {
        retryable: bool,
    },
    /// The work was aborted before it finished, so its fate is decided elsewhere.
    /// Anything said here would race that decision.
    Nothing,
}

pub(crate) fn report_for(
    key: &(String, String),
    result: Result<(proto::TaskStatus, Option<TaskMetadata>), JoinError>,
    timed_out: bool,
) -> Report {
    match result {
        Ok((proto::TaskStatus::Succeeded, Some(metadata))) => Report::Complete(metadata),
        // Success with no metadata means an execution error, which already unclaimed the
        // proof. There is no proof to report complete.
        Ok((proto::TaskStatus::Succeeded, None)) => Report::Fail { retryable: false },
        Ok((status, _)) => Report::Fail {
            retryable: status == proto::TaskStatus::FailedRetryable,
        },
        // Only reached when the work truly died: a finish that beat the abort
        // takes the arms above, so the flag never overrides a real result.
        Err(e) if e.is_cancelled() && timed_out => {
            tracing::error!("Task {:?} timed out and was aborted", key);
            Report::Fail { retryable: true }
        }
        Err(e) if e.is_cancelled() => {
            tracing::info!("Task {:?} cancelled before completing", key);
            Report::Nothing
        }
        Err(e) => {
            tracing::error!("Task {:?} panicked: {:?}", key, e);
            Report::Fail { retryable: false }
        }
    }
}

enum TimeoutAction {
    /// Running normally, or finished and mid-report — failing the latter would
    /// race its own completion; the reporter drops the entry once it lands.
    Leave,
    /// Flag and abort; the reporter turns the abort into a failure report.
    Abort,
    /// The work ignored its abort — it never reached a yield point — so the
    /// reporter is stuck on it and the sweep must report the failure itself.
    /// The reporter's eventual duplicate is rejected by the coordinator.
    Report,
}

fn timeout_action(active: &ActiveTask, timeout: Duration, grace: Duration) -> TimeoutAction {
    if active.work.is_finished() || active.started_at.elapsed() <= timeout {
        return TimeoutAction::Leave;
    }
    match active.aborted_at.get() {
        Some(aborted_at) if aborted_at.elapsed() > grace => TimeoutAction::Report,
        _ => TimeoutAction::Abort,
    }
}

/// Two watchdog ticks: enough for an abort to land at the work's next yield
/// point, short enough that a truly wedged proof requeues promptly.
const ABORT_GRACE: Duration = Duration::from_secs(10);

/// Reports wedged tasks off the main loop: the RPCs retry for minutes, and
/// heartbeats would keep a frozen loop looking alive. Every batch awaits the
/// shared close before failing, so a freed slot can't win a retry back while
/// the wedged work still burns; tracked in `reporters_in_flight` so the drain
/// waits.
fn spawn_wedged_report(
    worker_client: &WorkerServiceClient,
    reporters_in_flight: &Arc<AtomicUsize>,
    close_acked: &Arc<tokio::sync::OnceCell<()>>,
    worker_id: &str,
    wedged: Vec<(String, String)>,
) {
    reporters_in_flight.fetch_add(1, Ordering::SeqCst);
    let in_flight = reporters_in_flight.clone();
    let worker_client = worker_client.clone();
    let close_acked = close_acked.clone();
    let worker_id = worker_id.to_string();
    tokio::spawn(async move {
        let _tracked = sp1_cluster_worker::utils::DeferGuard::new(in_flight, |c| {
            c.fetch_sub(1, Ordering::SeqCst);
        });
        let acked = close_acked
            .get_or_try_init(|| async {
                worker_client
                    .close(CloseRequest {
                        worker_id: worker_id.clone(),
                    })
                    .await
            })
            .await;
        if let Err(e) = acked {
            // Report anyway: a stalled proof outranks a bounced assignment.
            tracing::error!(
                "Failed to close worker before failing wedged tasks: {:?}",
                e
            );
        }
        for (proof_id, task_id) in wedged {
            if let Err(e) = worker_client
                .fail_task(FailTaskRequest {
                    worker_id: worker_id.clone(),
                    proof_id,
                    task_id,
                    retryable: true,
                })
                .await
            {
                tracing::error!("Failed to update task status: {:?}", e);
            }
        }
    });
}

async fn run_worker_inner(
    node_config: NodeConfig,
    token: CancellationToken,
    worker_client: WorkerServiceClient,
    worker: Arc<SP1ClusterWorker<impl WorkerClient, impl ArtifactClient, impl SP1ProverComponents>>,
) -> eyre::Result<()> {
    let tasks: Arc<DashMap<(String, String), ActiveTask>> = Arc::new(DashMap::new());
    // A cancelled task is dropped from `tasks` immediately so a redelivery under the same
    // key is accepted, but its reporter may still be mid-RPC. Draining on `tasks` alone
    // would exit under it and lose the completion.
    let reporters_in_flight = Arc::new(AtomicUsize::new(0));
    // Set once the coordinator acknowledged our close. Wedged batches await it
    // before fail_task, so a requeued task can't be assigned back here.
    let close_acked: Arc<tokio::sync::OnceCell<()>> = Arc::new(tokio::sync::OnceCell::new());

    // Beats stop when this future ends (return or harness kill).
    let heartbeat = HeartbeatHandle::spawn(node_config.clone(), tasks.clone(), token.clone())?;

    let main_handle = tokio::spawn({
        let beats = heartbeat.clock();
        // `open()` is single-attempt; retry here so a worker booting before
        // the coordinator is reachable waits instead of crash-looping.
        let mut channel = loop {
            match worker_client.open().await {
                Ok(channel) => break channel,
                Err(e) => {
                    tracing::warn!("Failed to open coordinator channel, retrying: {}", e);
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        };
        let tasks = tasks.clone();
        let token = token.clone();
        async move {
            let mut last_heartbeat = Instant::now();
            // A reconnect can "succeed" yet carry no message, and the dedicated
            // thread keeps beating, so the coordinator would hold this worker
            // forever. Exiting stops the beats and lets it requeue. Progress is
            // an inbound message or a failed connect — an unreachable
            // coordinator is an outage, not a wedge, so keep retrying.
            //
            // Prompts come every 5s and 10s of quiet forces a reconnect, so 45s
            // is about four reconnects that each carried nothing: no longer a
            // slow coordinator. Adding the coordinator's 30s eviction, a wedged
            // worker's tasks are back in the queue in ~75s.
            let mut last_progress = Instant::now();
            const MAX_CHANNEL_SILENCE: Duration = Duration::from_secs(45);
            const WATCHDOG_PERIOD: Duration = Duration::from_secs(5);
            // Three periods. Long enough that normal scheduling jitter never
            // trips it, short enough to catch the stalls that do.
            const STALLED_TICK_GAP: Duration = Duration::from_secs(15);
            let mut watchdog_ticker = tokio::time::interval(WATCHDOG_PERIOD);
            watchdog_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut last_tick = Instant::now();
            let mut closed = false;
            let mut drain_started_at: Option<Instant> = None;
            let mut last_drain_log_count: Option<usize> = None;
            let tasks = tasks.clone();
            loop {
                tokio::select! {
                    // Biased so a loop waking from a long stall drains buffered
                    // messages before any watchdog reads their timestamps and
                    // misreads the stall as a dead channel. Load-bearing: with
                    // random polling, a woken loop can reconnect on stale
                    // `last_heartbeat` and discard messages it has not read.
                    //
                    // Accepted cost: while the channel is closed, `recv` is
                    // ready instantly with `None` every iteration, so the
                    // watchdog arm starves for the length of a coordinator
                    // outage. Benign — everything it checks either reports to
                    // the unreachable coordinator or tolerates a bounded delay,
                    // and the stall guard skips one silence check at recovery.
                    biased;
                    msg = channel.recv() => {
                        match msg {
                            Some(server_msg) => {
                                last_progress = Instant::now();
                                match server_msg.message {
                                Some(server_message::Message::NewTask(task)) => {
                                    let data = task.data().unwrap();
                                    tracing::info!("Received task: {}", task.task_id);
                                    if closed {
                                        tracing::warn!("Worker is closed, ignoring task {}", task.task_id);
                                        continue;
                                    }
                                    if tasks.contains_key(&(data.proof_id.clone(), task.task_id.clone())) {
                                        tracing::info!("Already working on task {}", task.task_id);
                                        continue;
                                    }

                                    let task_type = data.task_type();
                                    let proof_id = data.proof_id.clone();
                                    let key = (proof_id, task.task_id.clone());
                                    let work = tokio::spawn({
                                        let worker = worker.clone();
                                        let task = task.clone();
                                        async move { worker.run_task(&task).await }
                                    });
                                    let work_abort = work.abort_handle();
                                    let aborted_at = Arc::new(OnceLock::new());
                                    reporters_in_flight.fetch_add(1, Ordering::SeqCst);
                                    let reporter = tokio::spawn({
                                        let in_flight = reporters_in_flight.clone();
                                        let aborted_at = aborted_at.clone();
                                        let task = task.clone();
                                        let data = data.clone();
                                        let worker_client = worker_client.clone();
                                        let key = key.clone();
                                        let worker_id = node_config.worker_id.clone();
                                        let tasks = tasks.clone();
                                        async move {
                                            let _tracked = sp1_cluster_worker::utils::DeferGuard::new(
                                                in_flight,
                                                |c| {
                                                    c.fetch_sub(1, Ordering::SeqCst);
                                                },
                                            );
                                            let work_id = work.id();
                                            let result = work.await;
                                            let timed_out = aborted_at.get().is_some();
                                            match report_for(&key, result, timed_out) {
                                                Report::Complete(metadata) => {
                                                    let metadata_string = serde_json::to_string(&metadata).unwrap();
                                                    if let Err(e) = worker_client.complete_task(CompleteTaskRequest {
                                                        worker_id,
                                                        proof_id: data.proof_id.clone(),
                                                        task_id: task.task_id.clone(),
                                                        metadata: metadata_string,
                                                    }).await {
                                                        tracing::error!("Failed to complete task: {:?}", e);
                                                    }
                                                }
                                                Report::Fail { retryable } => {
                                                    if let Err(e) = worker_client.fail_task(FailTaskRequest {
                                                        worker_id,
                                                        proof_id: data.proof_id.clone(),
                                                        task_id: task.task_id.clone(),
                                                        retryable,
                                                    }).await {
                                                        tracing::error!("Failed to fail task: {:?}", e);
                                                    }
                                                }
                                                Report::Nothing => return,
                                            }
                                            let removed = drop_if_current(&tasks, &key, work_id);
                                            tracing::info!(
                                                "Completed task {:?} {:?} after {:?}",
                                                task_type,
                                                key,
                                                removed.map(|r| r.1.started_at.elapsed())
                                            );
                                        }
                                    });
                                    tasks.insert(key, ActiveTask {
                                        data: task.data.unwrap().clone(),
                                        started_at: Instant::now(),
                                        work: work_abort,
                                        reporter,
                                        aborted_at,
                                    });
                                }
                                Some(server_message::Message::CancelTask(task)) => {
                                    if let Some(entry) =
                                        tasks.get(&(task.proof_id.clone(), task.task_id.clone()))
                                    {
                                        tracing::info!("Aborting task {} {}", task.proof_id, task.task_id);
                                        entry.value().work.abort();
                                        drop(entry);
                                        tasks.remove(&(task.proof_id, task.task_id.clone()));
                                    }
                                }
                                Some(server_message::Message::ServerHeartbeat(_)) => {
                                    // A prompt proves the delivery stream works; liveness
                                    // replies are the dedicated heartbeat thread's job.
                                    last_heartbeat = Instant::now();
                                    // The thread has its own connection, which can fail
                                    // while this stream is fine, and a worker that stops
                                    // beating is evicted no matter how alive it is.
                                    if beats.is_stale() {
                                        tracing::debug!("dedicated beats stale; beating on the delivery stream");
                                        send_beat(&worker_client, &tasks).await;
                                    }
                                }
                                None => {}
                                }
                            }
                            None => {
                                tracing::error!("Server closed connection");
                                // Try to reconnect with exponential backoff
                                match worker_client.open().await
                                {
                                    Ok(new_channel) => {
                                        channel = new_channel;
                                        last_heartbeat = Instant::now(); // Reset heartbeat timer
                                    }
                                    Err(e) => {
                                        tracing::error!("Failed to reconnect: {}", e);
                                        last_progress = Instant::now();
                                        tokio::time::sleep(Duration::from_secs(1)).await;
                                        continue;
                                    }
                                }
                            }
                        }
                    }
                    _ = watchdog_ticker.tick() => {
                        // A tick this late means the runtime just woke from a stall,
                        // so inbound messages may still be sitting in the receive
                        // pump and `last_progress` reads staler than the channel
                        // really is. Skip the silence check until ticks recover.
                        let tick_gap = last_tick.elapsed();
                        let woke_from_stall = tick_gap > STALLED_TICK_GAP;
                        if woke_from_stall {
                            // Logged because it disables the silence check, and a
                            // worker stalling every tick keeps it disabled.
                            tracing::warn!(
                                "watchdog tick {tick_gap:?} late; skipping channel silence check"
                            );
                        }
                        last_tick = Instant::now();
                        // If the worker is closed and there's no tasks, break out of the loop.
                        if closed && tasks.is_empty() && reporters_in_flight.load(Ordering::SeqCst) == 0 {
                            tracing::info!("Worker is closed and has no tasks, breaking out of loop");
                            break;
                        }
                        if let Some(started) = drain_started_at {
                            let elapsed = started.elapsed();
                            // Every undelivered outcome has exactly one live reporter;
                            // map entries are a subset (a cancelled task leaves the map
                            // while its reporter lives on), so adding them would count
                            // running tasks twice.
                            let in_flight = reporters_in_flight.load(Ordering::SeqCst);
                            if elapsed > node_config.drain_timeout {
                                let stuck: Vec<_> = tasks.iter().map(|e| e.key().clone()).collect();
                                tracing::warn!(
                                    ?stuck,
                                    "Drain timeout ({:?}) exceeded with {} task(s) still running; forcing exit",
                                    node_config.drain_timeout,
                                    in_flight,
                                );
                                break;
                            }
                            // Log only on count change to avoid spamming every tick.
                            if last_drain_log_count != Some(in_flight) {
                                tracing::info!(
                                    "Draining: {} task(s) in flight, {:?} elapsed",
                                    in_flight,
                                    elapsed
                                );
                                last_drain_log_count = Some(in_flight);
                            }
                        }
                        // Draining has its own timeout (drain_timeout); don't preempt it.
                        if !closed && !woke_from_stall && last_progress.elapsed() > MAX_CHANNEL_SILENCE {
                            tracing::error!(
                                "No message from coordinator for {:?} despite successful reconnects; exiting for a clean restart",
                                last_progress.elapsed()
                            );
                            // Best-effort trace flush; exit(1) would skip the post-loop shutdown.
                            let _ = tokio::time::timeout(
                                Duration::from_secs(5),
                                tokio::task::spawn_blocking(opentelemetry::global::shutdown_tracer_provider),
                            )
                            .await;
                            std::process::exit(1);
                        }
                        if last_heartbeat.elapsed() > Duration::from_secs(10) {
                            tracing::error!("Heartbeat timed out, reconnecting...");
                            match worker_client.open().await {
                                Ok(new_channel) => {
                                    channel = new_channel;
                                    last_heartbeat = Instant::now(); // Reset heartbeat timer
                                }
                                Err(e) => {
                                    tracing::error!("Failed to reconnect: {}", e);
                                    last_progress = Instant::now();
                                    tokio::time::sleep(Duration::from_secs(1)).await;
                                    continue;
                                }
                            }
                        }
                        // Handle panicked tasks
                        let mut panicked_tasks = HashSet::new();
                        let mut timed_out_tasks = HashSet::new();
                        let mut wedged_tasks = HashSet::new();
                        for entry in tasks.iter_mut() {
                            if entry.value().reporter.is_finished() {
                                panicked_tasks.insert(entry.key().clone());
                            } else {
                                match timeout_action(entry.value(), node_config.task_timeout, ABORT_GRACE) {
                                    TimeoutAction::Leave => {}
                                    TimeoutAction::Abort => {
                                        timed_out_tasks.insert(entry.key().clone());
                                    }
                                    TimeoutAction::Report => {
                                        wedged_tasks.insert(entry.key().clone());
                                    }
                                }
                            }
                        }
                        for task_id in panicked_tasks {
                            let Some((_, task)) = tasks.remove(&task_id) else {
                                tracing::warn!("Task {:?} was panicked but is not in tasks anymore", task_id);
                                continue;
                            };
                            if let Err(e) = task.reporter.await {
                                tracing::error!("Task {:?} panicked: {:?}", task_id, e);
                                if let Err(e) = worker_client.fail_task(FailTaskRequest {
                                    worker_id: node_config.worker_id.clone(),
                                    proof_id: task_id.0,
                                    task_id: task_id.1,
                                    retryable: false,
                                }).await {
                                    tracing::error!("Failed to update task status: {:?}", e);
                                }
                            } else {
                                tracing::warn!("Task completed without removing from tasks map? {:?}", task_id);
                            }
                        }
                        for task_id in timed_out_tasks {
                            let Some(entry) = tasks.get(&task_id) else {
                                tracing::warn!("Task {:?} timed out but is not in tasks anymore", task_id);
                                continue;
                            };
                            tracing::error!("Task {:?} timed out after {:?}", task_id, node_config.task_timeout);
                            // Reporting here would race a completion from work that
                            // finished after the check. The reporter owns the report,
                            // and drops the entry once it lands.
                            let _ = entry.value().aborted_at.set(Instant::now());
                            entry.value().work.abort();
                        }
                        let mut wedged_reports = Vec::new();
                        for task_id in wedged_tasks {
                            let Some((_, task)) = tasks.remove(&task_id) else {
                                continue;
                            };
                            tracing::error!(
                                "Task {:?} ignored its abort for {:?}; reporting failure directly",
                                task_id,
                                ABORT_GRACE,
                            );
                            task.work.abort();
                            wedged_reports.push(task_id);
                        }
                        if !wedged_reports.is_empty() {
                            // Draining ends in a restart — the only thing that
                            // frees wedged work.
                            closed = true;
                            drain_started_at.get_or_insert_with(Instant::now);
                            spawn_wedged_report(
                                &worker_client,
                                &reporters_in_flight,
                                &close_acked,
                                &node_config.worker_id,
                                wedged_reports,
                            );
                        }
                    }
                    _ = token.cancelled(), if !closed => {
                        closed = true;
                        drain_started_at = Some(Instant::now());
                        if let Err(e) = worker_client.close(CloseRequest {
                            worker_id: node_config.worker_id.clone(),
                        }).await {
                            tracing::error!("Failed to close worker: {:?}", e);
                        } else {
                            let _ = close_acked.set(());
                        }
                        if tasks.is_empty() && reporters_in_flight.load(Ordering::SeqCst) == 0 {
                            tracing::info!("No in-flight tasks; shutting down immediately");
                            break;
                        } else {
                            tracing::info!(
                                "Shutdown signal received; draining {} in-flight task(s)",
                                tasks.len()
                            );
                        }
                    }
                }
            }
        }
    });

    // Abort the spawned worker loop if this future is dropped (abrupt cancellation, or a
    // harness killing the node component): a detached loop would otherwise keep streaming
    // and answering heartbeats forever, so the coordinator never notices the worker died.
    let _abort_guard =
        sp1_cluster_worker::utils::DeferGuard::new(main_handle.abort_handle(), |h| h.abort());

    tracing::info!("Waiting for main loop...");

    main_handle.await?;

    tracing::info!("Main loop complete");

    // Try to shutdown with timeout
    tokio::select! {
        res = tokio::task::spawn_blocking(opentelemetry::global::shutdown_tracer_provider) => {
            if let Err(e) = res {
                tracing::error!("shutdown_tracer_provider error: {:?}", e);
            }
        },
        _ = tokio::time::sleep(Duration::from_secs(5)) => {
            println!("failed to shutdown_tracer_provider");
        },
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> (String, String) {
        ("p1".to_string(), "t1".to_string())
    }

    async fn join_result(
        f: impl std::future::Future<Output = (proto::TaskStatus, Option<TaskMetadata>)> + Send + 'static,
    ) -> Result<(proto::TaskStatus, Option<TaskMetadata>), JoinError> {
        tokio::spawn(f).await
    }

    fn active_task(work: JoinHandle<(proto::TaskStatus, Option<TaskMetadata>)>) -> ActiveTask {
        ActiveTask {
            data: TaskData::default(),
            started_at: Instant::now(),
            work: work.abort_handle(),
            reporter: tokio::spawn(std::future::ready(())),
            aborted_at: Arc::new(OnceLock::new()),
        }
    }

    #[tokio::test]
    async fn success_is_reported() {
        let result = join_result(async {
            (
                proto::TaskStatus::Succeeded,
                Some(TaskMetadata { gpu_ms: Some(7) }),
            )
        })
        .await;

        match report_for(&key(), result, false) {
            Report::Complete(metadata) => assert_eq!(metadata.gpu_ms, Some(7)),
            _ => panic!("a succeeded task must be reported complete"),
        }
    }

    #[tokio::test]
    async fn failure_carries_its_retryability() {
        let retryable = join_result(async { (proto::TaskStatus::FailedRetryable, None) }).await;
        let fatal = join_result(async { (proto::TaskStatus::FailedFatal, None) }).await;

        assert!(matches!(
            report_for(&key(), retryable, false),
            Report::Fail { retryable: true }
        ));
        assert!(matches!(
            report_for(&key(), fatal, false),
            Report::Fail { retryable: false }
        ));
    }

    #[tokio::test]
    async fn cancellation_reports_nothing() {
        let work = tokio::spawn(std::future::pending::<(
            proto::TaskStatus,
            Option<TaskMetadata>,
        )>());
        work.abort();

        assert!(matches!(
            report_for(&key(), work.await, false),
            Report::Nothing
        ));
    }

    #[tokio::test]
    async fn timeout_abort_fails_the_task_retryably() {
        let work = tokio::spawn(std::future::pending::<(
            proto::TaskStatus,
            Option<TaskMetadata>,
        )>());
        work.abort();

        assert!(matches!(
            report_for(&key(), work.await, true),
            Report::Fail { retryable: true }
        ));
    }

    /// Work can finish between the sweep's check and its abort; the flag must
    /// not turn that success into a failure.
    #[tokio::test]
    async fn a_timeout_that_lost_the_race_to_finished_work_reports_success() {
        let result = join_result(async {
            (
                proto::TaskStatus::Succeeded,
                Some(TaskMetadata { gpu_ms: Some(7) }),
            )
        })
        .await;

        assert!(matches!(
            report_for(&key(), result, true),
            Report::Complete(_)
        ));
    }

    #[tokio::test]
    async fn success_without_metadata_fails_fatally() {
        let result = join_result(async { (proto::TaskStatus::Succeeded, None) }).await;

        assert!(matches!(
            report_for(&key(), result, false),
            Report::Fail { retryable: false }
        ));
    }

    #[tokio::test]
    async fn panic_fails_the_task_fatally() {
        let result = join_result(async { panic!("boom") }).await;

        assert!(matches!(
            report_for(&key(), result, false),
            Report::Fail { retryable: false }
        ));
    }

    #[tokio::test]
    async fn finished_work_mid_report_is_left_alone() {
        let work = tokio::spawn(std::future::ready((proto::TaskStatus::Succeeded, None)));
        let task = active_task(work);
        while !task.work.is_finished() {
            tokio::task::yield_now().await;
        }

        assert!(
            matches!(
                timeout_action(&task, Duration::ZERO, Duration::ZERO),
                TimeoutAction::Leave
            ),
            "failing a finished task races its own completion report"
        );
    }

    #[tokio::test]
    async fn stuck_work_is_aborted_only_past_the_timeout() {
        let work = tokio::spawn(std::future::pending::<(
            proto::TaskStatus,
            Option<TaskMetadata>,
        )>());
        let task = active_task(work);
        tokio::time::sleep(Duration::from_millis(2)).await;

        assert!(matches!(
            timeout_action(&task, Duration::ZERO, Duration::from_secs(3600)),
            TimeoutAction::Abort
        ));
        assert!(matches!(
            timeout_action(&task, Duration::from_secs(3600), Duration::ZERO),
            TimeoutAction::Leave
        ));
    }

    /// The sweep can first observe a timeout long after it passed (stalled
    /// runtime); the grace runs from the abort itself, not from the deadline.
    #[tokio::test]
    async fn a_late_abort_still_gets_its_full_grace() {
        let work = tokio::spawn(std::future::pending::<(
            proto::TaskStatus,
            Option<TaskMetadata>,
        )>());
        let mut task = active_task(work);
        task.started_at = Instant::now()
            .checked_sub(Duration::from_secs(100))
            .unwrap();
        task.aborted_at.set(Instant::now()).unwrap();

        assert!(
            matches!(
                timeout_action(&task, Duration::ZERO, Duration::from_secs(10)),
                TimeoutAction::Abort
            ),
            "escalating before the abort's own grace re-opens the dual-report race"
        );
    }

    /// Work that never yields cannot observe its abort; once the grace passes
    /// the sweep must report the failure itself or the proof wedges forever.
    #[tokio::test]
    async fn work_that_ignored_its_abort_is_reported_after_the_grace() {
        let work = tokio::spawn(std::future::pending::<(
            proto::TaskStatus,
            Option<TaskMetadata>,
        )>());
        let task = active_task(work);
        task.aborted_at.set(Instant::now()).unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;

        assert!(matches!(
            timeout_action(&task, Duration::ZERO, Duration::ZERO),
            TimeoutAction::Report
        ));
        // Still inside the grace: keep waiting for the abort to land.
        assert!(matches!(
            timeout_action(&task, Duration::ZERO, Duration::from_secs(3600)),
            TimeoutAction::Abort
        ));
    }

    #[tokio::test]
    async fn a_cancelled_task_keeps_the_drain_waiting_on_its_reporter() {
        let in_flight = Arc::new(AtomicUsize::new(0));
        let tasks: DashMap<(String, String), ActiveTask> = DashMap::new();
        let key = key();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();

        in_flight.fetch_add(1, Ordering::SeqCst);
        let work = tokio::spawn(std::future::ready((
            proto::TaskStatus::Succeeded,
            Some(TaskMetadata { gpu_ms: Some(1) }),
        )));
        let work_abort = work.abort_handle();
        let reporter = tokio::spawn({
            let in_flight = in_flight.clone();
            async move {
                let _tracked = sp1_cluster_worker::utils::DeferGuard::new(in_flight, |c| {
                    c.fetch_sub(1, Ordering::SeqCst);
                });
                let _ = work.await;
                release_rx.await.unwrap();
            }
        });
        tasks.insert(
            key.clone(),
            ActiveTask {
                data: TaskData::default(),
                started_at: Instant::now(),
                work: work_abort,
                reporter,
                aborted_at: Arc::new(OnceLock::new()),
            },
        );

        // The CancelTask arm drops the entry so a redelivery is accepted.
        tasks.remove(&key);

        assert!(tasks.is_empty());
        assert!(
            in_flight.load(Ordering::SeqCst) > 0,
            "drain would exit while the reporter is still delivering"
        );

        release_tx.send(()).unwrap();
        while in_flight.load(Ordering::SeqCst) > 0 {
            tokio::task::yield_now().await;
        }
    }

    /// A stale reporter finishing after its task was cancelled and redelivered must not
    /// evict the successor, which would strand it with no heartbeat and no timeout.
    #[tokio::test]
    async fn a_stale_reporter_leaves_the_successor_entry_alone() {
        let tasks: DashMap<(String, String), ActiveTask> = DashMap::new();
        let key = key();

        let stale_work = tokio::spawn(std::future::pending::<(
            proto::TaskStatus,
            Option<TaskMetadata>,
        )>());
        let stale_id = stale_work.id();
        let successor = tokio::spawn(std::future::pending::<(
            proto::TaskStatus,
            Option<TaskMetadata>,
        )>());
        let successor_id = successor.id();
        tasks.insert(key.clone(), active_task(successor));

        assert!(
            drop_if_current(&tasks, &key, stale_id).is_none(),
            "the stale reporter evicted its successor"
        );
        assert!(tasks.contains_key(&key));

        assert!(
            drop_if_current(&tasks, &key, successor_id).is_some(),
            "the owning reporter must drop its own entry"
        );
        assert!(tasks.is_empty());
        stale_work.abort();
    }

    /// `CancelTask` must abort the work, never the reporter. Otherwise a finished
    /// task goes unreported and the coordinator requeues work that is done.
    #[tokio::test]
    async fn cancelling_after_the_work_finished_still_reports_it() {
        let tasks: DashMap<(String, String), ActiveTask> = DashMap::new();
        let key = key();
        let (reported_tx, reported_rx) = tokio::sync::oneshot::channel();
        let (ran_tx, ran_rx) = tokio::sync::oneshot::channel();

        let work = tokio::spawn(async move {
            ran_tx.send(()).unwrap();
            (
                proto::TaskStatus::Succeeded,
                Some(TaskMetadata { gpu_ms: Some(1) }),
            )
        });
        let work_abort = work.abort_handle();
        let reporter = tokio::spawn({
            let key = key.clone();
            async move {
                let reported = matches!(report_for(&key, work.await, false), Report::Complete(_));
                // Stands in for the complete_task RPC: the reporter must survive an
                // abort while it runs.
                tokio::time::sleep(Duration::from_millis(200)).await;
                reported_tx.send(reported).unwrap();
            }
        });
        tasks.insert(
            key.clone(),
            ActiveTask {
                data: TaskData::default(),
                started_at: Instant::now(),
                work: work_abort,
                reporter,
                aborted_at: Arc::new(OnceLock::new()),
            },
        );

        ran_rx.await.unwrap();
        tokio::task::yield_now().await;

        // The CancelTask arm.
        if let Some(entry) = tasks.get(&key) {
            entry.value().work.abort();
            drop(entry);
            tasks.remove(&key);
        }

        assert_eq!(
            reported_rx.await,
            Ok(true),
            "the completion was swallowed by the cancel"
        );
    }
}

/// The wrap pre-flight. These exercise the file check directly rather than the
/// real `~/.sp1/circuits` tree, so they run on any machine.
#[cfg(test)]
mod artifact_tests {
    use super::*;

    fn touch(dir: &Path, name: &str) {
        std::fs::write(dir.join(name), []).unwrap();
    }

    #[test]
    fn a_complete_artifact_set_reports_nothing_missing() {
        for required in [GROTH16_ARTIFACT_FILES, PLONK_ARTIFACT_FILES] {
            let dir = tempfile::tempdir().unwrap();
            for name in required {
                touch(dir.path(), name);
            }

            assert!(
                missing_artifact_files(dir.path(), required).is_empty(),
                "a fully populated directory must pass the pre-flight"
            );
        }
    }

    #[test]
    fn every_absent_file_is_named() {
        let dir = tempfile::tempdir().unwrap();
        touch(dir.path(), "constraints.json");
        touch(dir.path(), "groth16_pk.bin");

        assert_eq!(
            missing_artifact_files(dir.path(), GROTH16_ARTIFACT_FILES),
            vec!["groth16_circuit.bin", "groth16_vk.bin"]
        );
    }

    /// The state that panics gnark: the install finished, so the marker is
    /// there, but the files it opens are not. The marker must not be trusted.
    #[test]
    fn the_install_marker_does_not_stand_in_for_the_files() {
        let dir = tempfile::tempdir().unwrap();
        touch(dir.path(), ".complete");

        assert_eq!(
            missing_artifact_files(dir.path(), GROTH16_ARTIFACT_FILES).len(),
            GROTH16_ARTIFACT_FILES.len(),
            "a marker-only directory must not pass the pre-flight"
        );
    }

    #[test]
    fn an_absent_version_directory_reports_every_file() {
        let dir = tempfile::tempdir().unwrap();
        let absent_version = dir.path().join("v6.1.0");

        assert_eq!(
            missing_artifact_files(&absent_version, PLONK_ARTIFACT_FILES).len(),
            PLONK_ARTIFACT_FILES.len()
        );
    }

    /// A directory is not a file: gnark opens these, so a directory of the
    /// right name would fail at `os.Open` the same way a missing file does.
    #[test]
    fn a_directory_named_like_an_artifact_does_not_count() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("groth16_circuit.bin")).unwrap();

        assert_eq!(
            missing_artifact_files(dir.path(), &["groth16_circuit.bin"]),
            vec!["groth16_circuit.bin"]
        );
    }

    /// Pins the names to the gnark side. A rename there would otherwise turn
    /// this pre-flight into a check for files nobody opens.
    #[test]
    fn the_checked_names_are_the_ones_gnark_opens() {
        assert!(GROTH16_ARTIFACT_FILES.contains(&"groth16_circuit.bin"));
        assert!(GROTH16_ARTIFACT_FILES.contains(&"groth16_pk.bin"));
        assert!(GROTH16_ARTIFACT_FILES.contains(&"groth16_vk.bin"));
        assert!(PLONK_ARTIFACT_FILES.contains(&"plonk_circuit.bin"));
        assert!(PLONK_ARTIFACT_FILES.contains(&"plonk_pk.bin"));
        assert!(PLONK_ARTIFACT_FILES.contains(&"plonk_vk.bin"));
        // The circuit definitions are read via `CONSTRAINTS_JSON` in both.
        assert!(GROTH16_ARTIFACT_FILES.contains(&"constraints.json"));
        assert!(PLONK_ARTIFACT_FILES.contains(&"constraints.json"));
    }

    /// The download and the check must cover the same worker types, or a worker
    /// that skips the download would also skip the check that catches it.
    #[test]
    fn only_a_gpu_only_worker_skips_the_wrap_preflight() {
        assert!(!serves_wrap_tasks(WorkerType::Gpu));
        assert!(!serves_wrap_tasks(WorkerType::None));
        assert!(serves_wrap_tasks(WorkerType::Cpu));
        assert!(serves_wrap_tasks(WorkerType::All));
    }
}
