pub mod config;
mod heartbeat;
#[cfg(test)]
mod shutdown_tests;
mod signals;

use config::NodeConfig;
use heartbeat::{send_beat, HeartbeatHandle};

use dashmap::DashMap;
use sp1_cluster_artifact::ArtifactClient;
use sp1_cluster_common::proto::{
    self, server_message, CloseRequest, CompleteTaskRequest, FailTaskRequest, TaskData, TaskType,
    WorkerType,
};
use sp1_cluster_common::util::worker_type_from_task_type;
use sp1_cluster_worker::client::WorkerServiceClient;
use sp1_cluster_worker::config::cluster_worker_config;
use sp1_cluster_worker::metrics::WorkerMetrics;
use sp1_cluster_worker::SP1ClusterWorker;
use sp1_prover::worker::{TaskMetadata, WorkerClient};
use sp1_prover::SP1ProverComponents;
use sp1_sdk::install::try_install_circuit_artifacts;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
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

    let wraps_run_on = worker_type_from_task_type(TaskType::PlonkWrap);
    if fetches_circuits_at_startup(
        node_config.worker_type,
        wraps_run_on,
        node_config.prefetch_circuits,
    ) {
        download_circuit_artifacts().await?;
    }

    // Connect to server only after artifacts are ready.
    let connect = WorkerServiceClient::new(
        node_config.coordinator_rpc.clone(),
        node_config.worker_id.clone(),
        node_config.worker_type,
        node_config.location.clone(),
        node_config.cluster_access_token.clone(),
    );
    let Some(client) = token.run_until_cancelled(connect).await else {
        return Ok(());
    };
    let worker_client = client?;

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

// Only Groth16 and PLONK wraps read circuit artifacts. Downloading at startup
// fails the worker rather than a proof. GPU workers skip startup download by
// default because short-lived hosts may never run a wrap.
fn fetches_circuits_at_startup(
    worker_type: WorkerType,
    wraps_run_on: WorkerType,
    prefetch: bool,
) -> bool {
    match worker_type {
        WorkerType::All => true,
        WorkerType::Gpu => prefetch,
        WorkerType::Cpu => wraps_run_on == WorkerType::Cpu,
        _ => false,
    }
}

async fn download_circuit_artifacts() -> eyre::Result<()> {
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

#[derive(Default)]
struct Attempt {
    aborted_at: OnceLock<Instant>,
    watchdog_took_report: AtomicBool,
    cancelled: CancellationToken,
}

pub(crate) struct ActiveTask {
    pub data: TaskData,
    pub started_at: Instant,
    pub work: AbortHandle,
    // Heartbeats must include the task while the watchdog owns the report (`None`).
    pub reporter: Option<JoinHandle<()>>,
    attempt: Arc<Attempt>,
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

fn owned_report(
    tasks: &DashMap<(String, String), ActiveTask>,
    key: &(String, String),
    work_id: tokio::task::Id,
    attempt: &Attempt,
    result: Result<(proto::TaskStatus, Option<TaskMetadata>), JoinError>,
) -> Report {
    let report = report_for(key, result, attempt.aborted_at.get().is_some());
    // A concurrent sweep may still be taking ownership of the report.
    let current = tasks.get(key);
    match report {
        Report::Fail { .. }
            if !current.is_some_and(|t| t.work.id() == work_id && t.reporter.is_some()) =>
        {
            Report::Nothing
        }
        Report::Complete(_) if attempt.watchdog_took_report.load(Ordering::Acquire) => {
            Report::Nothing
        }
        _ => report,
    }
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
    Report,
}

fn timeout_action(active: &ActiveTask, timeout: Duration, grace: Duration) -> TimeoutAction {
    if active.work.is_finished() || active.started_at.elapsed() <= timeout {
        return TimeoutAction::Leave;
    }
    match active.attempt.aborted_at.get() {
        Some(aborted_at) if aborted_at.elapsed() > grace => TimeoutAction::Report,
        _ => TimeoutAction::Abort,
    }
}

/// Two watchdog ticks: enough for an abort to land at the work's next yield
/// point, short enough that a truly wedged proof requeues promptly.
const ABORT_GRACE: Duration = Duration::from_secs(10);

struct PendingFailure {
    key: (String, String),
    work_id: tokio::task::Id,
}

fn sweep_tasks(
    tasks: &DashMap<(String, String), ActiveTask>,
    timeout: Duration,
) -> (Vec<(PendingFailure, JoinHandle<()>)>, Vec<PendingFailure>) {
    let mut panicked = Vec::new();
    let mut wedged = Vec::new();
    for mut entry in tasks.iter_mut() {
        let Some(reporter) = &entry.reporter else {
            continue;
        };
        let finished = reporter.is_finished();
        if !finished {
            match timeout_action(&entry, timeout, ABORT_GRACE) {
                TimeoutAction::Leave => continue,
                TimeoutAction::Abort => {
                    tracing::error!("Task {:?} timed out after {:?}", entry.key(), timeout);
                    entry.attempt.aborted_at.get_or_init(Instant::now);
                    entry.work.abort();
                    continue;
                }
                TimeoutAction::Report => {}
            }
        }
        let failure = PendingFailure {
            key: entry.key().clone(),
            work_id: entry.work.id(),
        };
        entry
            .attempt
            .watchdog_took_report
            .store(true, Ordering::Release);
        let reporter = entry.reporter.take().expect("reporter checked above");
        if finished {
            panicked.push((failure, reporter));
        } else {
            tracing::error!(
                "Task {:?} ignored its abort for {:?}; reporting failure directly",
                failure.key,
                ABORT_GRACE
            );
            reporter.abort();
            entry.work.abort();
            wedged.push(failure);
        }
    }
    (panicked, wedged)
}

async fn report_failures<F: std::future::Future<Output = ()>>(
    tasks: &DashMap<(String, String), ActiveTask>,
    failures: Vec<PendingFailure>,
    mut fail: impl FnMut((String, String)) -> F,
) {
    for failure in failures {
        let Some(cancelled) = tasks.get(&failure.key).and_then(|task| {
            (task.work.id() == failure.work_id && task.reporter.is_none())
                .then(|| task.attempt.cancelled.clone())
        }) else {
            continue;
        };
        cancelled
            .run_until_cancelled(fail(failure.key.clone()))
            .await;
        drop_if_current(tasks, &failure.key, failure.work_id);
    }
}

async fn report_watchdog_failures(
    worker_client: WorkerServiceClient,
    tasks: Arc<DashMap<(String, String), ActiveTask>>,
    failures: Vec<PendingFailure>,
    wait_for_close: Option<CancellationToken>,
) {
    let retryable = wait_for_close.is_some();
    if let Some(closed) = wait_for_close {
        // Don't let the coordinator assign a retry back to the wedged worker.
        closed.cancelled().await;
    }
    report_failures(&tasks, failures, |(proof_id, task_id)| async {
        if let Err(e) = worker_client
            .fail_task(FailTaskRequest {
                worker_id: worker_client.worker_id.clone(),
                proof_id,
                task_id,
                retryable,
            })
            .await
        {
            tracing::error!("Failed to update task status: {:?}", e);
        }
    })
    .await;
}

async fn run_worker_inner(
    node_config: NodeConfig,
    token: CancellationToken,
    worker_client: WorkerServiceClient,
    worker: Arc<SP1ClusterWorker<impl WorkerClient, impl ArtifactClient, impl SP1ProverComponents>>,
) -> eyre::Result<()> {
    let Some(channel) = open_until_cancelled(&worker_client, &token).await else {
        return Ok(());
    };
    run_worker_loop(
        node_config,
        token,
        worker_client,
        channel,
        Arc::new(DashMap::new()),
        move |task| {
            let worker = worker.clone();
            tokio::spawn(async move { worker.run_task(&task).await })
        },
    )
    .await
}

async fn open_until_cancelled(
    client: &WorkerServiceClient,
    token: &CancellationToken,
) -> Option<tokio::sync::mpsc::UnboundedReceiver<proto::ServerMessage>> {
    token
        .run_until_cancelled(async {
            loop {
                match client.open().await {
                    Ok(channel) => return channel,
                    Err(e) => {
                        tracing::warn!("Failed to open coordinator channel, retrying: {e}");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
            }
        })
        .await
}

async fn run_worker_loop(
    node_config: NodeConfig,
    token: CancellationToken,
    worker_client: WorkerServiceClient,
    mut channel: tokio::sync::mpsc::UnboundedReceiver<proto::ServerMessage>,
    tasks: Arc<DashMap<(String, String), ActiveTask>>,
    spawn_work: impl Fn(proto::WorkerTask) -> JoinHandle<(proto::TaskStatus, Option<TaskMetadata>)>
        + Send
        + 'static,
) -> eyre::Result<()> {
    // A cancelled task is dropped from `tasks` immediately so a redelivery under the same
    // key is accepted, but its reporter may still be mid-RPC. Draining on `tasks` alone
    // would exit under it and lose the completion.
    let reporters_in_flight = Arc::new(AtomicUsize::new(0));
    let reporters_drained = Arc::new(tokio::sync::Notify::new());
    // Beats stop when this future ends (return or harness kill).
    let heartbeat = HeartbeatHandle::spawn(node_config.clone(), tasks.clone(), token.clone())?;

    let main_handle = tokio::spawn({
        let beats = heartbeat.clock();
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
            let mut drain_started_at: Option<Instant> = None;
            let mut last_drain_log_count: Option<usize> = None;
            let mut watchdog_reports = tokio::task::JoinSet::new();
            let mut fallback = tokio::task::JoinSet::new();
            let close_done = CancellationToken::new();
            let close = async {
                if let Err(e) = worker_client
                    .close(CloseRequest {
                        worker_id: node_config.worker_id.clone(),
                    })
                    .await
                {
                    tracing::error!("Failed to close worker: {e:?}");
                }
                close_done.cancel();
            };
            tokio::pin!(close);
            let client = &worker_client;
            let open = |delay| async move {
                if delay {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                client.open().await
            };
            let mut reconnect = None;
            loop {
                let closed = drain_started_at.is_some();
                let mut remaining = node_config.drain_timeout;
                if let Some(started) = drain_started_at {
                    reconnect = None;
                    remaining = remaining.saturating_sub(started.elapsed());
                    if tasks.is_empty()
                        && reporters_in_flight.load(Ordering::SeqCst) == 0
                        && watchdog_reports.is_empty()
                    {
                        // With no reports pending, shutdown need not wait for Close retries.
                        let grace = Duration::from_secs(3)
                            .saturating_sub(started.elapsed())
                            .min(remaining);
                        if !close_done.is_cancelled()
                            && tokio::time::timeout(grace, &mut close).await.is_err()
                        {
                            tracing::warn!("Coordinator did not acknowledge Close before shutdown");
                        }
                        break;
                    }
                    if remaining.is_zero() {
                        let stuck: Vec<_> = tasks.iter().map(|e| e.key().clone()).collect();
                        tracing::warn!(
                            ?stuck,
                            "Drain timeout ({:?}) exceeded; forcing exit",
                            node_config.drain_timeout
                        );
                        break;
                    }
                }
                tokio::select! {
                    // Buffered messages must precede silence checks after a runtime stall.
                    biased;
                    _ = token.cancelled(), if !closed => {
                        drain_started_at = Some(Instant::now());
                        tracing::info!("Shutdown requested, draining {} task(s)", tasks.len());
                    }
                    _ = tokio::time::sleep(remaining), if closed => continue,
                    _ = &mut close, if closed && !close_done.is_cancelled() => {}
                    _ = reporters_drained.notified(), if closed => {}
                    Some(result) = watchdog_reports.join_next(), if !watchdog_reports.is_empty() => {
                        if let Err(e) = result {
                            tracing::error!("Watchdog report failed: {e}");
                        }
                    }
                    Some(result) = fallback.join_next(), if !fallback.is_empty() => {
                        if let Err(e) = result {
                            tracing::error!("Fallback heartbeat failed: {e}");
                        }
                    }
                    msg = channel.recv(), if reconnect.is_none() && !(closed && channel.is_closed() && channel.is_empty()) => {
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
                                    let key = (data.proof_id.clone(), task.task_id.clone());
                                    // Hold the entry lock until the reporter can see its own assignment.
                                    let dashmap::mapref::entry::Entry::Vacant(slot) = tasks.entry(key.clone()) else {
                                        tracing::info!("Already working on task {}", task.task_id);
                                        continue;
                                    };

                                    let task_type = data.task_type();
                                    let work = spawn_work(task.clone());
                                    let work_abort = work.abort_handle();
                                    let attempt = Arc::<Attempt>::default();
                                    reporters_in_flight.fetch_add(1, Ordering::SeqCst);
                                    let reporter = tokio::spawn({
                                        let tracked = sp1_cluster_worker::utils::DeferGuard::new(
                                            (reporters_in_flight.clone(), reporters_drained.clone()),
                                            |(count, drained)| {
                                                if count.fetch_sub(1, Ordering::SeqCst) == 1 {
                                                    drained.notify_one();
                                                }
                                            },
                                        );
                                        let attempt = attempt.clone();
                                        let worker_client = worker_client.clone();
                                        let worker_id = node_config.worker_id.clone();
                                        let tasks = tasks.clone();
                                        async move {
                                            let _tracked = tracked;
                                            let work_id = work.id();
                                            let result = work.await;
                                            match owned_report(&tasks, &key, work_id, &attempt, result) {
                                                Report::Complete(metadata) => {
                                                    let metadata_string = serde_json::to_string(&metadata).unwrap();
                                                    if let Err(e) = worker_client.complete_task(CompleteTaskRequest {
                                                        worker_id,
                                                        proof_id: key.0.clone(),
                                                        task_id: key.1.clone(),
                                                        metadata: metadata_string,
                                                    }).await {
                                                        tracing::error!("Failed to complete task: {:?}", e);
                                                    }
                                                }
                                                Report::Fail { retryable } => {
                                                    let fail = worker_client.fail_task(FailTaskRequest {
                                                        worker_id,
                                                        proof_id: key.0.clone(),
                                                        task_id: key.1.clone(),
                                                        retryable,
                                                    });
                                                    if let Some(Err(e)) = attempt.cancelled.run_until_cancelled(fail).await {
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
                                    slot.insert(ActiveTask {
                                        data: task.data.unwrap(),
                                        started_at: Instant::now(),
                                        work: work_abort,
                                        reporter: Some(reporter),
                                        attempt,
                                    });
                                }
                                Some(server_message::Message::CancelTask(task)) => {
                                    if let Some((key, active)) = tasks.remove(&(task.proof_id, task.task_id)) {
                                        tracing::info!("Aborting task {:?}", key);
                                        active.attempt.cancelled.cancel();
                                        active.work.abort();
                                    }
                                }
                                Some(server_message::Message::ServerHeartbeat(_)) => {
                                    // A prompt proves the delivery stream works; liveness
                                    // replies are the dedicated heartbeat thread's job.
                                    last_heartbeat = Instant::now();
                                    // The thread has its own connection, which can fail
                                    // while this stream is fine, and a worker that stops
                                    // beating is evicted no matter how alive it is.
                                    if beats.is_stale() && fallback.is_empty() {
                                        tracing::debug!("dedicated beats stale; beating on the delivery stream");
                                        let client = worker_client.clone();
                                        let tasks = tasks.clone();
                                        fallback.spawn(async move { send_beat(&client, &tasks).await });
                                    }
                                }
                                None => {}
                                }
                            }
                            None => {
                                tracing::error!("Server closed connection");
                                if !closed {
                                    reconnect = Some(Box::pin(open(false)));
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
                        if let Some(started) = drain_started_at {
                            let elapsed = started.elapsed();
                            let in_flight = reporters_in_flight.load(Ordering::SeqCst) + watchdog_reports.len();
                            // Log only on count change to avoid spamming every tick.
                            if last_drain_log_count != Some(in_flight) {
                                tracing::info!(
                                    "Draining: {} reporter(s) in flight, {:?} elapsed",
                                    in_flight,
                                    elapsed
                                );
                                last_drain_log_count = Some(in_flight);
                            }
                        }
                        // Draining has its own timeout (drain_timeout); don't preempt it.
                        if !closed && !woke_from_stall && last_progress.elapsed() > MAX_CHANNEL_SILENCE {
                            tracing::error!(
                                "No coordinator stream progress for {:?}; exiting for a clean restart",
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
                        if !closed && reconnect.is_none() && last_heartbeat.elapsed() > Duration::from_secs(10) {
                            tracing::error!("Heartbeat timed out, reconnecting...");
                            reconnect = Some(Box::pin(open(false)));
                        }
                        let (panicked, wedged_reports) = sweep_tasks(&tasks, node_config.task_timeout);
                        let mut failures = Vec::new();
                        for (failure, reporter) in panicked {
                            if let Err(e) = reporter.await {
                                tracing::error!("Task {:?} panicked: {:?}", failure.key, e);
                                failures.push(failure);
                            } else {
                                tracing::warn!("Task completed without removing from tasks map? {:?}", failure.key);
                                drop_if_current(&tasks, &failure.key, failure.work_id);
                            }
                        }
                        if !failures.is_empty() {
                            watchdog_reports.spawn(report_watchdog_failures(
                                worker_client.clone(), tasks.clone(), failures, None,
                            ));
                        }
                        if !wedged_reports.is_empty() {
                            // Draining ends in a restart — the only thing that
                            // frees wedged work.
                            drain_started_at.get_or_insert_with(Instant::now);
                            watchdog_reports.spawn(report_watchdog_failures(
                                worker_client.clone(), tasks.clone(), wedged_reports, Some(close_done.clone()),
                            ));
                        }
                    }
                    result = async { reconnect.as_mut().expect("reconnecting").await }, if reconnect.is_some() => {
                        match result {
                            Ok(new_channel) => {
                                channel = new_channel;
                                last_heartbeat = Instant::now();
                                reconnect = None;
                            }
                            Err(e) => {
                                tracing::error!("Failed to reconnect: {e}");
                                last_progress = Instant::now();
                                reconnect = Some(Box::pin(open(true)));
                            }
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

    #[test]
    fn startup_circuit_fetch_by_worker_type() {
        use WorkerType::{All, Cpu, Gpu};
        assert!(fetches_circuits_at_startup(All, Gpu, false));
        assert!(!fetches_circuits_at_startup(Gpu, Gpu, false));
        assert!(!fetches_circuits_at_startup(Cpu, Gpu, false));
        assert!(fetches_circuits_at_startup(Cpu, Cpu, false));
    }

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
            reporter: Some(tokio::spawn(std::future::ready(()))),
            attempt: Arc::default(),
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
        task.attempt.aborted_at.set(Instant::now()).unwrap();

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
        task.attempt.aborted_at.set(Instant::now()).unwrap();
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
                reporter: Some(reporter),
                attempt: Arc::default(),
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

    #[tokio::test]
    async fn cancelled_attempt_can_complete_but_cannot_fail_its_successor() {
        let tasks = DashMap::new();
        let stale = active_task(tokio::spawn(std::future::pending()));
        let id = stale.work.id();
        stale.attempt.cancelled.cancel();
        tasks.insert(key(), active_task(tokio::spawn(std::future::pending())));
        let report = |status, metadata| {
            owned_report(&tasks, &key(), id, &stale.attempt, Ok((status, metadata)))
        };
        assert!(matches!(
            report(proto::TaskStatus::FailedFatal, None),
            Report::Nothing
        ));
        stale.attempt.aborted_at.set(Instant::now()).unwrap();
        assert!(matches!(
            report(
                proto::TaskStatus::Succeeded,
                Some(TaskMetadata { gpu_ms: None })
            ),
            Report::Complete(_)
        ));
    }

    #[tokio::test]
    async fn watchdog_takeover_suppresses_late_results_even_after_removal() {
        let tasks = DashMap::new();
        let mut active = active_task(tokio::spawn(std::future::pending()));
        active.reporter = Some(tokio::spawn(std::future::pending()));
        active.started_at = Instant::now() - ABORT_GRACE - Duration::from_secs(1);
        let attempt = active.attempt.clone();
        attempt.aborted_at.set(active.started_at).unwrap();
        let id = active.work.id();
        tasks.insert(key(), active);
        let (_, wedged) = sweep_tasks(&tasks, Duration::ZERO);
        assert_eq!(wedged.len(), 1);
        assert!(matches!(
            owned_report(
                &tasks,
                &key(),
                id,
                &attempt,
                Ok((proto::TaskStatus::FailedRetryable, None))
            ),
            Report::Nothing
        ));
        tasks.remove(&key());
        assert!(matches!(
            owned_report(
                &tasks,
                &key(),
                id,
                &attempt,
                Ok((
                    proto::TaskStatus::Succeeded,
                    Some(TaskMetadata { gpu_ms: None })
                ))
            ),
            Report::Nothing
        ));
        report_failures(&tasks, wedged, |_| async {
            panic!("failure no longer owned")
        })
        .await;
    }
}
