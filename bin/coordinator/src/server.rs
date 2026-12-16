use super::*;
use crate::cluster::{
    spawn_manifest_push_task, spawn_proof_claimer_task, spawn_proof_status_task, TaskState,
};
use crate::config::Settings;
use crate::latency::print_latency;
use crate::metrics::initialize_metrics;
use crate::util::{middleware, spawn_coordinator_periodic_task, spawn_heartbeat_task};
use dashmap::DashMap;
use jemallocator::Jemalloc;
use mti::prelude::{MagicTypeIdExt, V7};
use sp1_cluster_common::client::ClusterServiceClient;
use sp1_cluster_common::logger;
use sp1_cluster_common::proto::{
    self, server_sub_message, CreateTaskResponse, GetStatsResponse, ServerMessage, ServerSubMessage,
};
use sp1_cluster_common::shutdown::wait_for_shutdown_signal;
use std::future::Future;
use std::marker::PhantomData;
use std::net::SocketAddr;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::{transport::Server, Request, Response, Status};

#[global_allocator]
pub static ALLOCATOR: Jemalloc = Jemalloc;

/// Generic worker service that can work with any assignment policy.
pub struct GenericWorkerService<P: AssignmentPolicy + Send + Sync> {
    /// A map of each subscriber ID to its unacknowledged messages and handler task handle.
    pub subscribers: Arc<DashMap<String, GenericSubscriberHandler<P>>>,

    /// The coordinator.
    pub coordinator: Arc<Coordinator<P>>,

    /// Phantom data to hold the policy type
    _phantom: PhantomData<P>,
}

impl<P: AssignmentPolicy + Send + Sync> Default for GenericWorkerService<P> {
    fn default() -> Self {
        Self {
            subscribers: Arc::new(DashMap::new()),
            coordinator: Arc::new(Coordinator::new()),
            _phantom: PhantomData,
        }
    }
}

#[tonic::async_trait]
impl<P: AssignmentPolicy + Send + Sync + 'static>
    sp1_cluster_common::proto::worker_service_server::WorkerService for GenericWorkerService<P>
{
    type OpenStream = UnboundedReceiverStream<Result<ServerMessage, Status>>;

    async fn open(
        &self,
        request: Request<sp1_cluster_common::proto::OpenRequest>,
    ) -> Result<Response<Self::OpenStream>, Status> {
        let (tx, rx) = mpsc::unbounded_channel();
        let hb = request.into_inner();
        // Absent means the worker could not determine where it runs. Stored as
        // an empty string, which is the value no pool claims.
        let location = hb.location.clone().unwrap_or_default();

        // Worker registration and message handling
        tokio::spawn({
            let tx = tx.clone();
            let coordinator = self.coordinator.clone();
            async move {
                tracing::info!(
                    "Worker registered: {} (location: {:?})",
                    hb.worker_id,
                    hb.location
                );

                if let Err(e) = coordinator
                    .add_worker(
                        hb.worker_id.clone(),
                        hb.worker_type(),
                        hb.max_weight,
                        tx,
                        WorkerIdentity {
                            version: hb.version.clone(),
                            git_sha: hb.git_sha.clone(),
                            image_tag: hb.image_tag.clone(),
                            gpu_name: hb.gpu_name.clone(),
                            gpu_memory_total_bytes: hb.gpu_memory_total_bytes,
                            location,
                        },
                    )
                    .await
                {
                    tracing::error!("Failed to add worker: {:?}", e);
                }
            }
        });

        Ok(Response::new(UnboundedReceiverStream::new(rx)))
    }

    async fn close(
        &self,
        request: Request<sp1_cluster_common::proto::CloseRequest>,
    ) -> Result<Response<()>, Status> {
        let request = request.into_inner();
        track_latency!("worker.close", {
            tokio::spawn({
                let coordinator = self.coordinator.clone();
                async move { coordinator.close_worker(request.worker_id).await }
            })
            .await
            .unwrap()?;
        });
        Ok(Response::new(()))
    }

    async fn heartbeat(
        &self,
        request: Request<sp1_cluster_common::proto::HeartbeatRequest>,
    ) -> Result<Response<()>, Status> {
        let request = request.into_inner();
        track_latency!("worker.heartbeat", {
            tokio::spawn({
                let coordinator = self.coordinator.clone();
                async move {
                    coordinator
                        .handle_heartbeat(
                            &request.worker_id,
                            &request.active_task_proof_ids,
                            &request.active_task_ids,
                            request.current_weight,
                        )
                        .await
                }
            })
            .await
            .unwrap()?;
        });
        Ok(Response::new(()))
    }

    async fn complete_task(
        &self,
        request: Request<sp1_cluster_common::proto::CompleteTaskRequest>,
    ) -> Result<Response<()>, Status> {
        let request = request.into_inner();
        tokio::spawn({
            let coordinator = self.coordinator.clone();
            async move {
                coordinator
                    .complete_task(
                        request.worker_id,
                        request.proof_id,
                        request.task_id,
                        serde_json::from_str(&request.metadata).unwrap_or_default(),
                    )
                    .await
            }
        })
        .await
        .unwrap()?;
        Ok(Response::new(()))
    }

    async fn fail_task(
        &self,
        request: Request<sp1_cluster_common::proto::FailTaskRequest>,
    ) -> Result<Response<()>, Status> {
        let request = request.into_inner();
        track_latency!("worker.fail_task", {
            tokio::spawn({
                let coordinator = self.coordinator.clone();
                async move {
                    coordinator
                        .fail_task(
                            request.worker_id,
                            request.proof_id,
                            request.task_id,
                            request.retryable,
                        )
                        .await
                }
            })
            .await
            .unwrap()?;
        });
        Ok(Response::new(()))
    }

    async fn create_task(
        &self,
        request: Request<sp1_cluster_common::proto::CreateTaskRequest>,
    ) -> Result<Response<sp1_cluster_common::proto::CreateTaskResponse>, Status> {
        let id = tokio::spawn({
            let coordinator = self.coordinator.clone();
            async move {
                coordinator
                    .create_task(request.into_inner().data.unwrap())
                    .await
            }
        })
        .await
        .unwrap()?;
        Ok(Response::new(CreateTaskResponse { task_id: id }))
    }

    async fn get_task_statuses(
        &self,
        request: Request<sp1_cluster_common::proto::GetTaskStatusesRequest>,
    ) -> Result<Response<sp1_cluster_common::proto::GetTaskStatusesResponse>, Status> {
        track_latency!("worker.get_task_statuses", {
            let request = request.into_inner();
            let request_clone = request.clone();
            let result = tokio::spawn({
                let coordinator = self.coordinator.clone();
                async move {
                    coordinator
                        .get_task_statuses(request.proof_id, request.task_ids)
                        .await
                }
            })
            .await
            .unwrap()?;
            tracing::info!(
                "get_task_statuses proof_id: {}, task_ids: {:?}, result: {:?}",
                request_clone.proof_id,
                request_clone.task_ids,
                result
            );
            let mut response = sp1_cluster_common::proto::GetTaskStatusesResponse::default();
            for (key, value) in result.into_iter() {
                response
                    .statuses
                    .push(sp1_cluster_common::proto::TaskStatusMapEntry {
                        key: key as i32,
                        value: Some(sp1_cluster_common::proto::TaskIdList { ids: value }),
                    });
            }
            Ok(Response::new(response))
        })
    }

    async fn complete_proof(
        &self,
        request: Request<sp1_cluster_common::proto::CompleteProofRequest>,
    ) -> Result<Response<()>, Status> {
        track_latency!("worker.complete_proof", {
            tokio::spawn({
                let coordinator = self.coordinator.clone();
                let request = request.into_inner();
                async move {
                    coordinator
                        .complete_proof(request.worker_id, request.proof_id, request.extra_data)
                        .await
                }
            })
            .await
            .unwrap()?;
        });
        Ok(Response::new(()))
    }

    async fn fail_proof(
        &self,
        request: Request<sp1_cluster_common::proto::FailProofRequest>,
    ) -> Result<Response<()>, Status> {
        track_latency!("worker.fail_proof", {
            let inner = request.into_inner();
            tokio::spawn({
                let coordinator = self.coordinator.clone();
                async move {
                    coordinator
                        .fail_proof_from_worker(
                            inner.worker_id,
                            inner.proof_id,
                            inner.task_id,
                            inner.extra_data,
                        )
                        .await
                }
            })
            .await
            .unwrap()?;
        });
        Ok(Response::new(()))
    }

    async fn create_proof(
        &self,
        request: Request<sp1_cluster_common::proto::CreateProofRequest>,
    ) -> Result<Response<sp1_cluster_common::proto::CreateProofResponse>, Status> {
        track_latency!("worker.create_proof", {
            tokio::spawn({
                let coordinator = self.coordinator.clone();
                async move { coordinator.create_proof(request.into_inner()).await }
            })
            .await
            .unwrap()
            .map(|task_id| {
                Response::new(sp1_cluster_common::proto::CreateProofResponse { task_id })
            })
        })
    }

    async fn create_dummy_proof(
        &self,
        request: Request<sp1_cluster_common::proto::CreateDummyProofRequest>,
    ) -> Result<Response<()>, Status> {
        track_latency!("worker.create_dummy_proof", {
            self.coordinator
                .create_dummy_proof(request.into_inner())
                .await
                .map(|_| Response::new(()))
        })
    }

    async fn cancel_proof(
        &self,
        request: Request<sp1_cluster_common::proto::CancelProofRequest>,
    ) -> Result<Response<()>, Status> {
        track_latency!("worker.cancel_proof", {
            tokio::spawn({
                let coordinator = self.coordinator.clone();
                async move {
                    coordinator
                        .fail_proof(request.into_inner().proof_id, None, true, None)
                        .await
                }
            })
            .await
            .unwrap()?;
        });
        Ok(Response::new(()))
    }

    type OpenSubStream = UnboundedReceiverStream<Result<ServerSubMessage, Status>>;

    async fn open_sub(
        &self,
        request: Request<sp1_cluster_common::proto::OpenSubRequest>,
    ) -> Result<Response<Self::OpenSubStream>, Status> {
        let (tx, rx) = mpsc::unbounded_channel();

        // RPC may not be cancel safe
        track_latency!("worker.open_sub", {
            let request = request.into_inner();
            let coordinator = self.coordinator.clone();
            let (outer_tx, outer_rx) = mpsc::unbounded_channel::<ServerSubMessage>();

            // Greet every (re)opened stream immediately so the client's
            // heartbeat window never races the periodic sender.
            let _ = tx.send(Ok(ServerSubMessage {
                msg_id: "msg".create_type_id::<V7>().to_string(),
                message: Some(server_sub_message::Message::ServerHeartbeat(
                    proto::ServerSubHeartbeat {},
                )),
            }));

            if let Some(mut sub) = self.subscribers.get_mut(&request.sub_id) {
                // If the subscriber already exists, replace the handler.
                sub.sender_handle.abort();

                // Spawn new task with old map.
                sub.sender_handle = spawn_subscriber_channel_task(
                    request.sub_id.clone(),
                    outer_rx,
                    tx,
                    sub.unacked.clone(),
                    self.subscribers.clone(),
                );
            } else {
                let map = Arc::new(DashMap::new());

                // Spawn a task to forward messages to the stream and resend any unacked messages.
                let handle = spawn_subscriber_channel_task(
                    request.sub_id.clone(),
                    outer_rx,
                    tx,
                    map.clone(),
                    self.subscribers.clone(),
                );

                self.subscribers.insert(
                    request.sub_id.clone(),
                    GenericSubscriberHandler::new(handle, map),
                );
            }

            coordinator
                .create_subscriber(
                    request.sub_id,
                    request.proof_id,
                    request.task_ids,
                    outer_tx.clone(),
                )
                .await?;
        });

        Ok(Response::new(UnboundedReceiverStream::new(rx)))
    }

    async fn update_sub(
        &self,
        request: Request<sp1_cluster_common::proto::UpdateSubRequest>,
    ) -> Result<Response<()>, Status> {
        let request = request.into_inner();
        track_latency!("worker.update_sub", {
            tokio::spawn({
                let coordinator = self.coordinator.clone();
                async move {
                    coordinator
                        .add_subscriptions(request.sub_id, request.task_ids)
                        .await
                }
            })
            .await
            .unwrap()?;
        });
        Ok(Response::new(()))
    }

    async fn ack_sub(
        &self,
        request: Request<sp1_cluster_common::proto::AckSubRequest>,
    ) -> Result<Response<()>, Status> {
        let request = request.into_inner();
        // Not cancel safe
        track_latency!("worker.ack_sub", {
            if let Some(sub) = self.subscribers.get_mut(&request.sub_id) {
                sub.unacked.remove(&request.msg_id);
            } else {
                tracing::error!("Unknown subscription {}", request.sub_id);
                return Err(Status::not_found("Unknown subscription"));
            }
        });
        Ok(Response::new(()))
    }

    async fn healthcheck(&self, _request: Request<()>) -> Result<Response<()>, Status> {
        Ok(Response::new(()))
    }

    async fn get_stats(&self, _: Request<()>) -> Result<Response<GetStatsResponse>, Status> {
        let response = self.coordinator.get_info().await;
        Ok(Response::new(response))
    }

    type SubscribeTaskMessagesStream =
        UnboundedReceiverStream<Result<proto::MessageStreamResponse, Status>>;

    async fn subscribe_task_messages(
        &self,
        request: Request<proto::SubscribeTaskMessagesRequest>,
    ) -> Result<Response<Self::SubscribeTaskMessagesStream>, Status> {
        let req = request.into_inner();
        let rx = self
            .coordinator
            .subscribe_task_channel(&req.task_id, req.start_offset as usize)
            .await;
        Ok(Response::new(UnboundedReceiverStream::new(rx)))
    }

    async fn send_task_message(
        &self,
        request: Request<proto::SendTaskMessageRequest>,
    ) -> Result<Response<()>, Status> {
        let req = request.into_inner();
        self.coordinator
            .send_task_message(&req.task_id, req.payload)
            .await;
        Ok(Response::new(()))
    }
}

/// A subscriber handler.
pub struct GenericSubscriberHandler<P: Send + Sync> {
    pub unacked: Arc<DashMap<String, (SystemTime, ServerSubMessage, u32)>>,
    pub sender_handle: tokio::task::JoinHandle<()>,
    _phantom: PhantomData<P>,
}

impl<P: Send + Sync> GenericSubscriberHandler<P> {
    fn new(
        sender_handle: tokio::task::JoinHandle<()>,
        unacked: Arc<DashMap<String, (SystemTime, ServerSubMessage, u32)>>,
    ) -> Self {
        Self {
            unacked,
            sender_handle,
            _phantom: PhantomData,
        }
    }
}

fn spawn_server_stats_task<P: Send + Sync + 'static>(
    subscribers: Arc<DashMap<String, GenericSubscriberHandler<P>>>,
    token: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            print_subscriber_sizes(&subscribers);
            print_memory_stats();
            tokio::select! {
                _ = tokio::time::sleep(COORDINATOR_PERIODIC_INTERVAL) => {}
                _ = token.cancelled() => break,
            }
        }
    })
}

fn print_subscriber_sizes<P: Send + Sync>(
    subscribers: &DashMap<String, GenericSubscriberHandler<P>>,
) {
    let mut finished_handlers = 0usize;
    let mut unacked = 0usize;
    for sub in subscribers.iter() {
        if sub.sender_handle.is_finished() {
            finished_handlers += 1;
        }
        unacked += sub.unacked.len();
    }
    tracing::info!(
        "[coordinator] subscriber sizes handlers={} finished_handlers={} unacked={}",
        subscribers.len(),
        finished_handlers,
        unacked,
    );
}

fn print_memory_stats() {
    match jemalloc_stats() {
        Ok((allocated, active, resident)) => tracing::info!(
            "[coordinator] memory jemalloc_allocated={} jemalloc_active={} jemalloc_resident={}",
            allocated,
            active,
            resident,
        ),
        Err(e) => tracing::warn!("[coordinator] jemalloc stats unavailable: {}", e),
    }
}

fn jemalloc_stats() -> jemalloc_ctl::Result<(usize, usize, usize)> {
    use jemalloc_ctl::{epoch, stats};
    epoch::advance()?;
    Ok((
        stats::allocated::read()?,
        stats::active::read()?,
        stats::resident::read()?,
    ))
}

/// Spawn a task to send messages to a subscriber channel.
fn spawn_subscriber_channel_task<P: Send + Sync + 'static>(
    sub_id: String,
    mut outer_rx: mpsc::UnboundedReceiver<ServerSubMessage>,
    tx: mpsc::UnboundedSender<Result<ServerSubMessage, Status>>,
    map: Arc<DashMap<String, (SystemTime, ServerSubMessage, u32)>>,
    subscribers: Arc<DashMap<String, GenericSubscriberHandler<P>>>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn({
        async move {
            let current_task_id = tokio::task::try_id();
            let mut interval = tokio::time::interval(Duration::from_secs(2));
            loop {
                tokio::select! {
                    Some(msg) = outer_rx.recv() => {
                        tracing::debug!("sub message received {:?}", msg);
                        map.insert(msg.msg_id.clone(), (SystemTime::now(), msg.clone(), 0u32));
                        if let Err(e) = tx.send(Ok(msg)) {
                            tracing::warn!("Failed to send message to subscriber {}: {}", sub_id, e);
                        }
                    },
                    _ = interval.tick() => {
                        // A closed `tx` means the client stream is gone. Skip resends and
                        // keep `map` intact for a reconnect.
                        if !tx.is_closed() {
                            // Loop over map and resend any messages that haven't been acked for 4 seconds.
                            track_latency!("worker.sub.resend", {
                                let now = SystemTime::now();
                                map.retain(|_, (last_acked, msg, retries)| {
                                    if now.duration_since(*last_acked).unwrap_or(Duration::from_secs(0)) > Duration::from_secs(4) {
                                        *last_acked = now;
                                        *retries += 1;
                                        tracing::warn!("Resending message {}", msg.msg_id);
                                        if tx.send(Ok(msg.clone())).is_err() {
                                            // Channel is closed, so no message can be sent.
                                            return false;
                                        }
                                        if *retries > 3 {
                                            // Remove messages that have failed 3 times.
                                            tracing::warn!("Max retries for message {} reached", msg.msg_id);
                                            return false;
                                        }
                                    }
                                    true
                                });
                            });
                        }
                        // Remove this handler from `subscribers` once the coordinator
                        // evicts the subscriber, which closes `outer_rx`.
                        let drained = map.is_empty() || tx.is_closed();
                        if drained && outer_rx.is_closed() && outer_rx.is_empty() {
                            // Only remove if this task is still the active one for this subscriber
                            if let Some(task_id) = current_task_id {
                                subscribers.remove_if(&sub_id, |_, subscriber| {
                                    subscriber.sender_handle.id() == task_id
                                });
                            }
                            break;
                        }
                    },
                }
            }
        }
    })
}

/// Generic main coordinator function that can work with any assignment policy.
/// Start the coordinator server and return the coordinator instance along with a future that completes when the server shuts down.
/// This allows spawning additional tasks with access to the coordinator instance.
pub async fn start_coordinator_server<P: AssignmentPolicy + Default + Send + Sync + 'static>(
) -> Result<(Arc<Coordinator<P>>, impl Future<Output = eyre::Result<()>>)> {
    dotenvy::dotenv().ok();

    logger::init(opentelemetry_sdk::Resource::new(vec![]));

    let config = Settings::new()?;

    let token = CancellationToken::new();
    let _shutdown_handle = tokio::spawn(wait_for_shutdown_signal(token.clone()));

    start_coordinator_server_custom::<P>(config, token).await
}

pub async fn start_coordinator_server_custom<
    P: AssignmentPolicy + Default + Send + Sync + 'static,
>(
    config: Settings,
    token: CancellationToken,
) -> Result<(Arc<Coordinator<P>>, impl Future<Output = eyre::Result<()>>)> {
    let addr = config.addr.parse::<SocketAddr>().map_err(|e| {
        eyre::eyre!(
            "Failed to parse coordinator config.addr ({}): {e}",
            &config.addr
        )
    })?;

    let metrics_addr = config.metrics_addr.parse().map_err(|e| {
        eyre::eyre!(
            "Failed to parse coordinator config.metrics_addr ({}): {e}",
            &config.metrics_addr
        )
    })?;

    let mut service = GenericWorkerService::<P>::default();

    // Initialize metrics server and metrics
    let (metrics, mut metrics_server_handle, metrics_shutdown_tx) =
        initialize_metrics(metrics_addr)
            .await
            .map_err(|e| eyre::eyre!(e))?;

    // Set metrics in the coordinator
    Arc::get_mut(&mut service.coordinator)
        .expect("We just created service, so we should have a unique reference to it")
        .set_metrics(metrics.clone());

    let (completed_tx, completed_rx) = mpsc::unbounded_channel::<ProofResult<P>>();
    let task_map = Arc::new(DashMap::<String, TaskState>::new());
    let api_client = Arc::new(
        ClusterServiceClient::new(config.cluster_rpc.clone(), config.auth.token.clone()).await?,
    );

    service.coordinator.set_proofs_tx(completed_tx).await;
    service
        .coordinator
        .set_execute_only_mode(config.execute_only_mode)
        .await;
    tracing::info!("execute_only_mode={}", config.execute_only_mode);
    service
        .coordinator
        .set_worker_heartbeat_timeout(config.worker_heartbeat_timeout_secs)
        .await;

    if !config.disable_proof_status_update {
        spawn_proof_status_task(
            api_client.clone(),
            task_map.clone(),
            completed_rx,
            token.clone(),
        );
    } else {
        tracing::info!(
            "COORDINATOR_DISABLE_PROOF_STATUS_UPDATE=true, will not update proof statuses"
        );
    }

    spawn_proof_claimer_task(
        api_client.clone(),
        service.coordinator.clone(),
        task_map.clone(),
        metrics.clone(),
        token.clone(),
    );

    // Publish the cluster component build manifest to the API so the fulfiller can
    // read it there (no direct fulfiller->coordinator connection needed).
    spawn_manifest_push_task(
        api_client.clone(),
        service.coordinator.clone(),
        token.clone(),
    );

    spawn_heartbeat_task(service.coordinator.clone(), token.clone());

    spawn_coordinator_periodic_task(service.coordinator.clone(), token.clone());

    spawn_server_stats_task(service.subscribers.clone(), token.clone());

    tracing::info!(
        "coordinator (version {}) listening on {}",
        BUILD_VERSION,
        addr
    );

    let coordinator = service.coordinator.clone();
    let coordinator_for_shutdown = service.coordinator.clone();

    // Start the server
    let server = Server::builder()
        .tcp_keepalive(Some(Duration::from_secs(20)))
        .http2_keepalive_interval(Some(Duration::from_secs(15)))
        .http2_keepalive_timeout(Some(Duration::from_secs(35)))
        .layer(middleware(config.auth.clone()))
        .add_service(
            sp1_cluster_common::proto::worker_service_server::WorkerServiceServer::new(service),
        )
        .serve(addr);

    // Create the server future. Resolves Err if the gRPC server itself dies (e.g. failed
    // bind / AddrInUse) so callers can fail fast instead of running headless with only the
    // periodic tasks alive.
    let server_future = async move {
        let mut result: eyre::Result<()> = Ok(());
        // Wait for server to finish or shutdown signal
        tokio::select! {
            server_result = server => {
                if let Err(e) = server_result {
                    tracing::error!("Server error: {:?}", e);
                    result = Err(eyre::eyre!("coordinator gRPC server exited: {e:?}"));
                }
            }
            _ = token.cancelled() => {
                print_latency().await;
                // Initiate coordinator shutdown
                coordinator_for_shutdown.shutdown().await;
                let _ = metrics_shutdown_tx.send(()).ok();
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
            _ = async {
                if let Some(ref mut handle) = metrics_server_handle {
                    handle.await.unwrap_or(())
                } else {
                    // If no metrics server, just wait forever (this branch will never be taken in select!)
                    std::future::pending::<()>().await
                }
            } => {
                tracing::error!("Metrics server task exited unexpectedly");
                result = Err(eyre::eyre!("coordinator metrics server exited unexpectedly"));
            }
        }

        // Clean up metrics server
        if let Some(handle) = metrics_server_handle.take() {
            handle.abort();
            tracing::info!("Metrics server aborted");
        }

        tracing::info!("Graceful shutdown complete");
        result
    };

    Ok((coordinator, server_future))
}

/// Run the coordinator server to completion (backwards compatibility).
/// For more control, use `start_coordinator_server` instead.
pub async fn run_coordinator_server<P: AssignmentPolicy + Default + Send + Sync + 'static>(
) -> Result<()> {
    let (_, server_future) = start_coordinator_server::<P>().await?;
    server_future.await
}

#[cfg(test)]
mod open_wiring_tests {
    use super::*;
    use policy::default::DefaultPolicy;
    use sp1_cluster_common::proto::worker_service_server::WorkerService;
    use sp1_cluster_common::proto::{OpenRequest, WorkerType};

    fn open_request(worker_id: &str, location: Option<&str>) -> Request<OpenRequest> {
        Request::new(OpenRequest {
            worker_id: worker_id.to_string(),
            worker_type: WorkerType::Gpu as i32,
            max_weight: 24,
            version: "1.0.0".to_string(),
            git_sha: "sha".to_string(),
            image_tag: "tag".to_string(),
            gpu_name: String::new(),
            gpu_memory_total_bytes: 0,
            location: location.map(str::to_string),
        })
    }

    /// `open()` spawns registration rather than awaiting it, so there is no
    /// handle to join. Registration has no pending I/O — an uncontended lock and
    /// a map insert — so on the current-thread runtime it normally completes on
    /// the first yield; the bound is slack for scheduler changes, not a timer.
    async fn registered_location<P: AssignmentPolicy + Default + Send + Sync + 'static>(
        service: &GenericWorkerService<P>,
        worker_id: &str,
    ) -> String {
        for _ in 0..100 {
            if let Some(worker) = service.coordinator.get_worker(worker_id).await {
                return worker.identity.location;
            }
            tokio::task::yield_now().await;
        }
        panic!("worker should have registered after open()");
    }

    /// Exercises the real `open()` handler end to end: `OpenRequest.location`
    /// in, worker registered in the coordinator's in-memory state with the
    /// right location out.
    #[tokio::test]
    async fn open_wires_location_field_into_coordinator_state() {
        let service: GenericWorkerService<DefaultPolicy> = GenericWorkerService::default();

        WorkerService::open(&service, open_request("w1", Some("us-east-1")))
            .await
            .unwrap();

        assert_eq!(registered_location(&service, "w1").await, "us-east-1");
    }

    /// A worker that could not derive its location (not on ECS, or a
    /// malformed task ARN) leaves the field unset, which must register as an
    /// empty location rather than failing the open.
    #[tokio::test]
    async fn open_without_location_field_registers_empty_location() {
        let service: GenericWorkerService<DefaultPolicy> = GenericWorkerService::default();

        WorkerService::open(&service, open_request("w2", None))
            .await
            .unwrap();

        assert_eq!(registered_location(&service, "w2").await, "");
    }
}

#[cfg(test)]
mod subscriber_reconnect_tests {
    use super::*;
    use policy::default::DefaultPolicy;
    use sp1_cluster_common::proto::worker_service_server::WorkerService;
    use sp1_cluster_common::proto::OpenSubRequest;
    use tokio_stream::StreamExt;

    const SUB: &str = "sub";
    const PROOF: &str = "p1";
    const TASK: &str = "t1";

    async fn open_sub(
        service: &GenericWorkerService<DefaultPolicy>,
    ) -> UnboundedReceiverStream<Result<ServerSubMessage, Status>> {
        let request = Request::new(OpenSubRequest {
            sub_id: SUB.into(),
            proof_id: PROOF.into(),
            task_ids: vec![TASK.into()],
        });
        WorkerService::open_sub(service, request)
            .await
            .unwrap()
            .into_inner()
    }

    /// Mirrors `complete_task`: mark the task done and notify its subscribers.
    async fn complete_task(service: &GenericWorkerService<DefaultPolicy>) {
        let subscribers = {
            let mut state = service.coordinator.state.write().await;
            let task = state
                .proofs
                .get_mut(PROOF)
                .unwrap()
                .tasks
                .get_mut(TASK)
                .unwrap();
            task.status = TaskStatus::Succeeded;
            std::mem::take(&mut task.subscribers)
        };
        service.coordinator.notify_subscribers(
            &subscribers,
            PROOF.into(),
            TASK.into(),
            TaskStatus::Succeeded,
        );
    }

    async fn next_task_result(
        stream: &mut UnboundedReceiverStream<Result<ServerSubMessage, Status>>,
    ) -> proto::TaskResult {
        loop {
            let msg = tokio::time::timeout(Duration::from_secs(5), stream.next())
                .await
                .expect("no message within 5s")
                .expect("stream ended")
                .unwrap();
            if let Some(server_sub_message::Message::TaskResult(result)) = msg.message {
                return result;
            }
        }
    }

    /// The task finishes while the client is gone, and the client returns
    /// after eviction removed its handler. Resubscribing still delivers the result.
    #[tokio::test(start_paused = true)]
    async fn late_reconnect_receives_result_missed_while_disconnected() {
        let service = GenericWorkerService::<DefaultPolicy>::default();
        crate::tests::register_running_task(&service.coordinator, TASK).await;

        drop(open_sub(&service).await); // client disconnects
        tokio::task::yield_now().await;
        complete_task(&service).await;
        // coordinator evicts the subscriber
        service
            .coordinator
            .subscribers
            .get_mut(SUB)
            .unwrap()
            .last_update = SystemTime::now() - Duration::from_secs(60);
        service.coordinator.cleanup_dead_subscribers().await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert!(!service.subscribers.contains_key(SUB));

        let mut stream = open_sub(&service).await;
        let result = next_task_result(&mut stream).await;
        assert_eq!(result.task_id, TASK);
        assert_eq!(result.task_status, TaskStatus::Succeeded as i32);
    }

    /// Same, but the client returns before eviction. The new stream reuses
    /// the old handler's unacked map and still delivers the result.
    #[tokio::test(start_paused = true)]
    async fn early_reconnect_receives_result_missed_while_disconnected() {
        let service = GenericWorkerService::<DefaultPolicy>::default();
        crate::tests::register_running_task(&service.coordinator, TASK).await;

        drop(open_sub(&service).await); // client disconnects
        tokio::task::yield_now().await;
        complete_task(&service).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        let unacked = service.subscribers.get(SUB).unwrap().unacked.clone();
        assert!(!unacked.is_empty());

        let mut stream = open_sub(&service).await;
        assert!(Arc::ptr_eq(
            &unacked,
            &service.subscribers.get(SUB).unwrap().unacked
        ));
        let result = next_task_result(&mut stream).await;
        assert_eq!(result.task_id, TASK);
        assert_eq!(result.task_status, TaskStatus::Succeeded as i32);
    }
}
