//! Exercise the worker loop against a coordinator that disappears after registration.

use super::*;
use std::convert::Infallible;
use std::task::{Context, Poll};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::time::timeout;
use tonic::body::Body;
use tonic::codegen::{http, BoxFuture, Service};
use tonic::server::NamedService;
use tonic::transport::{server::TcpIncoming, Server};
use tonic::Status;

#[derive(Clone, Default)]
struct DisconnectingCoordinator {
    stall_reconnect: bool,
    opens: Arc<AtomicUsize>,
    reporting: Arc<Notify>,
    release_report: Arc<Notify>,
    reconnecting: Arc<Notify>,
    closing: Arc<Notify>,
}

impl NamedService for DisconnectingCoordinator {
    const NAME: &'static str = "worker.WorkerService";
}

impl Service<http::Request<Body>> for DisconnectingCoordinator {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        match request.uri().path() {
            "/worker.WorkerService/Open" => {
                // Let one reconnect fail before requesting shutdown on the retry.
                if self.opens.fetch_add(1, Ordering::SeqCst) > 0 {
                    self.reconnecting.notify_one();
                    if self.stall_reconnect {
                        return Box::pin(std::future::pending());
                    }
                }
            }
            "/worker.WorkerService/Close" => self.closing.notify_one(),
            "/worker.WorkerService/CompleteTask" => {
                self.reporting.notify_one();
                let release = self.release_report.clone();
                return Box::pin(async move {
                    release.notified().await;
                    // The restarted coordinator has forgotten this task.
                    Ok(Status::not_found("unknown task").into_http())
                });
            }
            _ => {}
        }
        Box::pin(async { Ok(Status::unavailable("coordinator shutting down").into_http()) })
    }
}

enum Workload {
    Idle,
    DelayedReport,
    StalledReport,
}

#[tokio::test]
async fn idle_worker_shuts_down_during_repeated_reconnect_failures() {
    assert_shutdown(DisconnectingCoordinator::default(), Workload::Idle).await;
}

#[tokio::test]
async fn idle_worker_shuts_down_during_a_stalled_reconnect() {
    assert_shutdown(
        DisconnectingCoordinator {
            stall_reconnect: true,
            ..Default::default()
        },
        Workload::Idle,
    )
    .await;
}

#[tokio::test]
async fn disconnect_does_not_cut_short_an_in_flight_report() {
    assert_shutdown(DisconnectingCoordinator::default(), Workload::DelayedReport).await;
}

#[tokio::test]
async fn disconnected_worker_reaches_drain_timeout_with_a_stalled_report() {
    assert_shutdown(DisconnectingCoordinator::default(), Workload::StalledReport).await;
}

async fn assert_shutdown(coordinator: DisconnectingCoordinator, workload: Workload) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = NodeConfig {
        worker_type: WorkerType::Cpu,
        coordinator_rpc: format!("http://{}", listener.local_addr().unwrap()),
        ..NodeConfig::default()
    };
    if matches!(workload, Workload::StalledReport) {
        config.drain_timeout = Duration::from_secs(1);
    }
    let drain_timeout = config.drain_timeout;
    let server = tokio::spawn(
        Server::builder()
            .add_service(coordinator.clone())
            .serve_with_incoming(TcpIncoming::from(listener)),
    );
    let client = WorkerServiceClient::new(
        config.coordinator_rpc.clone(),
        config.worker_id.clone(),
        config.worker_type,
        None,
        None,
    )
    .await
    .unwrap();
    let token = CancellationToken::new();
    // End the delivery stream just as the coordinator goes away.
    let (tx, channel) = tokio::sync::mpsc::unbounded_channel();
    let has_task = !matches!(workload, Workload::Idle);
    if has_task {
        let task = proto::WorkerTask {
            task_id: "in-flight".into(),
            data: Some(TaskData::default()),
            ..Default::default()
        };
        tx.send(proto::ServerMessage {
            message: Some(server_message::Message::NewTask(task)),
        })
        .unwrap();
    }
    drop(tx);
    let mut worker = tokio::spawn(run_worker_loop(
        config,
        token.clone(),
        client,
        channel,
        |_| {
            tokio::spawn(async {
                (
                    proto::TaskStatus::Succeeded,
                    Some(TaskMetadata { gpu_ms: None }),
                )
            })
        },
    ));

    tokio::select! {
        result = &mut worker => panic!("worker exited before reconnecting: {result:?}"),
        result = timeout(Duration::from_secs(5), coordinator.reconnecting.notified()) => {
            result.expect("worker never retried Open");
        }
    }
    if has_task {
        timeout(Duration::from_secs(3), coordinator.reporting.notified())
            .await
            .expect("worker never reported the task");
    }
    let shutdown_requested = Instant::now();
    token.cancel();
    timeout(Duration::from_secs(3), coordinator.closing.notified())
        .await
        .expect("reconnect starved shutdown");
    let attempts_at_close = coordinator.opens.load(Ordering::SeqCst);
    if matches!(workload, Workload::DelayedReport) {
        assert!(
            timeout(Duration::from_secs(4), &mut worker).await.is_err(),
            "the worker abandoned the report after the idle grace period"
        );
        coordinator.release_report.notify_one();
    }
    // A stalled report stays pending. Allow a full five-second watchdog period
    // for the worker to observe the drain deadline.
    timeout(Duration::from_secs(6), worker)
        .await
        .expect("unavailable coordinator blocked shutdown")
        .unwrap()
        .unwrap();
    if matches!(workload, Workload::StalledReport) {
        assert!(
            shutdown_requested.elapsed() >= drain_timeout,
            "worker abandoned the pending report before the drain deadline"
        );
    }
    assert_eq!(coordinator.opens.load(Ordering::SeqCst), attempts_at_close);
    server.abort();
}
