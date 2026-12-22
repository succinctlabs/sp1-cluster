use super::*;
use std::convert::Infallible;
use std::task::{Context, Poll};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, Notify};
use tokio::time::timeout;
use tonic::body::Body;
use tonic::codegen::{http, BoxFuture, Service};
use tonic::server::NamedService;
use tonic::transport::{server::TcpIncoming, Server};
use tonic::Status;

const LIMIT: Duration = Duration::from_secs(3);

#[derive(Clone, Default)]
struct Coordinator {
    stall_open: bool,
    stall_close: bool,
    opens: Arc<AtomicUsize>,
    opening: Arc<Notify>,
    closing: Arc<Notify>,
    failing: Arc<Notify>,
    completing: Arc<Notify>,
    release: Arc<Notify>,
}

impl NamedService for Coordinator {
    const NAME: &'static str = "worker.WorkerService";
}

impl Service<http::Request<Body>> for Coordinator {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        match request.uri().path() {
            "/worker.WorkerService/Open" => {
                self.opens.fetch_add(1, Ordering::SeqCst);
                self.opening.notify_one();
                if self.stall_open {
                    return Box::pin(std::future::pending());
                }
                return Box::pin(async { Ok(Status::unavailable("offline").into_http()) });
            }
            "/worker.WorkerService/Close" => {
                self.closing.notify_one();
                if self.stall_close {
                    return Box::pin(std::future::pending());
                }
            }
            "/worker.WorkerService/FailTask" => {
                self.failing.notify_one();
                return Box::pin(std::future::pending());
            }
            "/worker.WorkerService/CompleteTask" => {
                self.completing.notify_one();
                let release = self.release.clone();
                return Box::pin(async move {
                    release.notified().await;
                    Ok(Status::not_found("unknown task").into_http())
                });
            }
            _ => {}
        }
        Box::pin(async { Ok(Status::not_found("unknown worker").into_http()) })
    }
}

impl Coordinator {
    async fn connect(&self) -> (NodeConfig, WorkerServiceClient) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = NodeConfig {
            worker_type: WorkerType::Cpu,
            coordinator_rpc: format!("http://{}", listener.local_addr().unwrap()),
            ..NodeConfig::default()
        };
        tokio::spawn(
            Server::builder()
                .add_service(self.clone())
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
        (config, client)
    }
}

async fn wait_for(event: &Notify) {
    timeout(LIMIT, event.notified()).await.unwrap();
}

fn succeed(_: proto::WorkerTask) -> JoinHandle<(proto::TaskStatus, Option<TaskMetadata>)> {
    tokio::spawn(async {
        (
            proto::TaskStatus::Succeeded,
            Some(TaskMetadata { gpu_ms: None }),
        )
    })
}

fn send_task(tx: &mpsc::UnboundedSender<proto::ServerMessage>) {
    tx.send(proto::ServerMessage {
        message: Some(server_message::Message::NewTask(proto::WorkerTask {
            data: Some(TaskData::default()),
            ..Default::default()
        })),
    })
    .unwrap();
}

#[tokio::test]
async fn startup_can_be_cancelled_during_open() {
    let coordinator = Coordinator {
        stall_open: true,
        ..Default::default()
    };
    let (_, client) = coordinator.connect().await;
    let token = CancellationToken::new();
    let opening = open_until_cancelled(&client, &token);
    tokio::pin!(opening);
    tokio::select! {
        _ = &mut opening => panic!("stalled Open returned"),
        result = timeout(LIMIT, coordinator.opening.notified()) => result.unwrap(),
    }
    token.cancel();
    assert!(timeout(LIMIT, opening).await.unwrap().is_none());
}

#[tokio::test]
async fn repeated_reconnect_failures_do_not_starve_shutdown() {
    let coordinator = Coordinator::default();
    let (config, client) = coordinator.connect().await;
    let token = CancellationToken::new();
    let (tx, channel) = mpsc::unbounded_channel();
    drop(tx);
    let worker = tokio::spawn(run_worker_loop(
        config,
        token.clone(),
        client,
        channel,
        Arc::default(),
        |_| unreachable!(),
    ));
    for _ in 0..2 {
        wait_for(&coordinator.opening).await;
    }
    token.cancel();
    wait_for(&coordinator.closing).await;
    timeout(LIMIT, worker).await.unwrap().unwrap().unwrap();
}

#[tokio::test]
async fn blocked_open_does_not_starve_task_timeout_or_drain_deadline() {
    let coordinator = Coordinator {
        stall_open: true,
        stall_close: true,
        ..Default::default()
    };
    let (mut config, client) = coordinator.connect().await;
    config.task_timeout = Duration::ZERO;
    config.drain_timeout = Duration::from_millis(300);
    let token = CancellationToken::new();
    let (tx, channel) = mpsc::unbounded_channel();
    send_task(&tx);
    drop(tx);
    let worker = tokio::spawn(run_worker_loop(
        config,
        token.clone(),
        client,
        channel,
        Arc::default(),
        |_| tokio::spawn(std::future::pending()),
    ));
    wait_for(&coordinator.opening).await;
    wait_for(&coordinator.failing).await;
    token.cancel();
    wait_for(&coordinator.closing).await;
    timeout(LIMIT, worker).await.unwrap().unwrap().unwrap();
    assert_eq!(coordinator.opens.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn disconnect_during_drain_preserves_completion_without_reopening() {
    let coordinator = Coordinator::default();
    let (config, client) = coordinator.connect().await;
    let token = CancellationToken::new();
    let (tx, channel) = mpsc::unbounded_channel();
    send_task(&tx);
    let tasks = Arc::new(DashMap::new());
    let worker = tokio::spawn(run_worker_loop(
        config,
        token.clone(),
        client,
        channel,
        tasks.clone(),
        succeed,
    ));
    wait_for(&coordinator.completing).await;
    let cancelled = tasks
        .get(&(String::new(), String::new()))
        .unwrap()
        .attempt
        .cancelled
        .clone();
    token.cancel();
    wait_for(&coordinator.closing).await;
    tx.send(proto::ServerMessage {
        message: Some(server_message::Message::CancelTask(Default::default())),
    })
    .unwrap();
    drop(tx);
    timeout(LIMIT, cancelled.cancelled()).await.unwrap();
    assert!(!worker.is_finished());
    coordinator.release.notify_one();
    timeout(LIMIT, worker).await.unwrap().unwrap().unwrap();
    assert_eq!(coordinator.opens.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn blocked_panic_failure_keeps_ownership_until_cancel_and_accepts_redelivery() {
    let coordinator = Coordinator::default();
    let (config, client) = coordinator.connect().await;
    let token = CancellationToken::new();
    let (tx, channel) = mpsc::unbounded_channel();
    let tasks = Arc::new(DashMap::new());
    let key = (String::new(), String::new());
    let reporter = tokio::spawn(async { panic!("reporter panic") });
    while !reporter.is_finished() {
        tokio::task::yield_now().await;
    }
    tasks.insert(
        key.clone(),
        ActiveTask {
            data: TaskData::default(),
            started_at: Instant::now(),
            work: tokio::spawn(std::future::ready(())).abort_handle(),
            reporter: Some(reporter),
            attempt: Arc::default(),
        },
    );
    let worker = tokio::spawn(run_worker_loop(
        config,
        token.clone(),
        client,
        channel,
        tasks.clone(),
        succeed,
    ));
    wait_for(&coordinator.failing).await;
    assert!(tasks.contains_key(&key));
    tx.send(proto::ServerMessage {
        message: Some(server_message::Message::CancelTask(Default::default())),
    })
    .unwrap();
    send_task(&tx);
    wait_for(&coordinator.completing).await;
    coordinator.release.notify_one();
    token.cancel();
    timeout(LIMIT, worker).await.unwrap().unwrap().unwrap();
    assert!(tasks.is_empty());
}
