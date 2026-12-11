use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use sp1_cluster_api::ApiConfig;
use sp1_cluster_artifact::redis::RedisArtifactClient;
use sp1_cluster_artifact::s3::{S3ArtifactClient, S3DownloadMode};
use sp1_cluster_artifact::{ArtifactClient, CompressedUpload};
use sp1_cluster_common::auth::{
    AuthChannel, AuthConfig, BearerInterceptor, REQUIRED_ENV, TOKEN_ENV,
};
use sp1_cluster_common::client::ClusterServiceClient;
use sp1_cluster_common::proto::worker_service_client::WorkerServiceClient as RawCoordinatorClient;
use sp1_cluster_common::proto::WorkerType;
use sp1_cluster_coordinator::config::Settings as CoordinatorSettings;
use sp1_cluster_coordinator::policy::balanced::BalancedPolicy;
use sp1_cluster_coordinator::server::start_coordinator_server_custom;
use sp1_cluster_network_gateway::auth::AuthMode;
use sp1_cluster_network_gateway::config::Config as GatewayConfig;
use tokio::process::Child;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tonic::transport::Channel;

use crate::{env, utils};

/// Every server requires this token, so each test proves its clients send it.
pub const TEST_TOKEN: &str = "test-cluster-token";

fn test_auth() -> AuthConfig {
    AuthConfig {
        token: Some(TEST_TOKEN.to_string()),
        required: true,
    }
}

/// Listen addresses for the in-process components, on OS-assigned free ports so the
/// cluster can't collide with whatever else is listening on the machine. Allocated once
/// per cluster and stable for its lifetime: component restarts re-bind the same port.
#[derive(Debug, Clone)]
pub struct ClusterAddrs {
    pub gateway_grpc: String,
    pub gateway_http: String,
    pub api_http: String,
    pub api_grpc: String,
    pub coordinator: String,
    pub coordinator_metrics: String,
}

impl ClusterAddrs {
    fn allocate() -> Result<Self> {
        let listeners: Vec<std::net::TcpListener> = (0..6)
            .map(|_| std::net::TcpListener::bind(("127.0.0.1", 0)))
            .collect::<std::io::Result<_>>()
            .context("allocating free ports")?;
        let mut addrs = listeners
            .iter()
            .map(|l| l.local_addr().map(|a| a.to_string()))
            .collect::<std::io::Result<Vec<_>>>()
            .context("reading allocated ports")?
            .into_iter();
        let mut next = move || addrs.next().expect("six listeners bound");
        Ok(Self {
            gateway_grpc: next(),
            gateway_http: next(),
            api_http: next(),
            api_grpc: next(),
            coordinator: next(),
            coordinator_metrics: next(),
        })
    }
}

/// How long `start()` waits for all requested workers to register with the coordinator.
/// The timeout is long because, in `SP1_CLUSTER_CPU_ONLY` builds, CPU nodes download the
/// Groth16 and PLONK circuit artifacts before they connect.
const WORKER_READY_TIMEOUT: Duration = Duration::from_mins(30);

/// Marker bound for everything the cluster needs from an artifact store.
pub trait StoreClient: ArtifactClient + CompressedUpload + Clone {}
impl<T: ArtifactClient + CompressedUpload + Clone> StoreClient for T {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoordinatorKind {
    Prover,
    ExecuteOnly,
}

type RespawnFn = Box<dyn Fn(CancellationToken) -> JoinHandle<()> + Send + Sync>;

struct Component {
    token: CancellationToken,
    /// None once the task has been awaited to completion (a JoinHandle must not be
    /// polled again after it resolves).
    handle: Option<JoinHandle<()>>,
    /// Re-create this component under a fresh child token (restart scenarios).
    respawn: RespawnFn,
}

pub struct ClusterBuilder {
    coordinator: CoordinatorKind,
    process_isolated_coordinator: bool,
    cpu_nodes: usize,
    gpu_nodes: usize,
    worker_heartbeat_timeout_secs: u64,
}

pub struct Cluster<A: StoreClient> {
    pub root: CancellationToken,
    pub addrs: ClusterAddrs,
    components: HashMap<String, Component>,
    coordinator_process: Option<CoordinatorProcess>,
    artifact_client: A,
    _artifact_container_handle: ArtifactContainerHandle,
    _postgres: env::Postgres,
}

struct CoordinatorProcess {
    settings: CoordinatorSettings,
    child: Option<Child>,
}

#[allow(unused)]
pub enum ArtifactContainerHandle {
    Redis(env::Redis),
    Minio(env::Minio),
}

impl Cluster<RedisArtifactClient> {
    pub fn builder() -> ClusterBuilder {
        ClusterBuilder {
            coordinator: CoordinatorKind::Prover,
            process_isolated_coordinator: false,
            cpu_nodes: 0,
            gpu_nodes: 0,
            worker_heartbeat_timeout_secs:
                sp1_cluster_coordinator::DEFAULT_WORKER_HEARTBEAT_TIMEOUT,
        }
    }

    pub fn standard() -> ClusterBuilder {
        Self::builder().cpu_nodes(1).gpu_nodes(1)
    }
}

impl<A: StoreClient> Cluster<A> {
    pub fn gateway_rpc_url(&self) -> String {
        format!("http://{}", self.addrs.gateway_grpc)
    }

    pub fn artifact_client(&self) -> A {
        self.artifact_client.clone()
    }

    pub async fn api_client(&self) -> Result<ClusterServiceClient> {
        ClusterServiceClient::new(
            format!("http://{}", self.addrs.api_grpc),
            Some(TEST_TOKEN.to_string()),
        )
        .await
        .map_err(|e| anyhow!("failed to connect to cluster api: {e}"))
    }

    pub async fn coordinator_client(&self) -> Result<RawCoordinatorClient<AuthChannel>> {
        let channel = Channel::from_shared(format!("http://{}", self.addrs.coordinator))?
            .connect()
            .await
            .context("failed to connect to coordinator")?;
        let interceptor = BearerInterceptor::new(Some(TEST_TOKEN))?;
        Ok(RawCoordinatorClient::with_interceptor(channel, interceptor))
    }

    /// Abruptly kill and reap the coordinator child, then start a fresh child with the
    /// same listen addresses and API.
    pub async fn crash_and_restart_coordinator_process(&mut self) -> Result<()> {
        let process = self
            .coordinator_process
            .as_mut()
            .context("coordinator is not running as a child process")?;
        let mut child = process
            .child
            .take()
            .context("coordinator child is not running")?;
        let pid = child.id();
        if let Some(status) = child
            .try_wait()
            .context("check coordinator child before SIGKILL")?
        {
            anyhow::bail!("coordinator child {pid:?} exited unexpectedly before crash: {status}");
        }
        child.start_kill().context("SIGKILL coordinator child")?;
        let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
            .await
            .context("timed out waiting for killed coordinator child")?
            .context("wait for killed coordinator child")?;
        if status.success() {
            anyhow::bail!("coordinator child {pid:?} exited successfully after SIGKILL");
        }
        tracing::info!("coordinator child {pid:?} exited after SIGKILL: {status}");
        let child = spawn_coordinator_process(&process.settings)?;
        tracing::info!("restarted coordinator child {:?}", child.id());
        process.child = Some(child);
        Ok(())
    }

    /// Whether a component with this name was spawned (e.g. "gpu-node-0" exists only
    /// when the cluster actually started gpu nodes).
    pub fn has_component(&self, name: &str) -> bool {
        self.components.contains_key(name)
    }

    /// Crash a component: abort its task. Futures drop, TCP connections close, the
    /// coordinator's heartbeat cleanup eventually notices (worker components).
    pub fn kill(&mut self, name: &str) -> Result<()> {
        let c = self
            .components
            .get(name)
            .ok_or_else(|| anyhow!("unknown component {name}"))?;
        tracing::info!("killing component {name} (abort)");
        if let Some(handle) = c.handle.as_ref() {
            handle.abort();
        }
        Ok(())
    }

    /// Gracefully stop a component: cancel its token and await its task. The component
    /// stays registered, so `restart` can bring it back.
    pub async fn stop(&mut self, name: &str) -> Result<()> {
        let c = self
            .components
            .get_mut(name)
            .ok_or_else(|| anyhow!("unknown component {name}"))?;
        tracing::info!("stopping component {name} (cancel + await)");
        c.token.cancel();
        if let Some(handle) = c.handle.take() {
            let _ = tokio::time::timeout(Duration::from_mins(1), handle).await;
        }
        Ok(())
    }

    /// Restart a component (after `kill` or `stop`, or live): cancel/abort the old task,
    /// then respawn it with the same config on a fresh child token.
    pub async fn restart(&mut self, name: &str) -> Result<()> {
        let c = self
            .components
            .get_mut(name)
            .ok_or_else(|| anyhow!("unknown component {name}"))?;
        tracing::info!("restarting component {name}");
        c.token.cancel();
        if let Some(mut handle) = c.handle.take() {
            if tokio::time::timeout(Duration::from_secs(30), &mut handle)
                .await
                .is_err()
            {
                tracing::warn!("component {name} did not stop within 30s; aborting");
                handle.abort();
                let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
            }
        }
        let token = self.root.child_token();
        c.handle = Some((c.respawn)(token.clone()));
        c.token = token;
        Ok(())
    }

    /// Shut the whole cluster down: cancel root, await every component (bounded).
    pub async fn shutdown(mut self) {
        self.root.cancel();
        if let Some(mut process) = self.coordinator_process.take() {
            if let Some(mut child) = process.child.take() {
                let _ = child.kill().await;
            }
        }
        for (name, c) in self.components.drain() {
            let Some(handle) = c.handle else { continue };
            match tokio::time::timeout(Duration::from_mins(1), handle).await {
                Ok(_) => tracing::info!("component {name} exited"),
                Err(_) => tracing::warn!("component {name} did not exit within 60s"),
            }
        }
    }

    /// Poll coordinator GetStats until at least (cpu, gpu) workers are registered.
    pub async fn wait_for_workers(&self, cpu: u32, gpu: u32, timeout: Duration) -> Result<()> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Ok(mut client) = self.coordinator_client().await {
                if let Ok(stats) = client.get_stats(tonic::Request::new(())).await {
                    let stats = stats.into_inner();
                    if stats.cpu_workers >= cpu && stats.gpu_workers >= gpu {
                        tracing::info!(
                            "workers ready: {} cpu, {} gpu",
                            stats.cpu_workers,
                            stats.gpu_workers
                        );
                        return Ok(());
                    }
                    tracing::info!(
                        "waiting for workers: have {}/{} cpu, {}/{} gpu",
                        stats.cpu_workers,
                        cpu,
                        stats.gpu_workers,
                        gpu
                    );
                }
            }
            if tokio::time::Instant::now() >= deadline {
                anyhow::bail!("timed out waiting for {cpu} cpu / {gpu} gpu workers");
            }
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                _ = self.root.cancelled() => {
                    anyhow::bail!(
                        "cluster root cancelled while waiting for workers \
                         (component startup failure — see error logs above)"
                    );
                }
            }
        }
    }
}

impl ClusterBuilder {
    pub fn coordinator(mut self, kind: CoordinatorKind) -> Self {
        self.coordinator = kind;
        self
    }

    /// Run the coordinator in a real child process so crash tests drop all sockets and memory.
    pub fn process_isolated_coordinator(mut self) -> Self {
        self.process_isolated_coordinator = true;
        self
    }

    pub fn cpu_nodes(mut self, n: usize) -> Self {
        self.cpu_nodes = n;
        self
    }

    /// Shorten the dead-worker heartbeat timeout (worker-death scenarios shouldn't idle 30s).
    pub fn worker_heartbeat_timeout_secs(mut self, secs: u64) -> Self {
        self.worker_heartbeat_timeout_secs = secs;
        self
    }

    pub fn gpu_nodes(mut self, n: usize) -> Self {
        self.gpu_nodes = n;
        self
    }

    /// Start with the redis artifact store (the default everywhere but `s3-artifacts`).
    pub async fn start(self) -> Result<Cluster<RedisArtifactClient>> {
        let root = CancellationToken::new();
        let (redis, postgres) = tokio::try_join!(
            env::Redis::start(root.clone()),
            env::Postgres::start(root.clone()),
        )?;
        let artifact_client =
            RedisArtifactClient::new(vec![redis.addr().into()], env::REDIS_POOL_MAX_SIZE);
        let redis_nodes = Some(vec![redis.addr().to_string()]);
        self.boot(
            root,
            ArtifactContainerHandle::Redis(redis),
            postgres,
            artifact_client,
            "redis",
            redis_nodes,
        )
        .await
    }

    /// Start with a MinIO-backed S3 artifact store (`s3-artifacts` scenario). The AWS SDK
    /// is pointed at MinIO via standard env vars — safe because every scenario runs in its
    /// own process.
    pub async fn start_s3(self) -> Result<Cluster<S3ArtifactClient>> {
        let root = CancellationToken::new();
        let (minio, postgres) = tokio::try_join!(
            env::Minio::start(root.clone()),
            env::Postgres::start(root.clone()),
        )?;
        std::env::set_var("AWS_ENDPOINT_URL", minio.addr());
        std::env::set_var("AWS_ACCESS_KEY_ID", minio.user());
        std::env::set_var("AWS_SECRET_ACCESS_KEY", minio.password());
        std::env::set_var("AWS_REGION", "us-east-1");
        std::env::set_var("AWS_S3_FORCE_PATH_STYLE", "1");

        let s3_dl_mode = S3DownloadMode::AwsSDK(
            S3ArtifactClient::create_s3_sdk_download_client("us-east-1".to_string()).await,
        );
        let artifact_client = S3ArtifactClient::new(
            "us-east-1".to_string(),
            minio.bucket().to_string(),
            32,
            s3_dl_mode,
        )
        .await;
        artifact_client
            .sdk_client
            .create_bucket()
            .bucket(minio.bucket())
            .send()
            .await
            .context("create minio bucket")?;

        self.boot(
            root,
            ArtifactContainerHandle::Minio(minio),
            postgres,
            artifact_client,
            "s3",
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn boot<A: StoreClient>(
        self,
        root: CancellationToken,
        artifact_container_handle: ArtifactContainerHandle,
        postgres: env::Postgres,
        artifact_client: A,
        artifact_store_name: &str,
        gateway_redis_nodes: Option<Vec<String>>,
    ) -> Result<Cluster<A>> {
        let mut components: HashMap<String, Component> = HashMap::new();
        let addrs = ClusterAddrs::allocate()?;

        // api
        {
            let postgres_uri = postgres.addr().to_string();
            let (http_addr, grpc_addr) = (addrs.api_http.clone(), addrs.api_grpc.clone());
            let respawn = component_factory("api", root.clone(), move |token| {
                let config = ApiConfig {
                    http_addr: http_addr.clone(),
                    grpc_addr: grpc_addr.clone(),
                    postgres_uri: postgres_uri.clone(),
                    postgres_auto_migrate: true,
                    auth: test_auth(),
                };
                async move {
                    sp1_cluster_api::run(config, token)
                        .await
                        .map_err(|e| anyhow!("api exited: {e:?}"))
                }
            });
            insert_component(&mut components, &root, "api", respawn);
        }
        utils::wait_for_tcp(&addrs.api_grpc, "api gRPC").await?;

        // coordinator
        let coordinator_settings = CoordinatorSettings {
            addr: addrs.coordinator.clone(),
            cluster_rpc: format!("http://{}", addrs.api_grpc),
            metrics_addr: addrs.coordinator_metrics.clone(),
            disable_proof_status_update: false,
            execute_only_mode: self.coordinator == CoordinatorKind::ExecuteOnly,
            worker_heartbeat_timeout_secs: self.worker_heartbeat_timeout_secs,
            auth: test_auth(),
        };
        let coordinator_process = if self.process_isolated_coordinator {
            let child = spawn_coordinator_process(&coordinator_settings)?;
            tracing::info!("started coordinator child {:?}", child.id());
            Some(CoordinatorProcess {
                child: Some(child),
                settings: coordinator_settings,
            })
        } else {
            let settings = coordinator_settings;
            let respawn = component_factory("coordinator", root.clone(), move |token| {
                let settings = settings.clone();
                async move {
                    let (_coordinator, fut) =
                        start_coordinator_server_custom::<BalancedPolicy>(settings, token)
                            .await
                            .map_err(|e| anyhow!("coordinator startup failed: {e}"))?;
                    fut.await
                        .map_err(|e| anyhow!("coordinator server exited: {e:?}"))
                }
            });
            insert_component(&mut components, &root, "coordinator", respawn);
            None
        };
        utils::wait_for_tcp(&addrs.coordinator, "coordinator gRPC").await?;

        // gateway
        {
            let config = GatewayConfig {
                grpc_addr: addrs.gateway_grpc.clone(),
                http_addr: addrs.gateway_http.clone(),
                public_http_url: format!("http://{}", addrs.gateway_http),
                cluster_rpc: format!("http://{}", addrs.api_grpc),
                cluster_access_token: Some(TEST_TOKEN.to_string()),
                artifact_store: artifact_store_name.to_string(),
                s3_bucket: None,
                s3_region: None,
                s3_concurrency: 32,
                redis_nodes: gateway_redis_nodes,
                redis_pool_max_size: env::REDIS_POOL_MAX_SIZE,
                balance_amount: None,
                auth_mode: AuthMode::None,
                auth_allowlist: None,
                program_store: "memory".to_string(),
                program_store_dir: None,
            };
            let client = artifact_client.clone();
            let respawn = component_factory("gateway", root.clone(), move |token| {
                let config = config.clone();
                let client = client.clone();
                async move {
                    sp1_cluster_network_gateway::run_with_shutdown(config, client, token)
                        .await
                        .map_err(|e| anyhow!("gateway exited: {e:?}"))
                }
            });
            insert_component(&mut components, &root, "gateway", respawn);
        }
        utils::wait_for_tcp(&addrs.gateway_grpc, "gateway gRPC").await?;

        // nodes
        let coordinator_rpc = format!("http://{}", addrs.coordinator);
        for i in 0..self.cpu_nodes {
            spawn_node(
                &mut components,
                &root,
                &artifact_client,
                format!("cpu-node-{i}"),
                WorkerType::Cpu,
                coordinator_rpc.clone(),
            );
        }

        // Single source of truth for the gpu node count: the same value drives the
        // spawns below AND the worker-ready wait, so a cpu-only build never waits for
        // gpu workers that were skipped.
        let gpu_nodes = if option_env!("SP1_CLUSTER_CPU_ONLY").is_none() {
            self.gpu_nodes
        } else {
            tracing::info!(
                "SP1_CLUSTER_CPU_ONLY is set. Ignoring {} GPU node(s)",
                self.gpu_nodes
            );
            0
        };
        for i in 0..gpu_nodes {
            spawn_node(
                &mut components,
                &root,
                &artifact_client,
                format!("gpu-node-{i}"),
                WorkerType::Gpu,
                coordinator_rpc.clone(),
            );
        }

        let cluster = Cluster {
            root,
            addrs,
            components,
            coordinator_process,
            _artifact_container_handle: artifact_container_handle,
            _postgres: postgres,
            artifact_client,
        };
        cluster
            .wait_for_workers(
                self.cpu_nodes as u32,
                gpu_nodes as u32,
                WORKER_READY_TIMEOUT,
            )
            .await?;
        Ok(cluster)
    }
}

fn spawn_coordinator_process(settings: &CoordinatorSettings) -> Result<Child> {
    let exe = std::env::current_exe().context("resolve test-cluster executable")?;
    tokio::process::Command::new(exe)
        .arg("__coordinator-child")
        .env("COORDINATOR_ADDR", &settings.addr)
        .env("COORDINATOR_CLUSTER_RPC", &settings.cluster_rpc)
        .env("COORDINATOR_METRICS_ADDR", &settings.metrics_addr)
        .env(
            "COORDINATOR_DISABLE_PROOF_STATUS_UPDATE",
            settings.disable_proof_status_update.to_string(),
        )
        .env(
            "COORDINATOR_EXECUTE_ONLY_MODE",
            settings.execute_only_mode.to_string(),
        )
        .env(
            "COORDINATOR_WORKER_HEARTBEAT_TIMEOUT_SECS",
            settings.worker_heartbeat_timeout_secs.to_string(),
        )
        .env(TOKEN_ENV, TEST_TOKEN)
        // The prefixed variable wins. Set it so a developer's env cannot change the token.
        .env(format!("COORDINATOR_{TOKEN_ENV}"), TEST_TOKEN)
        .env(REQUIRED_ENV, "true")
        .kill_on_drop(true)
        .spawn()
        .context("spawn coordinator child process")
}

fn spawn_node<A: StoreClient>(
    components: &mut HashMap<String, Component>,
    root: &CancellationToken,
    artifact_client: &A,
    name: String,
    worker_type: WorkerType,
    coordinator_rpc: String,
) {
    let client = artifact_client.clone();
    let worker_id = format!("test-cluster-{name}");
    let respawn = component_factory(&name.clone(), root.clone(), move |token| {
        let client = client.clone();
        let worker_id = worker_id.clone();
        let coordinator_rpc = coordinator_rpc.clone();
        async move {
            sp1_cluster_node::run(
                sp1_cluster_node::config::NodeConfig {
                    worker_id,
                    worker_type,
                    coordinator_rpc,
                    cluster_access_token: Some(TEST_TOKEN.to_string()),
                    ..Default::default()
                },
                client,
                token,
                None,
            )
            .await
            .map_err(|e| anyhow!("node exited: {e:?}"))
        }
    });
    insert_component(components, root, &name, respawn);
}

/// Build a respawn factory for a component: each call spawns the component's future under
/// the given token, wrapped so an Err cancels the cluster root (fail-fast).
fn component_factory<F, Fut>(name: &str, root: CancellationToken, make: F) -> RespawnFn
where
    F: Fn(CancellationToken) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<()>> + Send + 'static,
{
    let name = name.to_string();
    let make = Arc::new(make);
    Box::new(move |token: CancellationToken| {
        let name = name.clone();
        let root = root.clone();
        let fut = (make.clone())(token);
        tokio::spawn(async move {
            match fut.await {
                Ok(()) => tracing::info!("component {name} exited cleanly"),
                Err(e) => {
                    tracing::error!("component {name} failed: {e:?}");
                    root.cancel();
                }
            }
        })
    })
}

fn insert_component(
    components: &mut HashMap<String, Component>,
    root: &CancellationToken,
    name: &str,
    respawn: RespawnFn,
) {
    let token = root.child_token();
    let handle = respawn(token.clone());
    components.insert(
        name.to_string(),
        Component {
            token,
            handle: Some(handle),
            respawn,
        },
    );
}
