pub mod balanced;
pub mod default;

use std::{
    fmt::Debug,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use sp1_cluster_common::proto::{self, TaskStatus, TaskType, WorkerType};
use tokio::sync::OwnedRwLockWriteGuard;
use tonic::Status;

use crate::{estimate_duration, Coordinator, CoordinatorState, GpuAttempt, Proof, Task, Worker};

// Concrete metadata types that all policies use
use serde::{de::DeserializeOwned, Deserialize, Serialize};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TaskMetadata {
    #[serde(default, deserialize_with = "deserialize_gpu_ms")]
    pub gpu_ms: u64,
}

/// Deserializes a GPU time value that may be either a number or null.
/// The worker sends gpu_ms as Option<u64>, so the JSON value can be null
/// when no GPU time was recorded. This function treats null as 0.
fn deserialize_gpu_ms<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Option::<u64>::deserialize(deserializer).map(|opt| opt.unwrap_or(0))
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ProofMetadata {
    pub reserved_gpu_ms: u64,
    pub on_demand_gpu_ms: u64,
}

#[async_trait::async_trait]
pub trait AssignmentPolicy: Sized + Clone + Default + Send + Sync + 'static {
    /// Extra state tracked for a proof.
    type ProofState: Clone + Default + Send + Sync + 'static;

    /// Extra state tracked for a task.
    type TaskState: Clone + Default + Send + Sync + 'static;

    /// Extra state tracked for a worker.
    type WorkerState: Clone + Default + Send + Sync + Debug + 'static;

    /// Metadata to be sent to the API when a proof completes.
    type ProofResultMetadata: Clone + Default + Serialize + DeserializeOwned + Send + Sync + 'static;

    /// Create a proof state for a new proof given a request.
    fn create_proof_state(
        state: &CoordinatorState<Self>,
        request: &proto::CreateProofRequest,
    ) -> Self::ProofState;

    /// Enqueue a task.
    fn enqueue_task(state: &mut CoordinatorState<Self>, task: Task<Self>);

    /// Update proof state after a task has completed successfully.
    fn post_task_success_update_proof(
        proof: &mut Proof<Self>,
        task_extra: &Self::TaskState,
        metadata: TaskMetadata,
    );

    /// Update global state after a task has completed successfully.
    fn post_task_success_update_state(state: &mut CoordinatorState<Self>, task_type: TaskType);

    /// Update global state after a task has completed or failed.
    fn post_task_update_state(
        state: &mut CoordinatorState<Self>,
        proof_extra: Self::ProofState,
        task_id: &str,
        task_extra: Self::TaskState,
        task_weight: u32,
        proof_id: &str,
        task_type: TaskType,
    );

    /// Get debug info for `Self::ProofState`.
    fn debug_proof(proof: &Self::ProofState) -> &str;

    /// Update worker state after it has no more tasks.
    fn post_worker_empty(state: &mut CoordinatorState<Self>, worker: Worker<Self>) -> Worker<Self>;

    /// Get metadata for a task to be sent to the worker (optional - returns empty string by default).
    fn get_task_input_metadata(_state: &CoordinatorState<Self>, _task: &Task<Self>) -> String {
        String::new()
    }

    /// Assign tasks to workers.
    async fn assign_tasks(
        coord: &Arc<Coordinator<Self>>,
        state: OwnedRwLockWriteGuard<CoordinatorState<Self>>,
    ) -> Result<(), Status>;

    /// Get metadata for a proof to be sent to the API upon proof completion.
    fn get_proof_result_metadata(proof: &Proof<Self>) -> Self::ProofResultMetadata;

    /// Get the length of the CPU queue.
    fn cpu_queue_len(state: &CoordinatorState<Self>) -> u32;

    /// Get the length of the GPU queue.
    fn gpu_queue_len(state: &CoordinatorState<Self>) -> u32;

    /// Called when a proof is deleted/removed from the coordinator.
    /// Allows policies to clean up any proof-specific state.
    fn on_proof_deleted(state: &mut CoordinatorState<Self>, proof_id: &str) {
        // Default implementation does nothing
        let _ = (state, proof_id);
    }

    /// Called periodically to print the current state of the coordinator.
    fn debug_state(state: &CoordinatorState<Self>) {
        // Default implementation does nothing extra.
        let _ = state;
    }
}

pub(super) fn dispatch_task<P: AssignmentPolicy>(
    coord: &Arc<Coordinator<P>>,
    state: &mut CoordinatorState<P>,
    task: &Task<P>,
    worker_type: WorkerType,
) -> Result<bool, Status> {
    let weight = task.data.weight;
    while let Some(worker) = state
        .workers
        .values_mut()
        .filter(|w| {
            w.is_accepting_tasks()
                && (w.worker_type == WorkerType::All || w.worker_type == worker_type)
                && w.weight
                    .checked_add(weight)
                    .is_some_and(|total| total <= w.max_weight)
        })
        .min_by_key(|w| w.next_free_time)
    {
        let start = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| Status::internal(e.to_string()))?
            .as_millis()
            .max(worker.next_free_time);
        // A failed send means the channel is closed, so the next selection skips this worker.
        if !coord.send_task(task, worker, "null") {
            continue;
        }
        let proof_id = &task.data.proof_id;
        tracing::debug!(
            "[tasks] starting task {} {} {:?} {}",
            task.id,
            worker.id,
            task.data.task_type(),
            proof_id
        );
        worker.weight += weight;
        worker.next_free_time = start + estimate_duration(task.data.task_type());
        worker.add_assignment((proof_id.clone(), task.id.clone()));
        let stored = state
            .proofs
            .get_mut(proof_id)
            .unwrap()
            .tasks
            .get_mut(&task.id)
            .unwrap();
        stored.worker = Some(worker.id.clone());
        stored.status = TaskStatus::Running;
        stored.gpu_attempts.insert(
            worker.id.clone(),
            GpuAttempt {
                on_gpu: matches!(worker.worker_type, WorkerType::Gpu | WorkerType::All),
                credited: false,
            },
        );
        return Ok(true);
    }
    Ok(false)
}
