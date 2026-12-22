use std::{cmp::Reverse, collections::BinaryHeap, sync::Arc, time::SystemTime};

use sp1_cluster_common::proto::{CreateProofRequest, TaskType, WorkerType};
use sp1_cluster_common::util::worker_type_from_task_type;
use tokio::sync::OwnedRwLockWriteGuard;
use tonic::Status;

use crate::{is_final, track_latency, Coordinator, CoordinatorState, Proof, Task, Worker};

use super::{dispatch_task, AssignmentPolicy, TaskMetadata};

#[derive(Clone, Default)]
pub struct DefaultPolicy {
    pub cpu_queue: BinaryHeap<Reverse<QueuedTask>>,
    pub gpu_queue: BinaryHeap<Reverse<QueuedTask>>,
}

impl DefaultPolicy {
    fn get_queued_task(state: &CoordinatorState<Self>, task: &Task<Self>) -> QueuedTask {
        let proof = state
            .proofs
            .get(&task.data.proof_id)
            .unwrap_or_else(|| panic!("proof {} not found", task.data.proof_id));
        let proof_created_at = proof.created_at;

        let created_at = task.created_at;
        QueuedTask {
            id: task.id.clone(),
            proof_id: task.data.proof_id.clone(),
            task_type: task.data.task_type(),
            proof_created_at,
            created_at,
        }
    }
    async fn assign_task(
        coord: &Arc<Coordinator<Self>>,
        state: &mut CoordinatorState<Self>,
        task: Task<Self>,
    ) -> Result<bool, Status> {
        let assigned = track_latency!("coordinator.assign_task", {
            let task_type = task.data.task_type();
            let worker_type = worker_type_from_task_type(task_type);

            // Do not assign WorkerType::None tasks.
            if worker_type == WorkerType::None {
                return Ok(false);
            }

            let assigned = dispatch_task(coord, state, &task, worker_type)?;
            if assigned {
                // Pop the task from the queue
                match worker_type {
                    WorkerType::Cpu => {
                        state.policy.cpu_queue.pop();
                    }
                    WorkerType::Gpu => {
                        state.policy.gpu_queue.pop();
                    }
                    _ => {}
                }
            }
            assigned
        });
        Ok(assigned)
    }
}

#[async_trait::async_trait]
impl AssignmentPolicy for DefaultPolicy {
    type ProofState = ();
    type TaskState = ();
    type WorkerState = ();
    type ProofResultMetadata = ();

    fn create_proof_state(
        _state: &CoordinatorState<Self>,
        _request: &CreateProofRequest,
    ) -> Self::ProofState {
    }

    fn enqueue_task(state: &mut CoordinatorState<Self>, task: Task<Self>) {
        let queued_task = Self::get_queued_task(state, &task);
        let worker_type = worker_type_from_task_type(task.data.task_type());
        match worker_type {
            WorkerType::Cpu => state.policy.cpu_queue.push(Reverse(queued_task)),
            WorkerType::Gpu => state.policy.gpu_queue.push(Reverse(queued_task)),
            _ => {}
        }
    }

    fn post_task_success_update_proof(
        _proof: &mut Proof<Self>,
        _task_extra: &Self::TaskState,
        _metadata: TaskMetadata,
    ) {
    }

    fn post_task_success_update_state(_state: &mut CoordinatorState<Self>, _task_type: TaskType) {}

    fn post_task_update_state(
        _state: &mut CoordinatorState<Self>,
        _proof_extra: Self::ProofState,
        _task_id: &str,
        _task_extra: Self::TaskState,
        _task_weight: u32,
        _proof_id: &str,
        _task_type: TaskType,
    ) {
    }

    fn debug_proof(_proof: &Self::ProofState) -> &str {
        ""
    }

    fn post_worker_empty(
        _state: &mut CoordinatorState<Self>,
        mut worker: Worker<Self>,
    ) -> Worker<Self> {
        worker.next_free_time = 0;
        worker.weight = 0;
        worker
    }

    async fn assign_tasks(
        coord: &Arc<Coordinator<Self>>,
        mut state: OwnedRwLockWriteGuard<CoordinatorState<Self>>,
    ) -> Result<(), Status> {
        track_latency!("assign_tasks", {
            if state.shutting_down
                || (state.policy.gpu_queue.is_empty() && state.policy.cpu_queue.is_empty())
            {
                return Ok(());
            }

            // Assign GPU tasks
            while !state.policy.gpu_queue.is_empty() {
                // Get the first task in the queue
                let queue_task = state.policy.gpu_queue.peek().unwrap();

                let task =
                    coord.get_task_internal(&state, &queue_task.0.proof_id, &queue_task.0.id);
                if task.is_none() {
                    tracing::warn!("gpu queue task {} not found", queue_task.0.id);
                    // TODO: proof cancelled?
                    state.policy.gpu_queue.pop();
                    continue;
                }
                let task = task.unwrap();
                // If the task is already finalized, remove it from the queue
                if is_final(task.status) {
                    tracing::warn!(
                        "gpu queue task is already finalized {} {}",
                        queue_task.0.proof_id,
                        queue_task.0.id
                    );
                    state.policy.gpu_queue.pop();
                    continue;
                }

                // Safely unwrap the task since we checked above
                if !Self::assign_task(coord, &mut state, task).await? {
                    // No available workers, break out of the loop
                    break;
                }
            }

            // Assign CPU tasks
            while !state.policy.cpu_queue.is_empty() {
                // Get the first task in the queue
                let queue_task = state.policy.cpu_queue.peek().unwrap();

                let task =
                    coord.get_task_internal(&state, &queue_task.0.proof_id, &queue_task.0.id);
                if task.is_none() {
                    tracing::warn!("cpu queue task {} not found", queue_task.0.id);
                    // TODO: proof cancelled?
                    state.policy.cpu_queue.pop();
                    continue;
                }
                let task = task.unwrap();
                // If the task is already finalized, remove it from the queue
                if is_final(task.status) {
                    tracing::warn!(
                        "cpu queue task is already finalized {} {}",
                        queue_task.0.proof_id,
                        queue_task.0.id
                    );
                    state.policy.cpu_queue.pop();
                    continue;
                }

                // Safely unwrap the task since we checked above
                if !Self::assign_task(coord, &mut state, task).await? {
                    // No available workers, break out of the loop
                    break;
                }
            }

            Ok(())
        })
    }

    fn get_proof_result_metadata(_proof: &Proof<Self>) -> Self::ProofResultMetadata {}

    fn gpu_queue_len(state: &CoordinatorState<Self>) -> u32 {
        state.policy.gpu_queue.len() as u32
    }

    fn cpu_queue_len(state: &CoordinatorState<Self>) -> u32 {
        state.policy.cpu_queue.len() as u32
    }
}

/// A task that is queued to be run and can be sorted by queue priority.
#[derive(Clone, PartialEq, Eq)]
pub struct QueuedTask {
    pub id: String,
    pub task_type: TaskType,
    pub proof_created_at: SystemTime,
    pub created_at: SystemTime,
    pub proof_id: String,
}

impl Ord for QueuedTask {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        match (self.task_type, other.task_type) {
            // For CPU worker tasks:
            // 1. Order by proof_created_at
            // 2. Order by task created_at
            (
                TaskType::Controller
                | TaskType::PlonkWrap
                | TaskType::Groth16Wrap
                | TaskType::ExecuteOnly,
                TaskType::Controller
                | TaskType::PlonkWrap
                | TaskType::Groth16Wrap
                | TaskType::ExecuteOnly,
            ) => self
                .proof_created_at
                .cmp(&other.proof_created_at)
                .then(self.created_at.cmp(&other.created_at)),
            // For GPU worker tasks:
            // 1. SetupVkey tasks
            // 2. Order by proof_created_at
            // 3. ProveShard tasks over all others
            // 4. Order by task created_at
            (TaskType::SetupVkey, TaskType::SetupVkey) => self
                .proof_created_at
                .cmp(&other.proof_created_at)
                .then(self.created_at.cmp(&other.created_at)),
            (TaskType::SetupVkey, _) => std::cmp::Ordering::Less,
            (_, TaskType::SetupVkey) => std::cmp::Ordering::Greater,
            _ => self.proof_created_at.cmp(&other.proof_created_at).then(
                match (self.task_type, other.task_type) {
                    (TaskType::ProveShard, TaskType::ProveShard) => {
                        self.created_at.cmp(&other.created_at)
                    }
                    (TaskType::ProveShard, _) => std::cmp::Ordering::Less,
                    (_, TaskType::ProveShard) => std::cmp::Ordering::Greater,
                    _ => self.created_at.cmp(&other.created_at),
                },
            ),
        }
    }
}

impl PartialOrd for QueuedTask {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
