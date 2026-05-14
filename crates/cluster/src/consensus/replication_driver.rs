use crate::consensus::consensus::Consensus;
use proto::node::{ReplicationFollowerMessage, ReplicationLeaderMessage};
use spdlog::warn;
use std::sync::Arc;
use tokio::sync::mpsc::Sender;
use tokio_util::sync::CancellationToken;
use tonic::{Status, Streaming};

pub enum ReplicationTaskKind {
    FollowerTask {
        inbound: Streaming<ReplicationLeaderMessage>,
        tx: Sender<Result<ReplicationFollowerMessage, Status>>,
    },
    LeaderTask,
}

pub struct ReplicationTask {
    pub kind: ReplicationTaskKind,
    pub cancel: CancellationToken,
}

pub struct TaskHandle {
    cancel: CancellationToken,
}

impl TaskHandle {
    pub fn cancel(&self) {
        self.cancel.cancel();
    }
    pub fn is_cancelled(&self) -> bool {
        self.cancel.is_cancelled()
    }
}

impl ReplicationTask {
    pub fn new(kind: ReplicationTaskKind) -> (Self, TaskHandle) {
        let cancel = CancellationToken::new();
        let handle = TaskHandle {
            cancel: cancel.clone(),
        };
        (Self { kind, cancel }, handle)
    }

    pub async fn execute(self, consensus: Arc<Consensus>) -> Result<(), String> {
        let cancel = self.cancel.clone();
        match self.kind {
            ReplicationTaskKind::FollowerTask { inbound, tx } => {
                consensus
                    .run_follower_replication_task(inbound, tx, cancel)
                    .await;
                Ok(())
            }
            ReplicationTaskKind::LeaderTask => {
                consensus.run_leader_replication_task(cancel).await;
                Ok(())
            }
        }
    }
}

impl Consensus {
    pub async fn run_replication_driver(
        self: Arc<Self>,
        cancel: CancellationToken,
    ) -> Result<(), String> {
        let mut rx = self
            .replication_task_rx
            .lock()
            .expect("replication_task_rx mutex poisoned");
        let mut active: Option<CancellationToken> = None;
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    if let Some(prev) = active.take() { prev.cancel(); }
                    return Ok(());
                }
                maybe_task = rx.recv() => {
                    let Some(task) = maybe_task else {
                        if let Some(prev) = active.take() { prev.cancel(); }
                        return Ok(());
                    };
                    if let Some(prev) = active.take() { prev.cancel(); }
                    let task_cancel = task.cancel.clone();
                    active = Some(task_cancel.clone());

                    let this = self.clone();
                    let driver_cancel = cancel.clone();
                    tokio::spawn(async move {
                        tokio::select! {
                            biased;
                            _ = driver_cancel.cancelled() => {}
                            _ = task_cancel.cancelled() => {}
                            res = task.execute(this) => {
                                if let Err(e) = res {
                                    warn!("replication task failed: {}", e);
                                }
                            }
                        }
                    });
                }
            }
        }
    }
}
