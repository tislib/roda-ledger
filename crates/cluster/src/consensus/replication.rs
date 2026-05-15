use crate::consensus::consensus::Consensus;
use crate::consensus::replication_driver::{ReplicationTask, ReplicationTaskKind, TaskHandle};
use proto::node::RejectReason as ProtoRejectReason;
use proto::node::{
    ReplicationFollowerMessage, ReplicationFollowerMessageHandshakeResponse,
    ReplicationLeaderMessage, ReplicationLeaderMessageHandshake,
};
use proto::node::{replication_follower_message, replication_leader_message};
use raft::{HandshakeDecision, RejectReason, Role};
use spdlog::{debug, error};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::mpsc;
use tokio::sync::mpsc::Sender;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::{Status, Streaming};

impl Consensus {
    pub async fn replication(
        self: &Arc<Self>,
        mut inbound: Streaming<ReplicationLeaderMessage>,
    ) -> ReceiverStream<Result<ReplicationFollowerMessage, Status>> {
        let (tx, rx) = mpsc::channel::<Result<ReplicationFollowerMessage, Status>>(64);

        // Clone whatever state the worker needs. Assumes Consensus is behind Arc;
        // if not, clone the specific fields (log, state machine handle, etc.).
        let this = self.clone();

        tokio::spawn(async move {
            // handshake
            match inbound.message().await {
                Ok(Some(msg)) => match msg {
                    ReplicationLeaderMessage { message: Some(m) } => match m {
                        replication_leader_message::Message::Handshake(handshake_msg) => {
                            let response = this.replication_follower_handshake(handshake_msg).await;
                            tx.send(Ok(ReplicationFollowerMessage {
                                message: Some(
                                    replication_follower_message::Message::HandshakeResponse(
                                        response,
                                    ),
                                ),
                            }))
                            .await
                            .unwrap();
                            if !response.success {
                                return;
                            } else {
                                // upgrade connection to driver
                                this.submit_follower_replication_task(inbound, tx).await;
                            }
                        }
                        _ => {
                            error!("Unexpected message format from leader");
                            return;
                        }
                    },
                    ReplicationLeaderMessage { .. } => {
                        error!("Unexpected message format from leader");
                        return;
                    }
                },
                Ok(None) => {
                    // Leader closed the stream cleanly.
                    error!("Leader closed the stream cleanly");
                    return;
                }
                Err(status) => {
                    error!("Transport error. Forward it once, then bail");
                    let _ = tx.send(Err(status)).await;
                    return;
                }
            }
        });

        ReceiverStream::new(rx)
    }

    pub async fn replication_follower_handshake(
        &self,
        handshake_msg: ReplicationLeaderMessageHandshake,
    ) -> ReplicationFollowerMessageHandshakeResponse {
        let now = Instant::now();
        let decision = {
            let mut node = self.raft_node.lock().expect("raft mutex poisoned");
            // Interim: the wire format only carries the leader's
            // current-term boundary. Prior-term records are missing
            // until `InstallSnapshot` lands; until then a fresh
            // follower coming up mid-cluster-history will have a
            // sparse term log.
            let records = if handshake_msg.leader_term_first_tx_id != 0 {
                vec![raft::TermRecord {
                    term: handshake_msg.leader_term,
                    start_tx_id: handshake_msg.leader_term_first_tx_id,
                }]
            } else {
                Vec::new()
            };
            let d = node.validate_handshake(
                now,
                handshake_msg.leader_id,
                handshake_msg.leader_term,
                &records,
                handshake_msg.prev_log_tx_id,
                handshake_msg.prev_log_term,
            );
            if matches!(d, HandshakeDecision::Accept) {
                node.advance_cluster_index(handshake_msg.leader_commit);
            }
            d
        };
        self.notify_role();

        let (last_term, last_term_first_tx_id) = self
            .durable
            .term
            .last_record()
            .map(|r| (r.term, r.start_tx_id))
            .unwrap_or((0, 0));
        let last_term_curr_tx_id = self
            .raft_node
            .lock()
            .expect("raft mutex poisoned")
            .commit_index();

        let (success, reject_reason) = match decision {
            HandshakeDecision::Accept => (true, ProtoRejectReason::RejectNone),
            HandshakeDecision::Reject { reason, .. } => {
                let mapped = match reason {
                    RejectReason::TermBehind => ProtoRejectReason::RejectTermStale,
                    RejectReason::LogMismatch => ProtoRejectReason::RejectPrevMismatch,
                    RejectReason::RpcTimeout => ProtoRejectReason::RejectNone,
                };
                (false, mapped)
            }
        };

        ReplicationFollowerMessageHandshakeResponse {
            success,
            last_term,
            last_term_first_tx_id,
            last_term_curr_tx_id,
            reject_reason: reject_reason as u32,
        }
    }

    pub async fn submit_follower_replication_task(
        &self,
        inbound: Streaming<ReplicationLeaderMessage>,
        tx: Sender<Result<ReplicationFollowerMessage, Status>>,
    ) {
        let (task, _handle) =
            ReplicationTask::new(ReplicationTaskKind::FollowerTask { inbound, tx });
        if let Err(e) = self.replication_task_tx.send(task).await {
            error!("submit_follower_replication_task: send failed: {}", e);
        }
    }

    pub async fn run_replication_supervisor(
        &self,
        cancel: CancellationToken,
    ) -> Result<(), String> {
        let mut role_rx = self.role_subscribe();
        let mut active: Option<TaskHandle> = None;
        loop {
            let role = *role_rx.borrow_and_update();
            match role {
                Role::Leader => {
                    if active.is_none() {
                        let (task, handle) =
                            ReplicationTask::new(ReplicationTaskKind::LeaderTask);
                        if let Err(e) = self.replication_task_tx.send(task).await {
                            error!("supervisor: failed to submit LeaderTask: {}", e);
                        } else {
                            debug!("supervisor: LeaderTask submitted");
                            active = Some(handle);
                        }
                    }
                }
                _ => {
                    if let Some(h) = active.take() {
                        debug!("supervisor: role={:?}; cancelling LeaderTask", role);
                        h.cancel();
                    }
                }
            }
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    if let Some(h) = active.take() { h.cancel(); }
                    return Ok(());
                }
                changed = role_rx.changed() => {
                    if changed.is_err() {
                        if let Some(h) = active.take() { h.cancel(); }
                        return Ok(());
                    }
                }
            }
        }
    }
}
