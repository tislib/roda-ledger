use crate::consensus::consensus::Consensus;
use proto::node::replication_follower_message;
use proto::node::replication_leader_message;
use proto::node::{
    ReplicationFollowerMessage, ReplicationFollowerMessageIndexUpdate, ReplicationLeaderMessage,
};
use spdlog::{debug, error};
use storage::decode_records;
use tokio::sync::mpsc::Sender;
use tokio_util::sync::CancellationToken;
use tonic::{Status, Streaming};

impl Consensus {
    pub async fn run_follower_replication_task(
        &self,
        mut inbound: Streaming<ReplicationLeaderMessage>,
        tx: Sender<Result<ReplicationFollowerMessage, Status>>,
        cancel: CancellationToken,
    ) {
        loop {
            let next = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    debug!("follower_task: cancelled; closing outbound stream");
                    let _ = tx.try_send(Err(Status::cancelled("replication task preempted")));
                    return;
                }
                msg = inbound.message() => msg,
            };
            match next {
                Ok(Some(ReplicationLeaderMessage {
                    message: Some(msg),
                })) => match msg {
                    replication_leader_message::Message::WalUpdate(update) => {
                        let entries = decode_records(&update.wal_binary);
                        if let Err(e) = self.ledger.append_wal_entries(entries) {
                            error!("follower_task: append_wal_entries failed: {}", e);
                            let _ = tx
                                .send(Err(Status::internal(format!(
                                    "ledger append failed: {}",
                                    e
                                ))))
                                .await;
                            return;
                        }
                        let local_commit_id = self.ledger.last_commit_id();
                        {
                            let mut node =
                                self.raft_node.lock().expect("raft mutex poisoned");
                            node.advance_local_index(local_commit_id);
                            node.advance_cluster_index(update.cluster_commit_id);
                        }
                        if tx
                            .send(Ok(ReplicationFollowerMessage {
                                message: Some(
                                    replication_follower_message::Message::IndexUpdate(
                                        ReplicationFollowerMessageIndexUpdate { local_commit_id },
                                    ),
                                ),
                            }))
                            .await
                            .is_err()
                        {
                            debug!("follower_task: outbound channel closed; exiting");
                            return;
                        }
                    }
                    replication_leader_message::Message::Heartbeat(heartbeat) => {
                        let local_commit_id = self.ledger.last_commit_id();
                        {
                            let mut node =
                                self.raft_node.lock().expect("raft mutex poisoned");
                            node.advance_cluster_index(heartbeat.cluster_commit_id);
                        }
                        if tx
                            .send(Ok(ReplicationFollowerMessage {
                                message: Some(
                                    replication_follower_message::Message::IndexUpdate(
                                        ReplicationFollowerMessageIndexUpdate { local_commit_id },
                                    ),
                                ),
                            }))
                            .await
                            .is_err()
                        {
                            debug!("follower_task: outbound channel closed; exiting");
                            return;
                        }
                    }
                    replication_leader_message::Message::Handshake(_) => {
                        error!("follower_task: unexpected handshake mid-stream; exiting");
                        return;
                    }
                },
                Ok(Some(ReplicationLeaderMessage { message: None })) => {
                    error!("follower_task: empty leader frame; exiting");
                    return;
                }
                Ok(None) => {
                    debug!("follower_task: leader closed stream cleanly");
                    return;
                }
                Err(status) => {
                    error!("follower_task: transport error: {}", status);
                    let _ = tx.send(Err(status)).await;
                    return;
                }
            }
        }
    }
}
