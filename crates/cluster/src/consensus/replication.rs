use crate::consensus::consensus::Consensus;
use proto::node::RejectReason as ProtoRejectReason;
use proto::node::{
    ReplicationFollowerMessage, ReplicationFollowerMessageHandshakeResponse,
    ReplicationLeaderMessage, ReplicationLeaderMessageHandshake,
};
use raft::{HandshakeDecision, RejectReason};
use spdlog::error;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::mpsc;
use tokio::sync::mpsc::Sender;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Status, Streaming};

pub struct ReplicationInputStream {
    pub(super) inbound: Streaming<ReplicationLeaderMessage>,
    pub(super) tx: Sender<Result<ReplicationFollowerMessage, Status>>,
}

impl Consensus {
    pub async fn replication_stream(
        self: &Arc<Self>,
        inbound: Streaming<ReplicationLeaderMessage>,
    ) -> ReceiverStream<Result<ReplicationFollowerMessage, Status>> {
        let (tx, rx) = mpsc::channel::<Result<ReplicationFollowerMessage, Status>>(64);
        let is = ReplicationInputStream { inbound, tx };
        if let Err(e) = self.replication_input_tx.send(is).await {
            error!("replication_stream: driver channel closed: {}", e);
        }
        ReceiverStream::new(rx)
    }

    pub async fn replication_follower_handshake(
        &self,
        handshake_msg: ReplicationLeaderMessageHandshake,
    ) -> ReplicationFollowerMessageHandshakeResponse {
        let now = Instant::now();
        let decision = {
            let mut node = self.raft_node.lock().expect("raft mutex poisoned");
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
}
