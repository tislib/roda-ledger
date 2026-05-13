//! `NodeHandler` — gRPC service implementation for peer-to-peer RPCs
//! (`AppendEntries`, `Ping`, `RequestVote`, `InstallSnapshot`).
//!
//! Each mutating RPC posts a typed message to its dedicated channel:
//! [`AppendEntriesMsg`] → `RaftLoop`'s command loop, [`RequestVoteMsg`]
//! → `ConsensusLoop`. The handler owns no raft state; it just bridges
//! the gRPC framing and the loop-side `oneshot` reply channel.
//!
//! `Ping` is read-only (consults [`ClusterView`] + the ledger) so it
//! does not go through either loop.
//!
//! Shutdown is RAII: when every sender clone of a channel drops the
//! corresponding loop exits. From the handler's side a `send().await`
//! failure surfaces as `Status::unavailable`. There is no separate
//! latch and no race window between "check latch" and "enter raft body".

use crate::cluster_view::{ClusterViewNodeHandlerContext, role_to_node_role};
use ledger::ledger::Ledger;
use proto::node::node_server::Node;
use proto::node::{
    InstallSnapshotRequest, InstallSnapshotResponse, PingRequest, PingResponse,
    ReplicationFollowerMessage, ReplicationLeaderMessage, RequestVoteRequest, RequestVoteResponse,
};
use std::sync::Arc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};

/// Thin wrapper that owns an `Arc<NodeHandlerCore>` and implements the
/// tonic `Node` service.
pub struct NodeHandler {
    ledger: Arc<Ledger>,
    ctx: ClusterViewNodeHandlerContext,
}

impl NodeHandler {
    pub fn new(ledger: Arc<Ledger>, ctx: ClusterViewNodeHandlerContext) -> Self {
        Self { ledger, ctx }
    }
}

#[tonic::async_trait]
impl Node for NodeHandler {
    async fn request_vote(
        &self,
        request: Request<RequestVoteRequest>,
    ) -> Result<Response<RequestVoteResponse>, Status> {
        let resp = self.ctx.request_vote(request.into_inner()).await;
        Ok(Response::new(resp))
    }

    async fn ping(&self, request: Request<PingRequest>) -> Result<Response<PingResponse>, Status> {
        let req = request.into_inner();
        Ok(Response::new(PingResponse {
            node_id: self.ctx.node_id(),
            term: self.ctx.current_term(),
            last_tx_id: self.ledger.last_commit_id(),
            role: role_to_node_role(self.ctx.role()) as i32,
            nonce: req.nonce,
        }))
    }

    async fn install_snapshot(
        &self,
        _request: Request<InstallSnapshotRequest>,
    ) -> Result<Response<InstallSnapshotResponse>, Status> {
        Err(Status::unimplemented("InstallSnapshot deferred to ADR-016"))
    }

    type ReplicationStream = ReceiverStream<Result<ReplicationFollowerMessage, Status>>;

    async fn replication(
        &self,
        request: Request<Streaming<ReplicationLeaderMessage>>,
    ) -> Result<Response<Self::ReplicationStream>, Status> {
        let stream = self.ctx.replication(request.into_inner()).await;
        Ok(Response::new(stream))
    }
}
