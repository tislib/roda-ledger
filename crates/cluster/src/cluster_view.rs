use ledger::ledger::Ledger;
use proto::node::{
    NodeRole, ReplicationFollowerMessage, ReplicationLeaderMessage, RequestVoteRequest,
    RequestVoteResponse,
};
use raft::{Role, Term};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use tokio::sync::watch::Sender;
use tokio::sync::{Mutex, mpsc};
use tokio::sync::{oneshot, watch};
use tokio_stream::wrappers::ReceiverStream;

const ROLE_INITIALIZING: u8 = 0;
const ROLE_FOLLOWER: u8 = 1;
const ROLE_CANDIDATE: u8 = 2;
const ROLE_LEADER: u8 = 3;

#[inline]
fn role_to_u8(r: Role) -> u8 {
    match r {
        Role::Initializing => ROLE_INITIALIZING,
        Role::Follower => ROLE_FOLLOWER,
        Role::Candidate => ROLE_CANDIDATE,
        Role::Leader => ROLE_LEADER,
    }
}

#[inline]
fn role_from_u8(v: u8) -> Role {
    match v {
        ROLE_LEADER => Role::Leader,
        ROLE_FOLLOWER => Role::Follower,
        ROLE_CANDIDATE => Role::Candidate,
        _ => Role::Initializing,
    }
}

pub fn role_to_node_role(r: Role) -> NodeRole {
    match r {
        Role::Leader => NodeRole::Leader,
        Role::Follower => NodeRole::Follower,
        Role::Initializing | Role::Candidate => NodeRole::Recovering,
    }
}

pub enum ConsensusCommand {
    RequestVoteCommand {
        req: RequestVoteRequest,
        reply: oneshot::Sender<RequestVoteResponse>,
    },
}

pub enum ReplicationCommand {
    Replication {
        inbound: tonic::Streaming<ReplicationLeaderMessage>,
        outbound: mpsc::Sender<Result<ReplicationFollowerMessage, tonic::Status>>,
    },
}

/// Lock-free read surface mirroring the raft state machine. One per
/// cluster node; cloned via `Arc` to every consumer.
pub struct ClusterView {
    // Central state.
    node_id: u64,
    role: AtomicU8,
    current_term: AtomicU64,
    cluster_commit_index: AtomicU64,
    current_leader: AtomicU64,
    consensus_command_tx: mpsc::Sender<ConsensusCommand>,
    consensus_command_rx: Mutex<Option<mpsc::Receiver<ConsensusCommand>>>,
    replication_command_tx: mpsc::Sender<ReplicationCommand>,
    replication_command_rx: Mutex<mpsc::Receiver<ReplicationCommand>>,
    role_watcher: watch::Sender<Role>,
}

impl ClusterView {
    pub fn new(node_id: u64, ledger: Arc<Ledger>) -> Arc<ClusterView> {
        let (consensus_command_tx, consensus_command_rx) = mpsc::channel(1);
        let (replication_command_tx, replication_command_rx) = mpsc::channel(1);

        Arc::new(Self {
            node_id,
            role: AtomicU8::new(ROLE_INITIALIZING),
            current_term: AtomicU64::new(0),
            cluster_commit_index: AtomicU64::new(0),
            current_leader: AtomicU64::new(0),
            consensus_command_tx,
            consensus_command_rx: Mutex::new(Some(consensus_command_rx)),
            replication_command_tx,
            replication_command_rx: Mutex::new(replication_command_rx),
            role_watcher: Sender::new(Role::Initializing),
        })
    }

    pub fn ledger_handler_context(self: &Arc<ClusterView>) -> ClusterViewLedgerHandlerContext {
        ClusterViewLedgerHandlerContext {
            cluster_view: self.clone(),
        }
    }

    pub fn node_handler_context(self: &Arc<ClusterView>) -> ClusterViewNodeHandlerContext {
        ClusterViewNodeHandlerContext {
            cluster_view: self.clone(),
        }
    }

    pub fn consensus_context(self: &Arc<ClusterView>) -> ClusterViewConsensusContext {
        ClusterViewConsensusContext {
            cluster_view: self.clone(),
        }
    }

    pub fn replication_context(self: &Arc<ClusterView>) -> ClusterViewReplicationContext {
        ClusterViewReplicationContext {
            cluster_view: self.clone(),
        }
    }
}

pub struct ClusterViewReplicationContext {
    cluster_view: Arc<ClusterView>,
}

impl ClusterViewReplicationContext {
    pub(crate) fn role_listener(&self) -> watch::Receiver<Role> {
        self.cluster_view.role_watcher.subscribe()
    }
}

pub struct ClusterViewConsensusContext {
    cluster_view: Arc<ClusterView>,
}

impl ClusterViewConsensusContext {
    pub(crate) fn update_role_term(&self, role: Role, term: Term) {
        self.cluster_view
            .role
            .store(role_to_u8(role), Ordering::Release);
        self.cluster_view
            .current_term
            .store(term, Ordering::Release);
    }
    pub(crate) fn node_id(&self) -> u64 {
        self.cluster_view.node_id
    }
    pub(crate) async fn command_receiver(&self) -> mpsc::Receiver<ConsensusCommand> {
        self.cluster_view
            .consensus_command_rx
            .lock()
            .await
            .take()
            .unwrap()
    }
}

pub struct ClusterViewNodeHandlerContext {
    cluster_view: Arc<ClusterView>,
}

impl ClusterViewNodeHandlerContext {
    pub(crate) fn role(&self) -> Role {
        role_from_u8(self.cluster_view.role.load(Ordering::Relaxed))
    }
}

impl ClusterViewNodeHandlerContext {
    pub(crate) fn current_term(&self) -> u64 {
        self.cluster_view.current_term.load(Ordering::Relaxed)
    }
}

impl ClusterViewNodeHandlerContext {
    pub(crate) fn node_id(&self) -> u64 {
        self.cluster_view.node_id
    }

    pub(crate) async fn request_vote(
        &self,
        request_vote_request: RequestVoteRequest,
    ) -> RequestVoteResponse {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.cluster_view
            .consensus_command_tx
            .send(ConsensusCommand::RequestVoteCommand {
                req: request_vote_request,
                reply: reply_tx,
            })
            .await
            .unwrap();

        reply_rx.await.unwrap()
    }

    pub(crate) async fn replication(
        &self,
        inbound: tonic::Streaming<ReplicationLeaderMessage>,
    ) -> ReceiverStream<Result<ReplicationFollowerMessage, tonic::Status>> {
        let (outbound_tx, outbound_rx) = mpsc::channel(16);
        self.cluster_view
            .replication_command_tx
            .send(ReplicationCommand::Replication {
                inbound,
                outbound: outbound_tx,
            })
            .await
            .unwrap();

        ReceiverStream::new(outbound_rx)
    }
}

pub struct ClusterViewLedgerHandlerContext {
    cluster_view: Arc<ClusterView>,
}

impl ClusterViewLedgerHandlerContext {
    pub(crate) fn is_leader(&self) -> bool {
        self.cluster_view.role.load(Ordering::Relaxed) == ROLE_LEADER
    }
    pub(crate) fn current_term(&self) -> u64 {
        self.cluster_view.current_term.load(Ordering::Relaxed)
    }
    pub(crate) fn cluster_commit_index(&self) -> u64 {
        self.cluster_view
            .cluster_commit_index
            .load(Ordering::Relaxed)
    }
}
