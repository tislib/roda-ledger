use crate::config::Config;
use crate::consensus::durable::DurablePersistence;
use crate::consensus::replication_driver::ReplicationTask;
use ledger::ledger::Ledger;
use proto::node::{
    NodeRole, PingRequest, PingResponse, ReplicationFollowerMessage, ReplicationLeaderMessage,
    RequestVoteRequest, RequestVoteResponse,
};
use raft::{RaftConfig, RaftNode, RequestVote, Role};
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Instant;
use storage::{TermRecord, VoteRecord};
use tokio::sync::{mpsc, watch};

pub struct Consensus {
    pub(super) ledger: Arc<Ledger>,
    pub(super) raft_node: Mutex<RaftNode<DurablePersistence>>,
    pub(super) durable: DurablePersistence,
    pub(super) config: Arc<Config>,

    // replication driver
    pub(super) replication_task_tx: mpsc::Sender<ReplicationTask>,
    pub(super) replication_task_rx: Mutex<mpsc::Receiver<ReplicationTask>>,

    // role watcher
    pub(super) role_tx: watch::Sender<Role>,
}

impl Consensus {
    pub fn new(config: Config, ledger: Arc<Ledger>) -> Result<Self, String> {
        if config.is_clustered() {
            Consensus::new_clustered(config, ledger)
        } else {
            Consensus::new_singleton(config, ledger)
        }
    }

    pub fn new_clustered(config: Config, ledger: Arc<Ledger>) -> Result<Self, String> {
        let cluster = config
            .cluster
            .as_ref()
            .expect("run_clustered requires a clustered config");

        let durable = DurablePersistence::open(&config.ledger.storage.data_dir)
            .map_err(|e| format!("{}", e))?;
        let self_id = cluster.node.node_id;
        let peer_ids: Vec<u64> = cluster.peers.iter().map(|p| p.peer_id).collect();
        let raft_cfg = RaftConfig::default();
        let seed = seed_for(self_id);

        let persistence = DurablePersistence {
            term: durable.term.clone(),
            vote: durable.vote.clone(),
        };
        let node = RaftNode::new(self_id, peer_ids, persistence, raft_cfg, seed);
        let (replication_task_tx, replication_task_rx) = mpsc::channel(100);
        let (role_tx, _) = watch::channel(node.role());

        Ok(Consensus {
            ledger,
            durable,
            raft_node: Mutex::new(node),
            config: Arc::new(config),
            replication_task_tx,
            replication_task_rx: Mutex::new(replication_task_rx),
            role_tx,
        })
    }

    pub fn new_singleton(config: Config, ledger: Arc<Ledger>) -> Result<Self, String> {
        let durable = DurablePersistence::open(&config.ledger.storage.data_dir)
            .map_err(|e| format!("{}", e))?;
        let self_id = 0;
        let peer_ids = vec![];
        let raft_cfg = RaftConfig::default();
        let seed = seed_for(self_id);

        let persistence = DurablePersistence {
            term: durable.term.clone(),
            vote: durable.vote.clone(),
        };
        let node = RaftNode::new(self_id, peer_ids, persistence, raft_cfg, seed);
        let (replication_task_tx, replication_task_rx) = mpsc::channel(100);
        let (role_tx, _) = watch::channel(node.role());

        Ok(Consensus {
            ledger,
            durable,
            raft_node: Mutex::new(node),
            config: Arc::new(config),
            replication_task_tx,
            replication_task_rx: Mutex::new(replication_task_rx),
            role_tx,
        })
    }

    pub fn request_vote(&self, req: RequestVoteRequest) -> RequestVoteResponse {
        let raft_req = RequestVote {
            from: req.candidate_id,
            term: req.term,
            last_tx_id: req.last_tx_id,
            last_term: req.last_term,
        };
        let result = {
            let mut node = self.raft_node.lock().expect("raft mutex poisoned");
            node.election()
                .handle_request_vote(Instant::now(), raft_req)
        };
        self.notify_role();
        RequestVoteResponse {
            term: result.term,
            vote_granted: result.granted,
        }
    }

    pub fn role_subscribe(&self) -> watch::Receiver<Role> {
        self.role_tx.subscribe()
    }

    pub(super) fn notify_role(&self) {
        let role = self
            .raft_node
            .lock()
            .expect("raft mutex poisoned")
            .role();
        self.role_tx.send_if_modified(|cur| {
            if *cur != role {
                *cur = role;
                true
            } else {
                false
            }
        });
    }

    pub fn ping(&self, req: PingRequest) -> PingResponse {
        let (node_id, term, role) = {
            let node = self.raft_node.lock().expect("raft mutex poisoned");
            (node.self_id(), node.current_term(), node.role())
        };
        PingResponse {
            node_id,
            term,
            last_tx_id: self.ledger.last_commit_id(),
            role: role_to_proto(role) as i32,
            nonce: req.nonce,
        }
    }

    pub fn current_term(&self) -> u64 {
        self.durable
            .term
            .get_current_term()
            .max(self.durable.vote.get_current_term())
    }

    pub fn get_term_at_tx(&self, tx_id: u64) -> io::Result<Option<TermRecord>> {
        self.durable.term.get_term_at_tx(tx_id)
    }

    pub fn is_leader(&self) -> bool {
        self.raft_node
            .lock()
            .expect("raft mutex poisoned")
            .role()
            .is_leader()
    }

    pub fn cluster_commit_index(&self) -> u64 {
        self.raft_node
            .lock()
            .expect("raft mutex poisoned")
            .cluster_commit_index()
    }

    pub fn list_term_records(&self, from_term: u64, limit: usize) -> io::Result<Vec<TermRecord>> {
        self.durable.term.list_records(from_term, limit)
    }

    pub fn list_vote_records(&self, from_term: u64, limit: usize) -> io::Result<Vec<VoteRecord>> {
        self.durable.vote.list_records(from_term, limit)
    }
}

fn role_to_proto(role: Role) -> NodeRole {
    match role {
        Role::Leader => NodeRole::Leader,
        Role::Follower | Role::Candidate => NodeRole::Follower,
        Role::Initializing => NodeRole::Recovering,
    }
}

/// Per-process seed for the election-timer RNG. XOR-ing in `self_id`
/// keeps two nodes that booted at the same `SystemTime` from drawing
/// the same first-round timeout, which would create deterministic
/// split-vote storms in CI.
fn seed_for(self_id: u64) -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
        ^ self_id
}
