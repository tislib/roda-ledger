use crate::Config;
use crate::cluster_view::ConsensusCommand::RequestVoteCommand;
use crate::cluster_view::{ClusterView, ClusterViewConsensusContext};
use crate::command::RequestVoteMsg;
use crate::durable::DurablePersistence;
use ::proto::node::node_client::NodeClient;
use ledger::ledger::Ledger;
use ledger::transaction::Operation;
use log::warn;
use proto::node::{RequestVoteRequest, RequestVoteResponse};
use raft::Role::Leader;
use raft::{NodeId, RaftNode, RequestVote, Role, VoteOutcome};
use spdlog::{debug, error};
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_util::sync::CancellationToken;
use tonic::transport::{Channel, Error};

/// Per-RPC timeout for outbound `RequestVote` calls. A peer that
/// fails to reply within this window is mapped to
/// `VoteOutcome::Failed`; the round proceeds with the rest.
const VOTE_RPC_TIMEOUT: Duration = Duration::from_millis(50);

/// Connect timeout for fresh `NodeClient` dials inside an RV round.
const VOTE_CONNECT_TIMEOUT: Duration = Duration::from_millis(10);

/// Single-task election driver. Built in `RaftLoop::run`, consumed by
/// [`Self::run`].
pub(crate) struct Consensus {
    ledger: Arc<Ledger>,
    node: RaftNode<DurablePersistence>,
    config: Config,
    ctx: ClusterViewConsensusContext,
}

impl Consensus {
    pub(crate) fn new(
        ledger: Arc<Ledger>,
        config: Config,
        node: RaftNode<DurablePersistence>,
        ctx: ClusterViewConsensusContext,
    ) -> Self {
        Self {
            ledger,
            node,
            config,
            ctx,
        }
    }

    pub(crate) async fn run(mut self, cancellation_token: CancellationToken) {
        let self_id = self.ctx.node_id();
        debug!("consensus_loop[{}]: started", self_id);

        let mut command_receiver = self.ctx.command_receiver().await;

        loop {
            let now = Instant::now();

            // 1. Drive election-side time forward. `tick` is cheap and
            //    idempotent; it lazy-arms the election timer on the
            //    first call and returns the soonest deadline among the
            //    election timer / leader heartbeats.
            let wakeup = self.node.election().tick(now);

            // 2. If the timer has expired (and we're not Leader),
            //    `start` transitions to Candidate. Returns true on
            //    transition; we then run an election round with
            //    concurrently-dispatched `RequestVote` RPCs.
            let started = self.node.election().start(now);
            if started {
                let mut grant_votes_count = 0;
                let (term_after, role_after) = (self.node.current_term(), self.node.role());
                debug!(
                    "consensus_loop[{}]: election.start() = true (term={}, role={:?})",
                    self_id, term_after, role_after
                );
                self.propagate_cluster_view();

                let requests = self.node.election().get_requests();
                if requests.is_empty() {
                    debug!(
                        "consensus_loop[{}]: election.get_requests() empty (single-node short-circuit or no peers)",
                        self_id
                    );
                } else {
                    debug!(
                        "consensus_loop[{}]: election.get_requests() = {} requests at term={}",
                        self_id,
                        requests.len(),
                        term_after
                    );
                    let responses = self.send_request_votes_concurrent(requests).await;
                    debug!(
                        "consensus_loop[{}]: election round collected {} responses",
                        self_id,
                        responses.len()
                    );
                    for (_, vote) in responses.iter() {
                        match vote {
                            VoteOutcome::Granted { .. } => {
                                grant_votes_count += 1;
                            }
                            VoteOutcome::Denied { .. } => {}
                            VoteOutcome::Failed => {}
                        }
                    }
                    let now = Instant::now();
                    self.node.election().handle_votes(now, responses);
                }
                let (post_term, post_role) = (self.node.current_term(), self.node.role());
                debug!(
                    "consensus_loop[{}]: election.handle_votes() done — term={} role={:?}",
                    self_id, post_term, post_role
                );
                if post_role == Leader {
                    self.ledger.submit(Operation::NewTerm {
                        term: post_term,
                        node_id: self_id,
                        node_count: self.node.peers().len() as u16,
                        node_voted: grant_votes_count,
                    });
                }
                self.propagate_cluster_view();
            }

            // 3. Sleep until wakeup or inbound RV command, whichever
            //    comes first.
            let sleep_at = wakeup.deadline;
            let sleep = tokio::time::sleep_until(sleep_at.into());
            tokio::pin!(sleep);

            tokio::select! {
                _ = cancellation_token.cancelled() => {}
                maybe_msg = command_receiver.recv() => {
                    if let Some(msg) = maybe_msg {
                        match msg {
                            RequestVoteCommand {req, reply} => {
                                self.handle_request_vote_msg(req, reply)
                            }
                        }
                    } else {
                        warn!("consensus_loop[{}]: rv channel closed; shutting down", self_id);
                        break;
                    }
                }
                _ = &mut sleep => {
                    // Empty wakeup tick — intentionally not logged
                    // (would dominate the log at heartbeat cadence).
                }
            }
        }

        debug!("consensus_loop[{}]: exiting", self_id);
    }

    fn handle_request_vote_msg(
        &mut self,
        req: RequestVoteRequest,
        reply: oneshot::Sender<RequestVoteResponse>,
    ) {
        let self_id = self.ctx.node_id();
        debug!(
            "consensus_loop[{}]: cmd RequestVote candidate={} term={} last_tx_id={} last_term={}",
            self_id, req.candidate_id, req.term, req.last_tx_id, req.last_term
        );
        let result = self.node.election().handle_request_vote(
            Instant::now(),
            RequestVote {
                from: self_id,
                term: req.term,
                last_tx_id: req.last_tx_id,
                last_term: req.last_term,
            },
        );
        self.propagate_cluster_view();
        debug!(
            "consensus_loop[{}]: RequestVote reply term={} granted={}",
            self_id, result.term, result.granted
        );
        if reply
            .send(RequestVoteResponse {
                term: result.term,
                vote_granted: result.granted,
            })
            .is_err()
        {
            error!(
                "consensus_loop[{}]: RequestVote reply dropped (handler gone)",
                self_id
            );
        }
    }

    /// Dispatch every outbound `RequestVote` concurrently and collect
    /// per-peer `VoteOutcome`s. A single slow peer can no longer
    /// linearise the round — that was the whole point of the
    /// consensus refactor.
    ///
    /// Each RPC runs as a `tokio::task::spawn_local` so they make
    /// progress in parallel inside the surrounding `LocalSet`. Handles
    /// are awaited sequentially after spawn — the underlying tasks are
    /// already running, so the await loop is just a synchronisation
    /// barrier on the slowest reply (or `VOTE_RPC_TIMEOUT`, whichever
    /// fires first). Per-task panics are re-raised so any election-
    /// path bug aborts the LocalSet thread.
    async fn send_request_votes_concurrent(
        &self,
        requests: Vec<(NodeId, RequestVote)>,
    ) -> Vec<(NodeId, VoteOutcome)> {
        let candidate_id = self.ctx.node_id();
        let mut handles = Vec::with_capacity(requests.len());
        for (peer, req) in requests {
            let config = self.config.clone();
            let handle = tokio::task::spawn_local(async move {
                let outcome = send_one_request_vote(candidate_id, peer, req, config).await;
                (peer, outcome)
            });
            handles.push(handle);
        }
        let mut results = Vec::with_capacity(handles.len());
        for h in handles {
            match h.await {
                Ok(pair) => results.push(pair),
                Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
                Err(e) => error!(
                    "consensus_loop[{}]: RequestVote task cancelled: {}",
                    candidate_id, e
                ),
            }
        }
        results
    }

    fn propagate_cluster_view(&self) {
        self.ctx
            .update_role_term(self.node.role(), self.node.current_term());
    }
}

async fn send_one_request_vote(
    candidate_id: NodeId,
    peer: NodeId,
    req: RequestVote,
    config: Config,
) -> VoteOutcome {
    let mut client = match get_node_client(&config, peer).await {
        Ok(c) => c,
        Err(err) => {
            error!(
                "consensus_loop[{}]: RequestVote → peer={} connect failed: {}",
                candidate_id, peer, err
            );
            return VoteOutcome::Failed;
        }
    };
    debug!(
        "consensus_loop[{}]: RequestVote → peer={} term={} last_tx_id={} last_term={}",
        candidate_id, peer, req.term, req.last_tx_id, req.last_term
    );
    let rpc_fut = client.request_vote(RequestVoteRequest {
        term: req.term,
        candidate_id,
        last_tx_id: req.last_tx_id,
        last_term: req.last_term,
    });
    let resp = match tokio::time::timeout(VOTE_RPC_TIMEOUT, rpc_fut).await {
        Ok(Ok(r)) => r.into_inner(),
        Ok(Err(e)) => {
            error!(
                "consensus_loop[{}]: RequestVote → peer={} rpc failed: {}",
                candidate_id, peer, e
            );
            return VoteOutcome::Failed;
        }
        Err(_) => {
            error!(
                "consensus_loop[{}]: RequestVote → peer={} timed out after {:?}",
                candidate_id, peer, VOTE_RPC_TIMEOUT
            );
            return VoteOutcome::Failed;
        }
    };
    debug!(
        "consensus_loop[{}]: RequestVote ← peer={} term={} granted={}",
        candidate_id, peer, resp.term, resp.vote_granted
    );
    if resp.vote_granted {
        VoteOutcome::Granted { term: resp.term }
    } else {
        VoteOutcome::Denied { term: resp.term }
    }
}

async fn get_node_client(
    config: &Config,
    node_id: NodeId,
) -> Result<NodeClient<Channel>, ConnectError> {
    let host = config
        .cluster
        .as_ref()
        .ok_or(ConnectError::NotClustered)?
        .peers
        .iter()
        .find(|p| p.peer_id == node_id)
        .ok_or(ConnectError::UnknownPeer(node_id))?
        .host
        .clone();

    match tokio::time::timeout(VOTE_CONNECT_TIMEOUT, NodeClient::connect(host)).await {
        Ok(Ok(client)) => Ok(client),
        Ok(Err(e)) => Err(ConnectError::Transport(e)),
        Err(_) => Err(ConnectError::Timeout),
    }
}

#[derive(Debug)]
enum ConnectError {
    NotClustered,
    UnknownPeer(NodeId),
    Timeout,
    Transport(Error),
}

impl std::fmt::Display for ConnectError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConnectError::NotClustered => write!(f, "not clustered"),
            ConnectError::UnknownPeer(id) => write!(f, "unknown peer {}", id),
            ConnectError::Timeout => write!(f, "timeout"),
            ConnectError::Transport(e) => write!(f, "transport error: {}", e),
        }
    }
}
