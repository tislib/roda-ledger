use crate::config::PeerConfig;
use crate::consensus::consensus::Consensus;
use proto::node::node_client::NodeClient;
use proto::node::{
    ReplicationFollowerMessage, ReplicationLeaderMessage, ReplicationLeaderMessageHandshake,
    ReplicationLeaderMessageHeartBeat, ReplicationLeaderMessageWalUpdate,
    replication_follower_message, replication_leader_message,
};
use spdlog::{debug, error, warn};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::sleep;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;

const LEADER_CONNECT_TIMEOUT: Duration = Duration::from_millis(200);
const LEADER_RECONNECT_BACKOFF: Duration = Duration::from_millis(200);

impl Consensus {
    pub async fn run_leader_replication_task(self: Arc<Self>, cancel: CancellationToken) {
        let (self_id, peers): (u64, Vec<PeerConfig>) = {
            let node = self.raft_node.lock().expect("raft mutex poisoned");
            let id = node.self_id();
            let peers = self
                .config
                .cluster
                .as_ref()
                .map(|c| {
                    c.peers
                        .iter()
                        .filter(|p| p.peer_id != id)
                        .cloned()
                        .collect()
                })
                .unwrap_or_default();
            (id, peers)
        };

        if peers.is_empty() {
            debug!("leader_task[{}]: no peers; nothing to replicate", self_id);
            cancel.cancelled().await;
            return;
        }

        let tick = Duration::from_millis(
            self.config
                .cluster
                .as_ref()
                .map(|c| c.replication_poll_ms)
                .unwrap_or(50),
        );

        let mut handles = Vec::with_capacity(peers.len());
        for peer in peers {
            let consensus = self.clone();
            let cancel = cancel.clone();
            handles.push(tokio::spawn(peer_replication_loop(
                consensus, peer, self_id, tick, cancel,
            )));
        }

        cancel.cancelled().await;
        for h in handles {
            let _ = h.await;
        }
        debug!("leader_task[{}]: exited", self_id);
    }
}

async fn peer_replication_loop(
    consensus: Arc<Consensus>,
    peer: PeerConfig,
    self_id: u64,
    tick: Duration,
    cancel: CancellationToken,
) {
    debug!(
        "leader_task[{}]: peer={} loop started (host={})",
        self_id, peer.peer_id, peer.host
    );
    while !cancel.is_cancelled() {
        match run_peer_session(&consensus, &peer, self_id, tick, &cancel).await {
            SessionExit::Cancelled => return,
            SessionExit::Disconnected(reason) => {
                debug!(
                    "leader_task[{}]: peer={} session ended: {}; reconnecting",
                    self_id, peer.peer_id, reason
                );
            }
        }
        tokio::select! {
            _ = cancel.cancelled() => return,
            _ = sleep(LEADER_RECONNECT_BACKOFF) => {}
        }
    }
}

enum SessionExit {
    Cancelled,
    Disconnected(String),
}

async fn run_peer_session(
    consensus: &Arc<Consensus>,
    peer: &PeerConfig,
    self_id: u64,
    tick: Duration,
    cancel: &CancellationToken,
) -> SessionExit {
    let mut client = match tokio::time::timeout(
        LEADER_CONNECT_TIMEOUT,
        NodeClient::connect(peer.host.clone()),
    )
    .await
    {
        Ok(Ok(c)) => c,
        Ok(Err(e)) => return SessionExit::Disconnected(format!("connect: {}", e)),
        Err(_) => return SessionExit::Disconnected("connect timeout".into()),
    };

    let (out_tx, out_rx) = mpsc::channel::<ReplicationLeaderMessage>(64);
    let outbound = ReceiverStream::new(out_rx);
    let response = match client.replication(outbound).await {
        Ok(r) => r,
        Err(e) => return SessionExit::Disconnected(format!("open stream: {}", e)),
    };
    let mut inbound = response.into_inner();

    let (term, term_first, prev_tx, prev_term, leader_commit) = {
        let node = consensus.raft_node.lock().expect("raft mutex poisoned");
        let term = node.current_term();
        let prev_tx = node.commit_index();
        let cluster_commit = node.cluster_commit_index();
        let first = consensus
            .durable
            .term
            .last_record()
            .map(|r| r.start_tx_id)
            .unwrap_or(0);
        let prev_term = consensus
            .durable
            .term
            .get_term_at_tx(prev_tx)
            .ok()
            .flatten()
            .map(|r| r.term)
            .unwrap_or(0);
        (term, first, prev_tx, prev_term, cluster_commit)
    };
    let handshake = ReplicationLeaderMessage {
        message: Some(replication_leader_message::Message::Handshake(
            ReplicationLeaderMessageHandshake {
                leader_id: self_id,
                leader_term: term,
                leader_term_first_tx_id: term_first,
                prev_log_tx_id: prev_tx,
                prev_log_term: prev_term,
                leader_commit,
            },
        )),
    };
    if out_tx.send(handshake).await.is_err() {
        return SessionExit::Disconnected("handshake send failed".into());
    }

    match inbound.message().await {
        Ok(Some(ReplicationFollowerMessage {
            message:
                Some(replication_follower_message::Message::HandshakeResponse(resp)),
        })) => {
            if !resp.success {
                return SessionExit::Disconnected(format!(
                    "handshake rejected reject_reason={}",
                    resp.reject_reason
                ));
            }
            debug!(
                "leader_task[{}]: peer={} handshake ok (last_term={}, last_tx={})",
                self_id, peer.peer_id, resp.last_term, resp.last_term_curr_tx_id
            );
        }
        Ok(_) => return SessionExit::Disconnected("unexpected handshake reply".into()),
        Err(e) => return SessionExit::Disconnected(format!("handshake recv: {}", e)),
    }

    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return SessionExit::Cancelled,
            _ = sleep(tick) => {
                let cluster_commit_id = consensus
                    .raft_node
                    .lock()
                    .expect("raft mutex poisoned")
                    .cluster_commit_index();
                let msg = build_outbound(consensus, self_id, cluster_commit_id);
                if out_tx.send(msg).await.is_err() {
                    return SessionExit::Disconnected("outbound channel closed".into());
                }
            }
            recv = inbound.message() => {
                match recv {
                    Ok(Some(ReplicationFollowerMessage {
                        message: Some(replication_follower_message::Message::IndexUpdate(upd)),
                    })) => {
                        debug!(
                            "leader_task[{}]: peer={} index_update local_commit={}",
                            self_id, peer.peer_id, upd.local_commit_id
                        );
                    }
                    Ok(Some(_)) => {
                        warn!("leader_task[{}]: peer={} unexpected follower msg", self_id, peer.peer_id);
                    }
                    Ok(None) => {
                        return SessionExit::Disconnected("follower closed stream".into());
                    }
                    Err(e) => {
                        error!("leader_task[{}]: peer={} stream error: {}", self_id, peer.peer_id, e);
                        return SessionExit::Disconnected(format!("stream: {}", e));
                    }
                }
            }
        }
    }
}

fn build_outbound(
    _consensus: &Arc<Consensus>,
    _self_id: u64,
    cluster_commit_id: u64,
) -> ReplicationLeaderMessage {
    let _ = ReplicationLeaderMessageWalUpdate {
        wal_binary: Vec::new(),
        cluster_commit_id,
    };
    ReplicationLeaderMessage {
        message: Some(replication_leader_message::Message::Heartbeat(
            ReplicationLeaderMessageHeartBeat { cluster_commit_id },
        )),
    }
}
