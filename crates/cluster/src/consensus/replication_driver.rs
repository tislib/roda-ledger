use crate::config::PeerConfig;
use crate::consensus::consensus::Consensus;
use crate::consensus::replication::ReplicationInputStream;
use proto::node::node_client::NodeClient;
use proto::node::{
    ReplicationFollowerMessage, ReplicationFollowerMessageIndexUpdate, ReplicationLeaderMessage,
    ReplicationLeaderMessageHandshake, ReplicationLeaderMessageHeartBeat,
    ReplicationLeaderMessageWalUpdate, replication_follower_message, replication_leader_message,
};
use raft::{AppendResult, Role};
use spdlog::{debug, error, warn};
use std::sync::Arc;
use std::time::{Duration, Instant};
use storage::{WalTailer, decode_records};
use tokio::sync::mpsc;
use tokio::sync::mpsc::Sender;
use tokio::task::JoinSet;
use tokio::time::sleep;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::{Status, transport::Channel};

const RECONNECT_BACKOFF: Duration = Duration::from_millis(100);
const PEER_CONNECT_TIMEOUT: Duration = Duration::from_millis(200);

impl Consensus {
    pub async fn run_replication_driver(
        self: Arc<Self>,
        cancel: CancellationToken,
    ) -> Result<(), String> {
        let input_rx = self
            .replication_input_rx
            .lock()
            .expect("replication_input_rx mutex poisoned")
            .take()
            .ok_or("replication driver started twice")?;

        let stream_loop = tokio::spawn({
            let this = self.clone();
            let c = cancel.clone();
            async move { this.replication_stream_loop(input_rx, c).await }
        });
        let push_loop = tokio::spawn({
            let this = self.clone();
            let c = cancel.clone();
            async move { this.replication_push_loop(c).await }
        });

        cancel.cancelled().await;
        let _ = stream_loop.await;
        let _ = push_loop.await;
        debug!("replication_driver: exited");
        Ok(())
    }

    async fn replication_stream_loop(
        self: Arc<Self>,
        mut input_rx: mpsc::Receiver<ReplicationInputStream>,
        cancel: CancellationToken,
    ) {
        let mut active_cancel: Option<CancellationToken> = None;
        let mut tasks: JoinSet<()> = JoinSet::new();
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                maybe = input_rx.recv() => {
                    let Some(stream) = maybe else { break };
                    if let Some(prev) = active_cancel.take() { prev.cancel(); }
                    let ct = cancel.child_token();
                    active_cancel = Some(ct.clone());
                    let this = self.clone();
                    tasks.spawn(async move {
                        run_follower_session(this, stream, ct).await;
                    });
                }
                joined = tasks.join_next(), if !tasks.is_empty() => {
                    if let Some(Err(e)) = joined {
                        warn!("follower session joined with error: {}", e);
                    }
                }
            }
        }
        if let Some(c) = active_cancel.take() {
            c.cancel();
        }
        while tasks.join_next().await.is_some() {}
    }

    async fn replication_push_loop(self: Arc<Self>, cancel: CancellationToken) {
        let mut role_rx = self.role_subscribe();
        let mut leader_cancel: Option<CancellationToken> = None;
        let mut peer_tasks: JoinSet<()> = JoinSet::new();

        let poll = Duration::from_millis(
            self.config
                .cluster
                .as_ref()
                .map(|c| c.replication_poll_ms)
                .unwrap_or(50),
        );
        let mut ticker = tokio::time::interval(poll);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            let role = *role_rx.borrow_and_update();
            match role {
                Role::Leader => {
                    if leader_cancel.is_none() {
                        let lc = cancel.child_token();
                        leader_cancel = Some(lc.clone());
                        let peers: Vec<PeerConfig> = self.config.other_peers().cloned().collect();
                        for peer in peers {
                            let this = self.clone();
                            let ct = lc.clone();
                            peer_tasks.spawn(async move {
                                run_peer_push(this, peer, ct).await;
                            });
                        }
                    }
                    // Keep the leader's local_commit_index synced with
                    // the ledger so the quorum self-slot advances even
                    // in a single-node cluster with no peer tasks.
                    let ledger_commit = self.ledger.last_commit_id();
                    self.raft_node
                        .lock()
                        .expect("raft mutex poisoned")
                        .advance_local_index(ledger_commit);
                }
                _ => {
                    if let Some(lc) = leader_cancel.take() {
                        lc.cancel();
                        while peer_tasks.join_next().await.is_some() {}
                    }
                }
            }
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                _ = ticker.tick() => {}
                changed = role_rx.changed() => {
                    if changed.is_err() { break; }
                }
            }
        }
        if let Some(lc) = leader_cancel.take() {
            lc.cancel();
        }
        while peer_tasks.join_next().await.is_some() {}
    }
}

async fn run_follower_session(
    consensus: Arc<Consensus>,
    stream: ReplicationInputStream,
    cancel: CancellationToken,
) {
    let ReplicationInputStream { mut inbound, tx } = stream;

    let hs = tokio::select! {
        biased;
        _ = cancel.cancelled() => return,
        msg = inbound.message() => match msg {
            Ok(Some(ReplicationLeaderMessage {
                message: Some(replication_leader_message::Message::Handshake(h)),
            })) => h,
            Ok(Some(_)) => {
                error!("follower_session: first frame was not Handshake");
                return;
            }
            Ok(None) => {
                debug!("follower_session: stream closed before handshake");
                return;
            }
            Err(e) => {
                error!("follower_session: handshake recv error: {}", e);
                return;
            }
        },
    };

    debug!(
        "follower_session: got handshake leader={} term={} prev_log_tx_id={} prev_log_term={}",
        hs.leader_id, hs.leader_term, hs.prev_log_tx_id, hs.prev_log_term
    );
    let resp = consensus.replication_follower_handshake(hs).await;
    debug!(
        "follower_session: handshake decision success={} reject={} last_term_curr_tx_id={}",
        resp.success, resp.reject_reason, resp.last_term_curr_tx_id
    );
    let accepted = resp.success;
    let _ = tx
        .send(Ok(ReplicationFollowerMessage {
            message: Some(replication_follower_message::Message::HandshakeResponse(
                resp,
            )),
        }))
        .await;
    if !accepted {
        return;
    }

    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            msg = inbound.message() => match msg {
                Ok(Some(ReplicationLeaderMessage { message: Some(m) })) => match m {
                    replication_leader_message::Message::WalUpdate(u) => {
                        if !apply_wal_update(&consensus, &tx, u).await { return; }
                    }
                    replication_leader_message::Message::Heartbeat(h) => {
                        if !apply_heartbeat(&consensus, &tx, h).await { return; }
                    }
                    replication_leader_message::Message::Handshake(_) => {
                        error!("follower_session: unexpected mid-stream handshake");
                        return;
                    }
                },
                Ok(_) => return,
                Err(e) => {
                    debug!("follower_session: transport closed: {}", e);
                    return;
                }
            }
        }
    }
}

async fn apply_wal_update(
    c: &Arc<Consensus>,
    tx: &Sender<Result<ReplicationFollowerMessage, Status>>,
    u: ReplicationLeaderMessageWalUpdate,
) -> bool {
    let entries = decode_records(&u.wal_binary);
    let count = entries.len();
    if let Err(e) = c.ledger.append_wal_entries(entries) {
        error!("apply_wal_update: append_wal_entries failed: {}", e);
        return false;
    }
    let local_commit_id = c.ledger.last_commit_id();
    debug!(
        "apply_wal_update: applied bytes={} records={} local_commit_id={} leader_cluster_commit={}",
        u.wal_binary.len(),
        count,
        local_commit_id,
        u.cluster_commit_id
    );
    {
        let mut node = c.raft_node.lock().expect("raft mutex poisoned");
        node.note_leader_activity(Instant::now());
        node.advance_local_index(local_commit_id);
        node.advance_cluster_index(u.cluster_commit_id);
    }
    tx.send(Ok(ReplicationFollowerMessage {
        message: Some(replication_follower_message::Message::IndexUpdate(
            ReplicationFollowerMessageIndexUpdate { local_commit_id },
        )),
    }))
    .await
    .is_ok()
}

async fn apply_heartbeat(
    c: &Arc<Consensus>,
    tx: &Sender<Result<ReplicationFollowerMessage, Status>>,
    h: ReplicationLeaderMessageHeartBeat,
) -> bool {
    let local_commit_id = c.ledger.last_commit_id();
    {
        let mut node = c.raft_node.lock().expect("raft mutex poisoned");
        node.note_leader_activity(Instant::now());
        // Sync local_commit_index from the ledger so the subsequent
        // advance_cluster_index doesn't clamp to a stale value.
        node.advance_local_index(local_commit_id);
        node.advance_cluster_index(h.cluster_commit_id);
    }
    tx.send(Ok(ReplicationFollowerMessage {
        message: Some(replication_follower_message::Message::IndexUpdate(
            ReplicationFollowerMessageIndexUpdate { local_commit_id },
        )),
    }))
    .await
    .is_ok()
}

async fn run_peer_push(
    consensus: Arc<Consensus>,
    peer: PeerConfig,
    cancel: CancellationToken,
) {
    let tick = Duration::from_millis(
        consensus
            .config
            .cluster
            .as_ref()
            .map(|c| c.replication_poll_ms)
            .unwrap_or(50),
    );
    let max_bytes = consensus
        .config
        .cluster
        .as_ref()
        .map(|c| c.append_entries_max_bytes)
        .unwrap_or(64 * 1024);

    // After a handshake reject, retry with the follower's reported
    // last_term_curr_tx_id instead of walking back via reconnects.
    let mut anchor_override: Option<u64> = None;

    loop {
        if cancel.is_cancelled() {
            return;
        }

        let mut client = match tokio::time::timeout(
            PEER_CONNECT_TIMEOUT,
            NodeClient::<Channel>::connect(peer.host.clone()),
        )
        .await
        {
            Ok(Ok(c)) => c,
            _ => {
                if !backoff_or_cancel(&cancel).await {
                    return;
                }
                continue;
            }
        };

        let (out_tx, out_rx) = mpsc::channel::<ReplicationLeaderMessage>(64);
        let outbound = ReceiverStream::new(out_rx);
        let mut inbound = match client.replication(outbound).await {
            Ok(r) => r.into_inner(),
            Err(e) => {
                debug!("peer={}: open stream failed: {}", peer.peer_id, e);
                if !backoff_or_cancel(&cancel).await {
                    return;
                }
                continue;
            }
        };

        let snap = consensus
            .replication_leader_handshake_snapshot(peer.peer_id, anchor_override);
        let handshake = ReplicationLeaderMessage {
            message: Some(replication_leader_message::Message::Handshake(
                ReplicationLeaderMessageHandshake {
                    leader_id: snap.self_id,
                    leader_term: snap.term,
                    leader_term_first_tx_id: snap.term_first_tx,
                    prev_log_tx_id: snap.prev_log_tx_id,
                    prev_log_term: snap.prev_log_term,
                    leader_commit: snap.leader_commit,
                },
            )),
        };
        if out_tx.send(handshake).await.is_err() {
            if !backoff_or_cancel(&cancel).await {
                return;
            }
            continue;
        }

        let hs_resp = tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            r = inbound.message() => match r {
                Ok(Some(ReplicationFollowerMessage {
                    message: Some(replication_follower_message::Message::HandshakeResponse(h)),
                })) => {
                    if !h.success {
                        debug!(
                            "peer={}: handshake rejected reason={} last_term={} last_term_curr_tx_id={}",
                            peer.peer_id, h.reject_reason, h.last_term, h.last_term_curr_tx_id
                        );
                        // Retry the next handshake anchored at what the
                        // follower says it has, instead of walking back
                        // via repeated reconnects.
                        anchor_override = Some(h.last_term_curr_tx_id);
                        if !backoff_or_cancel(&cancel).await { return; }
                        continue;
                    }
                    h
                }
                Ok(Some(_)) => {
                    debug!("peer={}: handshake: unexpected non-handshake frame", peer.peer_id);
                    if !backoff_or_cancel(&cancel).await { return; }
                    continue;
                }
                Ok(None) => {
                    debug!("peer={}: handshake: stream closed", peer.peer_id);
                    if !backoff_or_cancel(&cancel).await { return; }
                    continue;
                }
                Err(e) => {
                    debug!("peer={}: handshake: recv error: {}", peer.peer_id, e);
                    if !backoff_or_cancel(&cancel).await { return; }
                    continue;
                }
            }
        };

        {
            let mut node = consensus.raft_node.lock().expect("raft mutex poisoned");
            if let Some(mut pr) = node.replication().peer(peer.peer_id) {
                pr.append_result(
                    Instant::now(),
                    AppendResult::Success {
                        term: snap.term,
                        last_commit_id: hs_resp.last_term_curr_tx_id,
                    },
                );
            }
        }
        debug!(
            "peer={}: handshake accepted, seeded match_index={}",
            peer.peer_id, hs_resp.last_term_curr_tx_id
        );
        anchor_override = None;

        let mut tailer = consensus.ledger.wal_tailer();
        let mut next_tx = hs_resp.last_term_curr_tx_id + 1;
        let mut buffer = vec![0u8; max_bytes];
        // `interval` (not `sleep`) so a high-rate inbound IndexUpdate
        // stream cannot starve the heartbeat/push cadence — each
        // `select!` iteration recreates `sleep`, which would reset
        // the deadline indefinitely under recv pressure.
        let mut ticker = tokio::time::interval(tick);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                _ = ticker.tick() => {
                    if !push_one(&consensus, &out_tx, &mut tailer, &mut buffer, &mut next_tx).await {
                        break;
                    }
                }
                recv = inbound.message() => match recv {
                    Ok(Some(ReplicationFollowerMessage {
                        message: Some(replication_follower_message::Message::IndexUpdate(u)),
                    })) => {
                        let mut node = consensus.raft_node.lock().expect("raft mutex poisoned");
                        let term = node.current_term();
                        if let Some(mut pr) = node.replication().peer(peer.peer_id) {
                            pr.append_result(
                                Instant::now(),
                                AppendResult::Success {
                                    term,
                                    last_commit_id: u.local_commit_id,
                                },
                            );
                        }
                    }
                    Ok(_) => break,
                    Err(e) => {
                        debug!("peer={}: stream recv error: {}", peer.peer_id, e);
                        break;
                    }
                }
            }
        }

        if !backoff_or_cancel(&cancel).await {
            return;
        }
    }
}

async fn push_one(
    c: &Arc<Consensus>,
    out_tx: &mpsc::Sender<ReplicationLeaderMessage>,
    tailer: &mut WalTailer,
    buffer: &mut [u8],
    next_tx: &mut u64,
) -> bool {
    // Keep the leader's local_commit_index in sync with the ledger so
    // its quorum self-slot can advance.
    let ledger_commit = c.ledger.last_commit_id();
    let cluster_commit_id = {
        let mut node = c.raft_node.lock().expect("raft mutex poisoned");
        node.advance_local_index(ledger_commit);
        node.cluster_commit_index()
    };

    let n = tailer.tail(*next_tx, buffer) as usize;
    if n == 0 {
        let m = ReplicationLeaderMessage {
            message: Some(replication_leader_message::Message::Heartbeat(
                ReplicationLeaderMessageHeartBeat { cluster_commit_id },
            )),
        };
        return out_tx.send(m).await.is_ok();
    }
    let records = decode_records(&buffer[..n]);
    let max_tx = records.iter().map(|e| e.tx_id()).max().unwrap_or(*next_tx);
    debug!(
        "push_one: WalUpdate next_tx={} bytes={} records={} max_tx={} cluster_commit={}",
        *next_tx,
        n,
        records.len(),
        max_tx,
        cluster_commit_id
    );
    let m = ReplicationLeaderMessage {
        message: Some(replication_leader_message::Message::WalUpdate(
            ReplicationLeaderMessageWalUpdate {
                wal_binary: buffer[..n].to_vec(),
                cluster_commit_id,
            },
        )),
    };
    if out_tx.send(m).await.is_err() {
        return false;
    }
    *next_tx = max_tx + 1;
    true
}

/// Returns `false` when the cancel fired during backoff.
async fn backoff_or_cancel(cancel: &CancellationToken) -> bool {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => false,
        _ = sleep(RECONNECT_BACKOFF) => true,
    }
}
