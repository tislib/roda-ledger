use crate::cluster_view::{ClusterViewReplicationContext, ReplicationCommand};
use crate::config::Config;
use ledger::ledger::Ledger;
use proto::node::{ReplicationFollowerMessage, ReplicationLeaderMessage};
use raft::{
    AppendEntriesDecision, AppendEntriesRequest, AppendResult, LogEntryRange, NodeId, Role,
};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tonic::Streaming;

type Slot = Option<(CancellationToken, JoinHandle<()>)>;

pub(crate) struct Replication {
    ledger: Arc<Ledger>,
    config: Arc<Config>,
    ctx: Arc<ClusterViewReplicationContext>,
}

impl Replication {
    pub(crate) fn new(
        ledger: Arc<Ledger>,
        config: Arc<Config>,
        ctx: ClusterViewReplicationContext,
    ) -> Self {
        Self {
            ledger,
            config,
            ctx: Arc::new(ctx),
        }
    }

    pub(crate) async fn run(self, cancellation_token: CancellationToken) {
        let mut prev_role = Role::Initializing;
        let mut leader: Slot = None;
        let mut follower: Slot = None;
        let mut role_listener = self.ctx.role_listener();

        loop {
            tokio::select! {
                _ = cancellation_token.cancelled() => break,
                changed = role_listener.changed() => {
                    if changed.is_err() { break; }
                    let role = *role_listener.borrow_and_update();
                    if prev_role == role { continue; }

                    match role {
                        Role::Leader => {
                            Self::cancel(&mut follower).await;
                            if leader.is_none() {
                                leader = Some(Self::spawn_leader(
                                    self.ledger.clone(),
                                    self.config.clone(),
                                    self.ctx.clone(),
                                ));
                            }
                        }
                        Role::Follower => {
                            Self::cancel(&mut leader).await;
                            if follower.is_none() {
                                follower = Some(Self::spawn_follower(
                                    self.ledger.clone(),
                                    self.ctx.clone(),
                                ));
                            }
                        }
                        _ => {
                            Self::cancel(&mut leader).await;
                            Self::cancel(&mut follower).await;
                        }
                    }

                    prev_role = role;
                }
            }
        }

        Self::cancel(&mut leader).await;
        Self::cancel(&mut follower).await;
    }

    async fn cancel(slot: &mut Slot) {
        if let Some((tok, handle)) = slot.take() {
            tok.cancel();
            let _ = handle.await;
        }
    }

    fn spawn_leader(
        ledger: Arc<Ledger>,
        config: Arc<Config>,
        ctx: Arc<ClusterViewReplicationContext>,
    ) -> (CancellationToken, JoinHandle<()>) {
        let token = CancellationToken::new();
        let t = token.clone();
        let handle = tokio::spawn(async move {
            run_leader(ledger, config, ctx, t).await;
        });
        (token, handle)
    }

    fn spawn_follower(
        ledger: Arc<Ledger>,
        ctx: Arc<ClusterViewReplicationContext>,
    ) -> (CancellationToken, JoinHandle<()>) {
        let token = CancellationToken::new();
        let t = token.clone();
        let handle = tokio::spawn(async move {
            run_follower(ledger, ctx, t).await;
        });
        (token, handle)
    }
}

async fn run_leader(
    ledger: Arc<Ledger>,
    config: Arc<Config>,
    ctx: Arc<ClusterViewReplicationContext>,
    cancellation_token: CancellationToken,
) {
    let peers: Vec<(NodeId, String)> = config
        .other_peers()
        .map(|p| (p.peer_id, p.host.clone()))
        .collect();
    let mut handles = Vec::with_capacity(peers.len());
    for (peer_id, host) in peers {
        let ledger = ledger.clone();
        let ctx = ctx.clone();
        let token = cancellation_token.clone();
        handles.push(tokio::spawn(run_peer_outbound(
            peer_id, host, ledger, ctx, token,
        )));
    }
    cancellation_token.cancelled().await;
    for h in handles {
        let _ = h.await;
    }
}

async fn run_peer_outbound(
    peer_id: NodeId,
    host: String,
    ledger: Arc<Ledger>,
    ctx: Arc<ClusterViewReplicationContext>,
    cancellation_token: CancellationToken,
) {
    use proto::node::node_client::NodeClient;
    use tokio_stream::wrappers::ReceiverStream;

    while !cancellation_token.is_cancelled() {
        let mut client = match NodeClient::connect(host.clone()).await {
            Ok(c) => c,
            Err(_) => {
                tokio::select! {
                    _ = cancellation_token.cancelled() => return,
                    _ = tokio::time::sleep(Duration::from_millis(100)) => continue,
                }
            }
        };

        let (out_tx, out_rx) = mpsc::channel::<ReplicationLeaderMessage>(16);
        let inbound = match client.replication(ReceiverStream::new(out_rx)).await {
            Ok(resp) => resp.into_inner(),
            Err(_) => continue,
        };

        peer_stream_loop(peer_id, &ledger, &ctx, &cancellation_token, out_tx, inbound).await;
    }
}

async fn peer_stream_loop(
    peer_id: NodeId,
    ledger: &Arc<Ledger>,
    ctx: &Arc<ClusterViewReplicationContext>,
    cancellation_token: &CancellationToken,
    out_tx: mpsc::Sender<ReplicationLeaderMessage>,
    mut inbound: Streaming<ReplicationFollowerMessage>,
) {
    loop {
        if cancellation_token.is_cancelled() {
            return;
        }
        let now = Instant::now();
        let Some(req) = ctx.get_append_range(peer_id, now).await else {
            return;
        };
        let wal_bytes = read_wal_bytes(ledger, req.entries);
        let msg = build_leader_msg(&req, wal_bytes);
        if out_tx.send(msg).await.is_err() {
            return;
        }

        let resp = tokio::select! {
            _ = cancellation_token.cancelled() => return,
            r = inbound.message() => r,
        };
        let Ok(Some(resp)) = resp else {
            return;
        };
        let result = decode_follower_msg(resp);
        ctx.append_result(peer_id, Instant::now(), result).await;
        ctx.advance_commit_index(ledger.last_commit_id()).await;
    }
}

fn read_wal_bytes(_ledger: &Arc<Ledger>, _range: LogEntryRange) -> Vec<u8> {
    // TODO(impl-later): use ledger.wal_tailer() to read [from..=to] bytes.
    Vec::new()
}

fn build_leader_msg(req: &AppendEntriesRequest, wal_bytes: Vec<u8>) -> ReplicationLeaderMessage {
    // TODO(impl-later): proto oneof only carries WalUpdate today.
    use proto::node::ReplicationLeaderMessageWalUpdate;
    use proto::node::replication_leader_message::Message;
    ReplicationLeaderMessage {
        message: Some(Message::WalUpdate(ReplicationLeaderMessageWalUpdate {
            wal_binary: wal_bytes,
            local_commit_id: req.leader_commit,
            cluster_commit_id: req.leader_commit,
        })),
    }
}

fn decode_follower_msg(_msg: ReplicationFollowerMessage) -> AppendResult {
    // TODO(impl-later): proto oneof only carries HandshakeResponse today.
    AppendResult::Timeout
}

async fn run_follower(
    ledger: Arc<Ledger>,
    ctx: Arc<ClusterViewReplicationContext>,
    cancellation_token: CancellationToken,
) {
    let mut rx = ctx.replication_command_receiver().await;
    loop {
        tokio::select! {
            _ = cancellation_token.cancelled() => break,
            cmd = rx.recv() => {
                let Some(cmd) = cmd else { break; };
                match cmd {
                    ReplicationCommand::Replication { inbound, outbound } => {
                        service_inbound_stream(
                            inbound, outbound, &ledger, &ctx, &cancellation_token,
                        ).await;
                    }
                }
            }
        }
    }
}

async fn service_inbound_stream(
    mut inbound: Streaming<ReplicationLeaderMessage>,
    outbound: mpsc::Sender<Result<ReplicationFollowerMessage, tonic::Status>>,
    ledger: &Arc<Ledger>,
    ctx: &Arc<ClusterViewReplicationContext>,
    cancellation_token: &CancellationToken,
) {
    loop {
        let msg = tokio::select! {
            _ = cancellation_token.cancelled() => return,
            m = inbound.message() => m,
        };
        let Ok(Some(msg)) = msg else {
            return;
        };
        let decision = forward_to_raft(&msg, ctx).await;
        let reply = handle_decision(decision, &msg, ledger, ctx).await;
        if outbound.send(Ok(reply)).await.is_err() {
            return;
        }
    }
}

async fn forward_to_raft(
    _msg: &ReplicationLeaderMessage,
    ctx: &Arc<ClusterViewReplicationContext>,
) -> AppendEntriesDecision {
    // TODO(impl-later): decode prev_log_tx_id/term/from/to/leader_commit from msg.
    ctx.validate_append_entries_request(
        Instant::now(),
        0,
        0,
        0,
        0,
        LogEntryRange::empty(),
        0,
    )
    .await
}

async fn handle_decision(
    decision: AppendEntriesDecision,
    _msg: &ReplicationLeaderMessage,
    ledger: &Arc<Ledger>,
    ctx: &Arc<ClusterViewReplicationContext>,
) -> ReplicationFollowerMessage {
    // TODO(impl-later): on Accept{Some(range)}: decode_records → ledger.append_wal_entries.
    let _ = decision;
    ctx.advance_commit_index(ledger.last_commit_id()).await;
    use proto::node::ReplicationFollowerMessageHandshakeResponse;
    use proto::node::replication_follower_message::Message;
    ReplicationFollowerMessage {
        message: Some(Message::HandshakeResponse(
            ReplicationFollowerMessageHandshakeResponse::default(),
        )),
    }
}
