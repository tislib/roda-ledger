use crate::cluster_view::ClusterViewReplicationContext;
use ledger::ledger::Ledger;
use raft::{NodeId, Role};
use std::sync::Arc;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

type Slot = Option<(CancellationToken, JoinHandle<()>)>;

pub(crate) struct Replication {
    ledger: Arc<Ledger>,
    ctx: ClusterViewReplicationContext,
}

impl Replication {
    pub(crate) fn new(ledger: Arc<Ledger>, ctx: ClusterViewReplicationContext) -> Self {
        Self { ledger, ctx }
    }

    pub(crate) async fn run(mut self, cancellation_token: CancellationToken) {
        let mut prev_role = Role::Initializing;
        let mut leader: Slot = None;
        let mut follower: Slot = None;

        let mut role_listener = self.ctx.role_listener();

        while role_listener.changed().await.is_ok() {
            let role = *role_listener.borrow_and_update();
            if prev_role == role {
                continue;
            }

            match role {
                Role::Leader => {
                    Self::cancel(&mut follower).await;
                    if leader.is_none() {}
                }
                Role::Follower => {
                    Self::cancel(&mut leader).await;
                    if follower.is_none() {}
                }
                _ => {
                    Self::cancel(&mut leader).await;
                    Self::cancel(&mut follower).await;
                }
            }

            prev_role = role;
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
}
