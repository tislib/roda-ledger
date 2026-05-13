use crate::cluster_view::{
    ClusterView, ClusterViewLedgerHandlerContext, ClusterViewNodeHandlerContext,
};
use crate::config::Config;
use crate::consensus::Consensus;
use crate::durable::DurablePersistence;
use crate::lifecycle::{spawn_local_thread, spawn_tokio_thread};
use crate::node_handler::NodeHandler;
use crate::{LedgerHandler, Term, Vote};
use ledger::ledger::Ledger;
use proto::ledger::ledger_server::LedgerServer;
use proto::node::node_server::NodeServer;
use raft::{RaftConfig, RaftNode};
use spdlog::{debug, error};
use std::process::exit;
use std::sync::Arc;
use std::thread::JoinHandle;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server as TonicServer;
use crate::replication::Replication;

pub struct ClusterNode {
    config: Config,
    ledger: Arc<Ledger>,
    durable: Arc<DurablePersistence>,

    // shutdown handling
    cancellation_token: CancellationToken,
    handles: Vec<JoinHandle<()>>,
}

impl ClusterNode {
    /// Build (and start) the embedded Ledger and open the durable
    /// term + vote logs under `ledger.storage.data_dir`. The gRPC
    /// server(s) and the raft loop are launched by
    /// [`ClusterNode::run`].
    pub fn new(config: Config) -> std::io::Result<Self> {
        let mut ledger = Ledger::new(config.ledger.clone());
        ledger.start()?;
        let durable = Arc::new(DurablePersistence::open(&config.ledger.storage.data_dir)?);
        debug!(
            "cluster::new: opened durable persistence (term={}, voted_for={:?}, clustered={})",
            durable.term.get_current_term(),
            durable.vote.get_voted_for(),
            config.is_clustered()
        );
        Ok(Self {
            config,
            ledger: Arc::new(ledger),
            durable,
            cancellation_token: Default::default(),
            handles: vec![],
        })
    }

    /// Return the **currently-live** `Arc<Ledger>`. After a
    /// divergence reseed the returned `Arc` may differ from the one
    /// observed before — callers must not retain it across reseeds.
    pub fn ledger(&self) -> Arc<Ledger> {
        self.ledger.clone()
    }

    /// Dispatch to the standalone or clustered bring-up.
    pub fn run(&mut self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if self.config.is_clustered() {
            self.run_clustered()?;
        } else {
            self.run_standalone()?;
        }
        Ok(())
    }

    // ── Standalone bring-up ──────────────────────────────────────────────

    /// Standalone: only the writable client-facing Ledger gRPC. No
    /// raft loop, no Node service, no peers. The Ledger gRPC runs on
    /// its own OS thread + dedicated `current_thread` tokio runtime
    /// (matches the clustered shape so single-node and clustered code
    /// paths share the same isolation model).
    fn run_standalone(&mut self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        todo!("standalone bring-up");
    }

    fn run_clustered(&mut self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // init
        let cluster = self
            .config
            .cluster
            .as_ref()
            .expect("run_clustered requires a clustered config");

        let node_addr = cluster.node.socket_addr()?;
        let self_id = cluster.node.node_id;
        let peer_ids: Vec<u64> = cluster.peers.iter().map(|p| p.peer_id).collect();
        let cluster_view = ClusterView::new(self_id, self.ledger.clone());

        // prepare raft node
        let raft_cfg = RaftConfig::default();
        let seed = seed_for(self_id);
        let persistence = DurablePersistence {
            term: self.durable.term.clone(),
            vote: self.durable.vote.clone(),
        };

        // setup grpc server handlers
        let config = Arc::new(self.config.clone());
        let ledger = self.ledger.clone();
        let ledger_handler_context = cluster_view.ledger_handler_context();
        let cancellation_token = self.cancellation_token.clone();
        let term = self.durable.term.clone();
        let vote = self.durable.vote.clone();
        let ledger_handler_thread_handle = spawn_tokio_thread("ledger-grpc", async move {
            let client_server = ClusterNode::run_ledger_server(
                config,
                ledger,
                ledger_handler_context,
                cancellation_token,
                term,
                vote,
            );
            if let Err(e) = client_server.await {
                error!("ledger gRPC server exited: {}", e);
                exit(1);
            }
        })?;
        let config = Arc::new(self.config.clone());
        let ledger = self.ledger.clone();
        let node_handler_context = cluster_view.node_handler_context();
        let cancellation_token = self.cancellation_token.clone();
        let node_handler_thread_handle = spawn_tokio_thread("node-grpc", async move {
            let node_server = ClusterNode::run_node_server(
                config,
                ledger,
                node_handler_context,
                cancellation_token,
            );
            if let Err(e) = node_server.await {
                error!("node gRPC server exited: {}", e);
                exit(1);
            }
        })?;

        // setup consensus
        let ledger = self.ledger.clone();
        let consensus_handler = cluster_view.consensus_context();
        let cancellation_token = self.cancellation_token.clone();
        let config = self.config.clone();
        let consensus_thread_handle = spawn_tokio_thread("consensus", async move {
            let node = RaftNode::new(self_id, peer_ids, persistence, raft_cfg, seed);
            let consensus = Consensus::new(ledger, config, node, consensus_handler);
            consensus.run(cancellation_token).await;
        })?;

        // setup replication
        let ledger = self.ledger.clone();
        let replication_handler = cluster_view.replication_context();
        let cancellation_token = self.cancellation_token.clone();
        let replication_thread_handle = spawn_tokio_thread("replication", async move {
            let consensus = Replication::new(ledger, replication_handler);
            consensus.run(cancellation_token).await;
        })?;

        self.handles.push(ledger_handler_thread_handle);
        self.handles.push(node_handler_thread_handle);
        self.handles.push(consensus_thread_handle);
        self.handles.push(replication_thread_handle);

        Ok(())
    }

    // ── Clustered bring-up ───────────────────────────────────────────────
    pub async fn run_ledger_server(
        config: Arc<Config>,
        ledger: Arc<Ledger>,
        ledger_handler_context: ClusterViewLedgerHandlerContext,
        cancellation_token: CancellationToken,
        term: Arc<Term>,
        vote: Arc<Vote>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let addr = config.server.socket_addr()?;

        let handler = LedgerHandler::new(ledger, ledger_handler_context, term, vote);

        debug!("Ledger gRPC server listening on {}", addr);

        let reflection_service = tonic_reflection::server::Builder::configure()
            .register_encoded_file_descriptor_set(proto::ledger::FILE_DESCRIPTOR_SET)
            .build_v1()?;

        TonicServer::builder()
            .add_service(LedgerServer::new(handler))
            .add_service(reflection_service)
            .serve_with_shutdown(addr, async move {
                cancellation_token.cancelled().await;
            })
            .await?;

        debug!("Ledger gRPC server shut down cleanly");

        Ok(())
    }

    pub async fn run_node_server(
        config: Arc<Config>,
        ledger: Arc<Ledger>,
        node_handler_context: ClusterViewNodeHandlerContext,
        cancellation_token: CancellationToken,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let addr = config.server.socket_addr()?;

        let handler = NodeHandler::new(ledger, node_handler_context);

        debug!("Ledger gRPC server listening on {}", addr);

        let reflection_service = tonic_reflection::server::Builder::configure()
            .register_encoded_file_descriptor_set(proto::ledger::FILE_DESCRIPTOR_SET)
            .build_v1()?;

        TonicServer::builder()
            .add_service(NodeServer::new(handler))
            .add_service(reflection_service)
            .serve_with_shutdown(addr, async move {
                cancellation_token.cancelled().await;
            })
            .await?;

        debug!("Node gRPC server shut down cleanly");

        Ok(())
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

impl Drop for ClusterNode {
    fn drop(&mut self) {
        self.cancellation_token.cancel();

        let handles = std::mem::take(&mut self.handles);
        for handle in handles {
            handle.join().unwrap();
        }
    }
}
