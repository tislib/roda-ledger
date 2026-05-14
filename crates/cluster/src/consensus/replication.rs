use super::consensus::Consensus;
use tokio_util::sync::CancellationToken;

impl Consensus {
    pub async fn run_replication_loop(&self, _cancel: CancellationToken) -> Result<(), String> {
        todo!()
    }
}
