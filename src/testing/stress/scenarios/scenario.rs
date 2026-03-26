use crate::ledger::Ledger;
use crate::testing::reporting::{Reporter, RunResult, WorkloadMetrics};
use crate::testing::stress::direct_workload_client::DirectWorkloadClient;
use std::error::Error;
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

pub trait Scenario {
    fn name(&self) -> String;
    fn duration(&self) -> Duration;

    fn execute(
        &self,
        client: DirectWorkloadClient,
        metrics: Arc<WorkloadMetrics>,
    ) -> Result<JoinHandle<()>, Box<dyn Error>>;

    fn run(&self) -> Result<RunResult, Box<dyn Error>> {
        let data_dir = std::path::Path::new("data");
        if data_dir.exists() {
            std::fs::remove_dir_all(data_dir)?;
        }

        let run_result = {
            let mut ledger = Ledger::new(Default::default());
            ledger.start();
            let ledger = Arc::new(ledger);

            let mut reporter = Reporter::new(self.name(), self.duration(), ledger);
            let client = reporter.client();
            let metrics = reporter.metrics();

            let workload_handle = self.execute(client, metrics)?;

            reporter.run_loop();

            let _ = workload_handle.join();

            reporter.finish()
        };

        if data_dir.exists() {
            std::fs::remove_dir_all(data_dir)?;
        }

        Ok(run_result)
    }
}
