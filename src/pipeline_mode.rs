use std::hint;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PipelineMode {
    LowLatency,
    #[default]
    Balanced,
    LowCpu,
}

struct Thresholds {
    spin_until: u64,
    yield_until: u64,
}

impl PipelineMode {
    fn thresholds(&self) -> Thresholds {
        match self {
            PipelineMode::LowLatency => Thresholds {
                spin_until: u64::MAX,
                yield_until: u64::MAX,
            },
            PipelineMode::Balanced => Thresholds {
                spin_until: 0,
                yield_until: 10_000,
            },
            PipelineMode::LowCpu => Thresholds {
                spin_until: 0,
                yield_until: 100,
            },
        }
    }

    #[inline(always)]
    pub fn wait_strategy(&self, retry_count: u64) {
        if *self == PipelineMode::LowLatency {
            return;
        }

        let thresholds = self.thresholds();
        if retry_count < thresholds.spin_until {
            hint::spin_loop();
        } else if retry_count < thresholds.yield_until {
            std::thread::yield_now();
        } else {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}
