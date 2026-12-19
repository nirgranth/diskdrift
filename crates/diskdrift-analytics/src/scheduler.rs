use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "type", content = "value")]
pub enum ScheduleCadence {
    Manual,
    EveryMinutes(u64),
    Hourly,
    Daily,
}

impl ScheduleCadence {
    pub fn as_duration(&self) -> Option<Duration> {
        match *self {
            ScheduleCadence::Manual => None,
            ScheduleCadence::EveryMinutes(m) => Some(Duration::from_secs(m.max(1) * 60)),
            ScheduleCadence::Hourly => Some(Duration::from_secs(3600)),
            ScheduleCadence::Daily => Some(Duration::from_secs(86_400)),
        }
    }
}

/// Lightweight local background scheduler for periodic filesystem scans.
pub struct ScanScheduler {
    stop_flag: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl ScanScheduler {
    pub fn start<F>(cadence: ScheduleCadence, mut on_trigger: F) -> Self
    where
        F: FnMut() + Send + 'static,
    {
        let stop_flag = Arc::new(AtomicBool::new(false));
        let Some(interval) = cadence.as_duration() else {
            return Self {
                stop_flag,
                handle: None,
            };
        };

        let flag = Arc::clone(&stop_flag);
        let handle = thread::spawn(move || {
            let mut last_run = Instant::now();
            while !flag.load(Ordering::Acquire) {
                thread::sleep(Duration::from_secs(1));
                if flag.load(Ordering::Acquire) {
                    break;
                }
                if last_run.elapsed() >= interval {
                    on_trigger();
                    last_run = Instant::now();
                }
            }
        });

        Self {
            stop_flag,
            handle: Some(handle),
        }
    }

    fn stop_inner(&mut self) {
        self.stop_flag.store(true, Ordering::Release);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }

    pub fn stop(mut self) {
        self.stop_inner();
    }
}

impl Drop for ScanScheduler {
    fn drop(&mut self) {
        self.stop_inner();
    }
}
