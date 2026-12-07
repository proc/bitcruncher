use parking_lot::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Global token bucket. Rate 0 means unlimited (a single atomic load on the fast path).
pub struct RateLimiter {
    rate: AtomicU64,
    state: Mutex<(f64, Instant)>,
}

impl RateLimiter {
    pub fn new(rate: u64) -> Self {
        Self { rate: AtomicU64::new(rate), state: Mutex::new((0.0, Instant::now())) }
    }
    pub fn set_rate(&self, bytes_per_sec: u64) {
        self.rate.store(bytes_per_sec, Ordering::Relaxed);
    }
    pub fn limited(&self) -> bool {
        self.rate.load(Ordering::Relaxed) != 0
    }
    pub async fn acquire(&self, n: usize) {
        let rate = self.rate.load(Ordering::Relaxed);
        if rate == 0 {
            return;
        }
        let wait = {
            let mut s = self.state.lock();
            let now = Instant::now();
            let rate = rate as f64;
            // Allow up to half a second of burst.
            s.0 = (s.0 + now.duration_since(s.1).as_secs_f64() * rate).min(rate * 0.5);
            s.1 = now;
            s.0 -= n as f64;
            if s.0 >= 0.0 {
                return;
            }
            (-s.0 / rate).min(10.0)
        };
        tokio::time::sleep(Duration::from_secs_f64(wait)).await;
    }
}
