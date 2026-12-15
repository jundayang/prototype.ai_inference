use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Instant,
};
/// Optional fixed one-second admission window; zero disables the limit.
pub struct RateLimit {
    started: Instant,
    window: AtomicU64,
}
impl Default for RateLimit {
    fn default() -> Self {
        Self {
            started: Instant::now(),
            window: AtomicU64::new(0),
        }
    }
}
impl RateLimit {
    pub fn allow(&self, limit: u32) -> bool {
        if limit == 0 {
            return true;
        }
        let second = (self.started.elapsed().as_secs() as u32) as u64;
        let mut old = self.window.load(Ordering::Relaxed);
        loop {
            let count = if old >> 32 == second { old as u32 } else { 0 };
            if count >= limit {
                return false;
            }
            let new = (second << 32) | (count + 1) as u64;
            match self
                .window
                .compare_exchange_weak(old, new, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => return true,
                Err(actual) => old = actual,
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fixed_window_is_bounded() {
        let rate = RateLimit::default();
        assert!(rate.allow(2));
        assert!(rate.allow(2));
        assert!(!rate.allow(2));
        assert!(rate.allow(0));
    }
}
