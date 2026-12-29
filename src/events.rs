use parking_lot::Mutex;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EventBufferStats {
    pub capacity: usize,
    pub len: usize,
    pub pushed: u64,
    pub dropped: u64,
}

/// A bounded FIFO event buffer that drops the oldest event when full.
///
/// The queue is intended for diagnostics and internal signals. Its capacity is
/// fixed at construction, and dropped events are counted for observability.
pub struct EventBuffer<T> {
    capacity: usize,
    queue: Mutex<VecDeque<T>>,
    pushed: AtomicU64,
    dropped: AtomicU64,
}

impl<T> EventBuffer<T> {
    pub fn new(capacity: usize) -> Option<Self> {
        (capacity > 0).then_some(Self {
            capacity,
            queue: Mutex::new(VecDeque::with_capacity(capacity)),
            pushed: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
        })
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn push(&self, event: T) {
        let mut queue = self.queue.lock();
        if queue.len() == self.capacity {
            let _ = queue.pop_front();
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
        queue.push_back(event);
        self.pushed.fetch_add(1, Ordering::Relaxed);
    }

    pub fn pop(&self) -> Option<T> {
        self.queue.lock().pop_front()
    }

    pub fn drain(&self, limit: usize) -> Vec<T> {
        let mut queue = self.queue.lock();
        let count = limit.min(queue.len());
        queue.drain(..count).collect()
    }

    pub fn len(&self) -> usize {
        self.queue.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.queue.lock().is_empty()
    }

    pub fn pushed(&self) -> u64 {
        self.pushed.load(Ordering::Relaxed)
    }

    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    pub fn stats(&self) -> EventBufferStats {
        EventBufferStats {
            capacity: self.capacity,
            len: self.len(),
            pushed: self.pushed(),
            dropped: self.dropped(),
        }
    }
}
