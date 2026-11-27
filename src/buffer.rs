//! The bounded reader→adapter frame queue. One per (session, adapter) pair, so a stuck
//! downstream fills exactly one queue. Its bound and overflow policy come from `[buffer]`.
//!
//! Pushing never waits, whatever the policy. The reader keeps draining the sender's socket,
//! so nothing piles up inside FreeSWITCH; a frame the bound can't take is lost here, where
//! it is counted.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::time::Instant;

use bytes::Bytes;
use metrics::{gauge, Gauge};
use tokio::sync::Notify;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PushOutcome {
    Enqueued,
    /// `drop_oldest`: the queue was full and the oldest frame was evicted to make room.
    DroppedOldest,
    /// `buffer`: the queue's own byte limit was reached; the new frame was dropped.
    QueueFull,
    /// `buffer`: the process-wide byte budget was spent; the new frame was dropped.
    MemoryLimit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Closed;

/// Charged per frame on top of its payload: the `VecDeque` slot (a [`Slot`], 56 bytes on
/// 64-bit targets, checked below) plus an allowance for the payload allocation's own
/// header (`bytes`' shared header is 24 bytes). An estimate from type sizes, not a heap
/// measurement. Keeps a flood of empty messages from being free.
const FRAME_OVERHEAD: usize = 80;

const _: () = assert!(std::mem::size_of::<Slot>() + 24 <= FRAME_OVERHEAD);

fn cost(frame: &Bytes) -> usize {
    frame.len() + FRAME_OVERHEAD
}

/// The byte allowance shared by every `buffer` queue in the process
/// (`[buffer].max_total_bytes`), so many stalled downstreams at once can't run demarc out
/// of memory. Mirrored in the `demarc_buffered_bytes` gauge.
pub struct MemoryBudget {
    used: AtomicUsize,
    max: usize,
    gauge: Gauge,
}

impl MemoryBudget {
    pub fn new(max: usize) -> Self {
        Self::with_gauge(max, "demarc_buffered_bytes")
    }

    /// A budget mirrored in a gauge of its own. The results sink's records aren't audio,
    /// so they get a separate allowance instead of eating into the audio budget.
    pub fn with_gauge(max: usize, gauge_name: &'static str) -> Self {
        Self {
            used: AtomicUsize::new(0),
            max,
            gauge: gauge!(gauge_name),
        }
    }

    pub(crate) fn try_reserve(&self, n: usize) -> bool {
        let reserved = self
            .used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(n).filter(|&total| total <= self.max)
            })
            .is_ok();
        if reserved {
            self.gauge.increment(n as f64);
        }
        reserved
    }

    pub(crate) fn release(&self, n: usize) {
        self.used.fetch_sub(n, Ordering::AcqRel);
        self.gauge.decrement(n as f64);
    }

    pub fn used(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }
}

enum Bound {
    /// `drop_oldest`: at most this many frames; a full queue evicts its oldest.
    Frames(usize),
    /// `buffer`: at most `max` bytes, also charged against the shared `budget`; a frame
    /// that doesn't fit is dropped.
    Bytes {
        max: usize,
        budget: Arc<MemoryBudget>,
    },
}

pub struct FrameQueue {
    state: Mutex<State>,
    bound: Bound,
    /// Wakes the consumer when a frame arrives or the queue closes.
    on_push: Notify,
    /// Set when `pop` hands out a frame, cleared by `settle`: the consumer holds it and
    /// has not yet delivered or counted it. If the consumer is aborted in between, the
    /// session counts it (`in_flight`), so a frame popped is never lost uncounted.
    in_flight: AtomicBool,
}

/// One queued frame and its two stamps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Slot {
    pub frame: Bytes,
    /// When the reader received it, for the frame-latency histogram. One `Instant` is taken
    /// per received frame, not per queue.
    pub received: Instant,
    /// The byte position of its first byte in everything this queue has been offered
    /// (see `State::offered`), so a consumer can tell where audio is missing.
    pub pos: u64,
}

impl Slot {
    /// The byte position just past this frame.
    pub fn end(&self) -> u64 {
        self.pos + self.frame.len() as u64
    }
}

struct State {
    frames: VecDeque<Slot>,
    /// Every byte offered to `push` while open, including frames then dropped or evicted.
    /// This is the call's audio position as this adapter sees it: it lets the adapter task
    /// tell a downstream how much audio it never got after a reconnect. A `u64`, not
    /// bounded memory: it is a counter.
    offered: u64,
    /// Bytes charged for `frames` (`Bound::Bytes` only).
    bytes: usize,
    closed: bool,
}

impl FrameQueue {
    /// A `drop_oldest` queue holding at most `capacity` frames.
    pub fn drop_oldest(capacity: usize) -> Self {
        assert!(capacity > 0, "FrameQueue capacity must be at least 1");
        Self::with_bound(Bound::Frames(capacity))
    }

    /// A `buffer` queue holding at most `max_bytes`, drawn from `budget`.
    pub fn buffer(max_bytes: usize, budget: Arc<MemoryBudget>) -> Self {
        Self::with_bound(Bound::Bytes {
            max: max_bytes,
            budget,
        })
    }

    fn with_bound(bound: Bound) -> Self {
        Self {
            state: Mutex::new(State {
                frames: VecDeque::new(),
                offered: 0,
                bytes: 0,
                closed: false,
            }),
            bound,
            on_push: Notify::new(),
            in_flight: AtomicBool::new(false),
        }
    }

    /// Enqueue a frame, or drop it (or the oldest one) as the bound requires; never
    /// waits. On success also returns the queue depth right after, read under the same
    /// lock so callers needn't take it again via `depth()`.
    pub fn push(&self, frame: Bytes) -> Result<(PushOutcome, usize), Closed> {
        self.push_at(frame, Instant::now())
    }

    /// `push`, with the instant the reader received the frame, so one clock read serves
    /// every adapter's queue.
    pub fn push_at(&self, frame: Bytes, received: Instant) -> Result<(PushOutcome, usize), Closed> {
        let mut s = self.state.lock().unwrap();
        if s.closed {
            return Err(Closed);
        }
        let pos = s.offered;
        s.offered += frame.len() as u64;
        let outcome = match &self.bound {
            Bound::Frames(capacity) if s.frames.len() < *capacity => PushOutcome::Enqueued,
            Bound::Frames(_) => {
                s.frames.pop_front();
                PushOutcome::DroppedOldest
            }
            Bound::Bytes { max, budget } => {
                let cost = cost(&frame);
                if s.bytes + cost > *max {
                    return Ok((PushOutcome::QueueFull, s.frames.len()));
                }
                if !budget.try_reserve(cost) {
                    return Ok((PushOutcome::MemoryLimit, s.frames.len()));
                }
                s.bytes += cost;
                PushOutcome::Enqueued
            }
        };
        s.frames.push_back(Slot {
            frame,
            received,
            pos,
        });
        let depth = s.frames.len();
        drop(s);
        self.on_push.notify_one();
        Ok((outcome, depth))
    }

    /// Dequeue the next frame; `None` once the queue is closed *and* drained, so a
    /// consumer naturally finishes delivering buffered audio before exiting.
    pub async fn pop(&self) -> Option<Bytes> {
        self.pop_slot().await.map(|slot| slot.frame)
    }

    /// `pop`, plus the instant the reader received the frame.
    pub async fn pop_timed(&self) -> Option<(Bytes, Instant)> {
        self.pop_slot()
            .await
            .map(|slot| (slot.frame, slot.received))
    }

    /// `pop`, plus the frame's byte position in the stream the queue was offered (counting
    /// frames that were dropped).
    pub async fn pop_at(&self) -> Option<(u64, Bytes)> {
        self.pop_slot().await.map(|slot| (slot.pos, slot.frame))
    }

    /// `pop`, with both of the frame's stamps.
    pub async fn pop_slot(&self) -> Option<Slot> {
        loop {
            // Fast path: nothing to wait for, so no wake-up to register.
            if let Some(popped) = self.try_pop() {
                return popped;
            }
            // Register for the wake-up *before* checking again: `close()` uses
            // `notify_waiters`, which saves no permit, so a waiter that registers after
            // its check can miss the notification forever.
            let on_push = self.on_push.notified();
            tokio::pin!(on_push);
            on_push.as_mut().enable();
            if let Some(popped) = self.try_pop() {
                return popped;
            }
            on_push.await;
        }
    }

    /// `Some(Some(..))`: a frame; `Some(None)`: closed and drained; `None`: empty but
    /// still open, so the caller has to wait.
    fn try_pop(&self) -> Option<Option<Slot>> {
        let mut s = self.state.lock().unwrap();
        match s.frames.pop_front() {
            Some(slot) => {
                self.in_flight.store(true, Ordering::SeqCst);
                if let Bound::Bytes { budget, .. } = &self.bound {
                    let cost = cost(&slot.frame);
                    s.bytes -= cost;
                    budget.release(cost);
                }
                Some(Some(slot))
            }
            None if s.closed => Some(None),
            None => None,
        }
    }

    /// Close the producer side. Buffered frames remain poppable; pushes fail from now on.
    pub fn close(&self) {
        self.state.lock().unwrap().closed = true;
        self.on_push.notify_waiters();
    }

    pub fn is_closed(&self) -> bool {
        self.state.lock().unwrap().closed
    }

    /// The consumer is done with the frame `pop` last returned: delivered, or counted.
    pub fn settle(&self) {
        self.in_flight.store(false, Ordering::SeqCst);
    }

    /// Frames the consumer has popped but not settled: 0 or 1.
    pub fn in_flight(&self) -> usize {
        usize::from(self.in_flight.load(Ordering::SeqCst))
    }

    /// Where the next frame to be delivered starts, in bytes into the stream: the head
    /// frame's position, or, when the queue is empty, everything offered so far.
    pub fn next_offset(&self) -> u64 {
        let s = self.state.lock().unwrap();
        s.frames.front().map_or(s.offered, |slot| slot.pos)
    }

    /// `drop_oldest` only: whether the queue has evicted audio that started at or after
    /// byte `end`, i.e. its head no longer follows on from a frame that ended there. Always
    /// false for `buffer`, which never evicts (a gap there is a refused new frame, and
    /// the frame before it is still the right one to deliver).
    pub fn evicted_after(&self, end: u64) -> bool {
        let s = self.state.lock().unwrap();
        matches!(self.bound, Bound::Frames(_))
            && s.frames.front().is_some_and(|slot| slot.pos > end)
    }

    pub fn depth(&self) -> usize {
        self.state.lock().unwrap().frames.len()
    }
}

impl Drop for FrameQueue {
    /// Frames still queued (an adapter aborted at `drain_deadline`) give their bytes back
    /// to the shared budget, or it would leak a little with every such session.
    fn drop(&mut self) {
        if let Bound::Bytes { budget, .. } = &self.bound {
            let bytes = self.state.get_mut().map_or(0, |s| s.bytes);
            if bytes > 0 {
                budget.release(bytes);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn frame(n: u8) -> Bytes {
        Bytes::from(vec![n; 4])
    }

    /// Room for exactly `n` of the 4-byte test frames.
    fn room_for(n: usize) -> usize {
        n * cost(&frame(0))
    }

    #[tokio::test]
    async fn fifo_within_capacity() {
        let q = FrameQueue::drop_oldest(4);
        for n in 0..3 {
            assert_eq!(
                q.push(frame(n)).unwrap(),
                (PushOutcome::Enqueued, n as usize + 1) // depth is reported after the push
            );
        }
        assert_eq!(q.depth(), 3);
        for n in 0..3 {
            assert_eq!(q.pop().await.unwrap(), frame(n));
        }
    }

    #[tokio::test]
    async fn offsets_count_audio_that_was_dropped() {
        let q = FrameQueue::drop_oldest(2);
        assert_eq!(q.next_offset(), 0);
        for n in 0..4 {
            q.push(frame(n)).unwrap(); // 4 bytes each; frames 0 and 1 are evicted
        }
        assert_eq!(
            q.next_offset(),
            8,
            "the head is frame 2, after 8 dropped bytes"
        );
        assert_eq!(q.pop_at().await.unwrap(), (8, frame(2)));
        assert_eq!(q.pop_at().await.unwrap(), (12, frame(3)));
        assert_eq!(
            q.next_offset(),
            16,
            "an empty queue points past everything offered"
        );
    }

    #[tokio::test]
    async fn one_slot_carries_both_the_arrival_instant_and_the_byte_position() {
        let q = FrameQueue::drop_oldest(4);
        let t0 = Instant::now();
        let t1 = t0 + Duration::from_millis(20);
        q.push_at(frame(0), t0).unwrap();
        q.push_at(frame(1), t1).unwrap();
        let first = q.pop_slot().await.unwrap();
        assert_eq!((first.pos, first.received, first.end()), (0, t0, 4));
        assert_eq!(q.pop_timed().await.unwrap(), (frame(1), t1));
    }

    fn popped_pos(q: &FrameQueue) -> Option<u64> {
        q.try_pop().flatten().map(|slot| slot.pos)
    }

    #[test]
    fn only_drop_oldest_reports_evictions_after_a_popped_frame() {
        let q = FrameQueue::drop_oldest(2);
        q.push(frame(0)).unwrap(); // bytes 0..4
        assert_eq!(popped_pos(&q), Some(0)); // now in flight
        assert!(!q.evicted_after(4), "empty after the pop: nothing evicted");
        q.push(frame(1)).unwrap();
        q.push(frame(2)).unwrap();
        assert!(!q.evicted_after(4), "head at 4 follows on");
        q.push(frame(3)).unwrap(); // evicts frame 1: head is now at 8
        assert!(q.evicted_after(4));

        // `buffer` drops the new frame, never the queued ones; a gap there is not a reason
        // to drop the frame before it.
        let q = FrameQueue::buffer(4 + FRAME_OVERHEAD, Arc::new(MemoryBudget::new(1 << 20)));
        q.push(frame(0)).unwrap(); // bytes 0..4
        assert_eq!(popped_pos(&q), Some(0)); // in flight
        let big = Bytes::from(vec![1u8; 100]); // bytes 4..104, larger than the queue
        assert_eq!(q.push(big).unwrap().0, PushOutcome::QueueFull);
        q.push(frame(2)).unwrap(); // at 104
        assert_eq!(q.next_offset(), 104, "a gap after the in-flight frame");
        assert!(!q.evicted_after(4));
    }

    #[tokio::test]
    async fn drop_oldest_evicts_head_and_reports_it() {
        let q = FrameQueue::drop_oldest(2);
        q.push(frame(0)).unwrap();
        q.push(frame(1)).unwrap();
        assert_eq!(q.push(frame(2)).unwrap(), (PushOutcome::DroppedOldest, 2));
        assert_eq!(q.depth(), 2);
        assert_eq!(q.pop().await.unwrap(), frame(1)); // 0 was evicted
        assert_eq!(q.pop().await.unwrap(), frame(2));
    }

    #[tokio::test]
    async fn buffer_drops_the_new_frame_once_its_byte_limit_is_reached() {
        let budget = Arc::new(MemoryBudget::new(usize::MAX));
        let q = FrameQueue::buffer(room_for(2), budget.clone());
        q.push(frame(0)).unwrap();
        q.push(frame(1)).unwrap();
        assert_eq!(q.push(frame(2)).unwrap(), (PushOutcome::QueueFull, 2));
        assert_eq!(budget.used(), room_for(2), "a dropped frame is not charged");

        assert_eq!(q.pop().await.unwrap(), frame(0)); // the head is kept, in order
        assert_eq!(budget.used(), room_for(1), "a pop gives its bytes back");
        assert_eq!(q.push(frame(3)).unwrap(), (PushOutcome::Enqueued, 2));
        assert_eq!(q.pop().await.unwrap(), frame(1));
        assert_eq!(q.pop().await.unwrap(), frame(3));
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn buffer_queues_share_the_process_budget() {
        let budget = Arc::new(MemoryBudget::new(room_for(3)));
        let a = FrameQueue::buffer(room_for(2), budget.clone());
        let b = FrameQueue::buffer(room_for(2), budget.clone());
        a.push(frame(0)).unwrap();
        a.push(frame(1)).unwrap();
        b.push(frame(2)).unwrap();
        // `b` has room of its own, but the process doesn't.
        assert_eq!(b.push(frame(3)).unwrap(), (PushOutcome::MemoryLimit, 1));

        a.pop().await.unwrap();
        assert_eq!(b.push(frame(4)).unwrap(), (PushOutcome::Enqueued, 2));
    }

    #[test]
    fn a_dropped_buffer_queue_returns_its_bytes_to_the_budget() {
        let budget = Arc::new(MemoryBudget::new(usize::MAX));
        let q = FrameQueue::buffer(room_for(4), budget.clone());
        q.push(frame(0)).unwrap();
        q.push(frame(1)).unwrap();
        q.close();
        drop(q); // e.g. its adapter was aborted at drain_deadline with frames queued
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn close_drains_then_ends() {
        let q = FrameQueue::drop_oldest(4);
        q.push(frame(0)).unwrap();
        q.push(frame(1)).unwrap();
        q.close();
        assert_eq!(q.push(frame(2)), Err(Closed));
        assert_eq!(q.pop().await.unwrap(), frame(0)); // buffered audio still delivered
        assert_eq!(q.pop().await.unwrap(), frame(1));
        assert_eq!(q.pop().await, None);
    }

    #[tokio::test]
    async fn a_push_wakes_a_waiting_consumer() {
        let q = Arc::new(FrameQueue::drop_oldest(1));
        let q2 = q.clone();
        let popper = tokio::spawn(async move { q2.pop().await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        q.push(frame(7)).unwrap();
        let res = tokio::time::timeout(Duration::from_secs(1), popper)
            .await
            .expect("a push must wake the waiting consumer")
            .unwrap();
        assert_eq!(res, Some(frame(7)));
    }

    #[tokio::test]
    async fn close_wakes_a_waiting_consumer() {
        let q = Arc::new(FrameQueue::drop_oldest(1));
        let q2 = q.clone();
        let popper = tokio::spawn(async move { q2.pop().await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        q.close();
        let res = tokio::time::timeout(Duration::from_secs(1), popper)
            .await
            .expect("close must wake the waiting consumer")
            .unwrap();
        assert_eq!(res, None);
    }

    // Regression: `close()` used to be able to run between a waiter's state check and its
    // `notified()` registration. `notify_waiters` saves no permit, so the wake-up was lost
    // and the waiter hung forever. The window is tiny, so repeat the race many times on a
    // multi-threaded runtime, and bound the whole loop rather than each round.
    const RACE_ROUNDS: usize = 20_000;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn close_never_loses_the_wakeup_of_a_waiting_consumer() {
        let rounds = async {
            for _ in 0..RACE_ROUNDS {
                let q = Arc::new(FrameQueue::drop_oldest(1));
                let q2 = q.clone();
                let consumer = tokio::spawn(async move { q2.pop().await });
                tokio::task::yield_now().await;
                q.close();
                assert_eq!(consumer.await.unwrap(), None);
            }
        };
        tokio::time::timeout(Duration::from_secs(30), rounds)
            .await
            .expect("consumer hung after close(): lost wake-up");
    }

    // The same race for a push: the consumer must see a frame pushed at any point.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn push_never_loses_the_wakeup_of_a_waiting_consumer() {
        let rounds = async {
            for _ in 0..RACE_ROUNDS {
                let q = Arc::new(FrameQueue::drop_oldest(1));
                let q2 = q.clone();
                let consumer = tokio::spawn(async move { q2.pop().await });
                tokio::task::yield_now().await;
                q.push(frame(1)).unwrap();
                assert_eq!(consumer.await.unwrap(), Some(frame(1)));
            }
        };
        tokio::time::timeout(Duration::from_secs(30), rounds)
            .await
            .expect("consumer hung after push(): lost wake-up");
    }
}

#[cfg(test)]
mod in_flight_tests {
    use super::*;

    #[tokio::test]
    async fn a_popped_frame_is_in_flight_until_the_consumer_settles_it() {
        let q = FrameQueue::drop_oldest(4);
        q.push(Bytes::from_static(b"a")).unwrap();
        assert_eq!((q.depth(), q.in_flight()), (1, 0));
        q.pop().await.unwrap();
        assert_eq!(
            (q.depth(), q.in_flight()),
            (0, 1),
            "popped, not yet delivered"
        );
        q.settle();
        assert_eq!(q.in_flight(), 0);
    }
}
