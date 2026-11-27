//! One Session per sender connection: a WS reader task feeding one bounded queue per
//! configured adapter. The reader never touches a downstream; the adapter tasks never
//! touch the FreeSWITCH-facing socket. A stuck adapter parks exactly one queue.

use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::stream::{SplitSink, StreamExt};
use futures_util::SinkExt;
use metrics::{counter, gauge, histogram, Counter, Gauge, Histogram};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::task::{Id, JoinSet};
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use tokio_tungstenite::WebSocketStream;

use crate::adapter::{self, AdapterInstance, AdapterStats, Unreported};
use crate::buffer::{FrameQueue, MemoryBudget, PushOutcome};
use crate::config::{AdapterCfg, Config, OverflowPolicy};
use crate::protocol::SessionMeta;

/// How long we wait for the sender's first frame before giving up on the connection.
const FIRST_FRAME_TIMEOUT: Duration = Duration::from_secs(10);

/// Upper bound on one Ping or Close write to the sender. A sender that stops reading
/// fills its TCP window and would otherwise park the reader loop in `send` forever.
pub(crate) const SENDER_WRITE_TIMEOUT: Duration = Duration::from_secs(5);

/// The session's adapter tasks. Owned here, not detached: a bare `tokio::spawn` handle
/// that is dropped leaves the task running, so when the server abandons a session (its
/// task is aborted) the adapters would die unseen at runtime teardown, uncounted. Dropping
/// a `JoinSet` aborts its tasks, and `Drop` also counts and logs what was still queued.
struct AdapterTasks {
    call_id: String,
    set: JoinSet<AdapterStats>,
    /// Adapters still running, by task id: kind and queue, for the loss count on abort.
    running: HashMap<Id, (&'static str, Arc<FrameQueue>)>,
}

impl AdapterTasks {
    /// Count the frames left in the queue of every adapter that did not finish, as
    /// `drain_deadline`, and forget them. Call it only after those tasks are aborted: an
    /// aborted task stops at its next await, so a count taken before it is reaped could
    /// include frames it still goes on to take. Returns the total counted. Counted: the
    /// queue's backlog, plus the frame the adapter had popped and not yet settled
    /// (`in_flight`). Audio the adapter itself held was counted by its `Drop` during the
    /// reap, and reaches `session.close` through `Unreported`.
    fn count_abandoned(&mut self) -> u64 {
        let mut total = 0;
        for (_, (kind, queue)) in self.running.drain() {
            let lost = (queue.depth() + queue.in_flight()) as u64;
            counter!("demarc_frames_dropped_total", "reason" => "drain_deadline", "adapter" => kind)
                .increment(lost);
            total += lost;
            tracing::warn!(call_id = %self.call_id, adapter = kind, dropped = lost, "adapter did not drain within drain_deadline; aborted it and abandoned its buffer");
        }
        total
    }
}

impl Drop for AdapterTasks {
    /// Finds adapters still running only when the session itself was aborted (the server
    /// gave up on it); the normal path empties `running` first. Nothing can be awaited
    /// here, so tasks that already finished are told apart with `try_join_next_with_id`
    /// and the rest are aborted and counted at once. A task busy on another worker at
    /// this moment can still take a frame before the abort lands, so this count is an
    /// upper bound by at most a frame per adapter.
    fn drop(&mut self) {
        self.set.abort_all();
        while let Some(res) = self.set.try_join_next_with_id() {
            match res {
                Ok((id, _)) => {
                    self.running.remove(&id);
                }
                Err(e) if e.is_panic() => {
                    let kind = self.running.remove(&e.id()).map_or("unknown", |(k, _)| k);
                    tracing::error!(call_id = %self.call_id, adapter = kind, error = %e, "adapter task panicked");
                }
                Err(_) => {} // cancelled: still in `running`, counted below
            }
        }
        self.count_abandoned();
    }
}

type SenderSink = SplitSink<WebSocketStream<TcpStream>, Message>;

/// Keeps `demarc_sessions_active` raised for exactly as long as the session runs. A
/// guard rather than paired increment/decrement calls so every exit path balances it:
/// early returns, panics and the task being aborted.
struct ActiveGuard(Gauge);

impl ActiveGuard {
    fn new() -> Self {
        let gauge = gauge!("demarc_sessions_active");
        gauge.increment(1.0);
        Self(gauge)
    }
}

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.0.decrement(1.0);
    }
}

/// Per-session bookkeeping, reported in `session.close`.
struct SessionCounters {
    frames_received: u64,
    frames_overflowed: u64,
    last_overflow_warn: Option<Instant>,
    last_activity: Instant,
    /// Last non-empty binary frame (or session start): the clock for `no_audio_timeout`.
    last_audio: Instant,
}

impl SessionCounters {
    fn new() -> Self {
        Self {
            frames_received: 0,
            frames_overflowed: 0,
            last_overflow_warn: None,
            last_activity: Instant::now(),
            last_audio: Instant::now(),
        }
    }

    fn record_drops(&mut self, drops: &[Dropped], call_id: &str) {
        self.frames_overflowed += drops.len() as u64;
        let Some(&(adapter, outcome)) = drops.last() else {
            return;
        };
        // Rate-limited: at overflow, every frame drops — one line per second says the
        // same thing 50 lines would.
        if self
            .last_overflow_warn
            .is_none_or(|t| t.elapsed() > Duration::from_secs(1))
        {
            self.last_overflow_warn = Some(Instant::now());
            let what = match outcome {
                PushOutcome::MemoryLimit => {
                    "[buffer].max_total_bytes reached; dropping new frames (many downstreams not keeping up)"
                }
                PushOutcome::QueueFull => "buffer full; dropping new frames (downstream not keeping up)",
                _ => "buffer full; dropping oldest frames (downstream not keeping up)",
            };
            tracing::warn!(
                call_id,
                adapter,
                total_overflowed = self.frames_overflowed,
                "{what}"
            );
        }
    }
}

/// One adapter's queue plus what the push path needs per frame. The metric handles are
/// resolved here, once per session, because a labelled `counter!`/`histogram!` is a
/// registry lookup each time it is called.
struct Downstream {
    queue: Arc<FrameQueue>,
    kind: &'static str,
    depth: Histogram,
    /// Frames this queue's own bound refused or evicted.
    overflowed: Counter,
    /// `buffer` only: frames refused because `[buffer].max_total_bytes` was spent.
    memory_limited: Option<Counter>,
}

impl Downstream {
    fn new(queue: Arc<FrameQueue>, kind: &'static str, policy: OverflowPolicy) -> Self {
        let dropped =
            |reason| counter!("demarc_frames_dropped_total", "reason" => reason, "adapter" => kind);
        Self {
            queue,
            kind,
            depth: histogram!("demarc_buffer_depth", "adapter" => kind),
            overflowed: dropped("overflow"),
            memory_limited: (policy == OverflowPolicy::Buffer).then(|| dropped("memory_limit")),
        }
    }
}

/// The queue for one adapter of one session, per its overflow policy.
fn new_queue(cfg: &Config, policy: OverflowPolicy, budget: &Arc<MemoryBudget>) -> FrameQueue {
    match policy {
        OverflowPolicy::DropOldest => FrameQueue::drop_oldest(cfg.buffer.capacity_frames),
        OverflowPolicy::Buffer => FrameQueue::buffer(cfg.buffer.max_queue_bytes, budget.clone()),
    }
}

pub async fn run_session(
    ws: WebSocketStream<TcpStream>,
    cfg: Arc<Config>,
    budget: Arc<MemoryBudget>,
    results_budget: Arc<MemoryBudget>,
    mut shutdown: watch::Receiver<bool>,
) {
    counter!("demarc_sessions_total").increment(1);
    let _active = ActiveGuard::new();
    let mut closed = ClosedGuard::new();
    let started = Instant::now();

    let (mut sink, mut stream) = ws.split();

    // First message: a text frame of metadata by contract — but a sender that skips it
    // still gets served (generated call_id, default rates) unless strict_metadata is set.
    // Refusing the call over a metadata nit would throw away real audio. Pings and Pongs
    // don't count as the first message: skip them, within one overall deadline.
    let first = tokio::time::timeout(FIRST_FRAME_TIMEOUT, async {
        loop {
            match stream.next().await {
                Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => continue,
                other => break other,
            }
        }
    })
    .await;
    // A binary first frame is audio; `replay` feeds it through the reader loop below.
    let (meta, mut replay): (SessionMeta, Option<Message>) = match first {
        Ok(Some(Ok(Message::Text(text)))) => (SessionMeta::from_text(&text), None),
        Ok(Some(Ok(audio @ Message::Binary(_)))) => {
            tracing::warn!("first frame was binary, not metadata; generating call_id");
            (SessionMeta::absent(), Some(audio))
        }
        // Nothing to record: return before building adapters, so no vendor connection is
        // opened and no empty file is created.
        Ok(Some(Ok(_))) | Ok(None) => {
            tracing::debug!("sender closed before sending anything; dropping");
            closed.close("no_first_frame");
            return;
        }
        Ok(Some(Err(e))) => {
            tracing::warn!(error = %e, "connection failed before metadata");
            closed.close("no_first_frame");
            return;
        }
        Err(_) => {
            tracing::warn!("sender connected but sent nothing; dropping");
            closed.close("no_first_frame");
            return;
        }
    };

    let call_id = meta.call_id.clone();

    // A missing or invalid sample_rate/channels falls back to 8000/1, which silently
    // mislabels any other stream. Count each defaulted field and warn once per session;
    // in strict mode, refuse the session here, before any adapter connects or creates a file.
    if !meta.defaulted.is_empty() {
        for field in &meta.defaulted {
            counter!("demarc_sessions_metadata_defaulted_total", "field" => *field).increment(1);
        }
        if cfg.server.strict_metadata {
            tracing::warn!(call_id, fields = ?meta.defaulted, "metadata lacks a valid sample_rate or channels and [server].strict_metadata is set; rejecting session");
            let reason = "metadata lacks a valid sample_rate or channels";
            send_close(&mut sink, CloseCode::Policy, reason).await;
            // Already counted in `sessions_total`, so it is a close, not a rejection:
            // that keeps closed_total summing to sessions_total.
            closed.close("metadata");
            return;
        }
        tracing::warn!(call_id, fields = ?meta.defaulted, sample_rate = meta.sample_rate, channels = meta.channels, "metadata lacks a valid value for these fields; using the defaults (sample_rate 8000, channels 1); set [server].strict_metadata to reject such sessions");
    }

    let adapter_kinds: Vec<&'static str> = cfg.adapters.iter().map(AdapterCfg::kind).collect();
    tracing::info!(
        call_id,
        adapters = ?adapter_kinds,
        sample_rate = meta.sample_rate,
        channels = meta.channels,
        "session.open"
    );

    // One queue + one adapter task per downstream: fan-out with independent backpressure.
    // Kind travels alongside the queue (not re-derived from cfg.adapters by index) so a
    // skipped adapter can never desync the two lists and mislabel another adapter's metrics.
    let mut downstreams: Vec<Downstream> = Vec::new();
    // What each adapter task counted but could not return (it was aborted), read after
    // the drain so `session.close` agrees with the metrics.
    let mut unreported: Vec<Arc<Unreported>> = Vec::new();
    let mut tasks = AdapterTasks {
        call_id: call_id.clone(),
        set: JoinSet::new(),
        running: HashMap::new(),
    };
    for (idx, adapter_cfg) in cfg.adapters.iter().enumerate() {
        let instance = match AdapterInstance::from_cfg(adapter_cfg, &cfg.results, &results_budget) {
            Ok(a) => a,
            Err(e) => {
                // validate() rejects unbuildable adapters at boot; this is belt-and-braces.
                tracing::error!(call_id, adapter = adapter_cfg.kind(), error = %e, "cannot build adapter");
                continue;
            }
        };
        let kind = adapter_cfg.kind();
        let policy = adapter_cfg.overflow().unwrap_or(cfg.buffer.overflow);
        let queue = Arc::new(new_queue(&cfg, policy, &budget));
        let reconnect = adapter_cfg.reconnect_cfg().cloned().unwrap_or_default();
        let seed = backoff_seed(&call_id, idx);
        let report = Arc::new(Unreported::default());
        let handle = tasks.set.spawn(adapter::run(
            idx,
            instance,
            queue.clone(),
            meta.clone(),
            reconnect,
            seed,
            report.clone(),
        ));
        unreported.push(report);
        tasks.running.insert(handle.id(), (kind, queue.clone()));
        downstreams.push(Downstream::new(queue, kind, policy));
    }

    let mut counters = SessionCounters::new();
    let received = counter!("demarc_frames_received_total");

    // Reader loop. It never waits on a downstream: pushes don't block, whatever the
    // policy, so the sender's socket is always drained. Stalling here would only move the
    // backlog into FreeSWITCH, where mod_audio_fork drops it unseen and mod_audio_stream
    // grows the switch's memory without bound.
    let mut close_sender = false;
    let mut ping = tokio::time::interval(cfg.server.ping_interval);
    ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ping.reset(); // don't fire immediately

    // Why the reader loop ended; becomes `demarc_sessions_closed_total{reason}`.
    let close_reason: &'static str = loop {
        let msg = match replay.take() {
            Some(audio) => Some(Ok(audio)),
            None => tokio::select! {
                msg = stream.next() => msg,
                _ = ping.tick() => {
                    if counters.last_activity.elapsed() > cfg.server.session_idle_timeout {
                        tracing::warn!(call_id, "no frames or pongs within session_idle_timeout; dropping half-open session");
                        break "idle_timeout";
                    }
                    // Both limits are checked here, so they fire within one ping_interval
                    // of expiring. They end the session the same way a sender close does:
                    // queues drain, adapters flush, then `session.close`.
                    if let Some(limit) = cfg.server.no_audio_timeout {
                        if counters.last_audio.elapsed() > limit {
                            tracing::warn!(call_id, reason = "no_audio_timeout", limit_s = limit.as_secs_f64(), "no audio frames within [server].no_audio_timeout; closing session");
                            send_close(&mut sink, CloseCode::Policy, "no audio timeout").await;
                            break "no_audio_timeout";
                        }
                    }
                    if let Some(limit) = cfg.server.max_session_duration {
                        if started.elapsed() > limit {
                            tracing::warn!(call_id, reason = "max_session_duration", limit_s = limit.as_secs_f64(), "session exceeded [server].max_session_duration; closing session");
                            send_close(&mut sink, CloseCode::Policy, "max session duration").await;
                            break "max_session_duration";
                        }
                    }
                    // Send errors are left for the read side to notice; a *stalled* send
                    // means the sender stopped reading, so the call is over.
                    if tokio::time::timeout(SENDER_WRITE_TIMEOUT, sink.send(Message::Ping(Bytes::new()))).await.is_err() {
                        tracing::warn!(call_id, "ping to sender timed out; dropping session");
                        break "ping_timeout";
                    }
                    continue;
                },
                _ = shutdown_requested(&mut shutdown) => {
                    tracing::info!(call_id, "shutdown: closing session");
                    close_sender = true;
                    break "shutdown";
                },
            },
        };
        match msg {
            Some(Ok(Message::Binary(b))) => {
                counters.frames_received += 1;
                counters.last_activity = Instant::now();
                // An empty binary message proves the sender is alive, not that audio
                // flows, so it must not hold off `no_audio_timeout`.
                if !b.is_empty() {
                    counters.last_audio = counters.last_activity;
                }
                received.increment(1);
                // One clock read per received frame, shared by every adapter's queue;
                // it is the start of `demarc_frame_latency_seconds`.
                let drops = push_frame(&downstreams, b, tokio::time::Instant::now());
                counters.record_drops(&drops, &call_id);
            }
            Some(Ok(Message::Text(text))) => {
                counters.last_activity = Instant::now();
                tracing::debug!(call_id, text = %text, "mid-session text frame ignored");
            }
            // tungstenite answers Pings itself; we only note the sender is alive.
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => {
                counters.last_activity = Instant::now();
            }
            Some(Ok(Message::Close(_))) | None => {
                tracing::debug!(call_id, "sender closed");
                break "sender_closed";
            }
            Some(Ok(Message::Frame(_))) => {}
            Some(Err(WsError::Capacity(e))) => {
                tracing::warn!(
                    call_id,
                    error = %e,
                    max_message_bytes = cfg.server.max_message_bytes,
                    "sender message over [server].max_message_bytes; dropping session (mod_audio_fork batches its whole buffer after a stall: raise the limit)"
                );
                break "message_too_large";
            }
            Some(Err(e)) => {
                tracing::warn!(call_id, error = %e, "sender connection error");
                break "sender_error";
            }
        }
    };
    closed.close(close_reason);

    // Close the queues (producer side) first; adapter tasks drain what's buffered, flush,
    // close their downstreams, and report stats.
    for d in &downstreams {
        d.queue.close();
    }
    let mut forwarded = 0u64;
    let mut dropped_downstream = 0u64;
    let mut dropped_overflow = counters.frames_overflowed;
    let mut reconnects = 0u64;
    // One deadline for the whole drain, not one per adapter: N slow adapters must not
    // stretch a session to N x drain_deadline. Started before the Close is sent, and the
    // Close runs concurrently with the drain under the same deadline, so a sender that
    // won't read (up to SENDER_WRITE_TIMEOUT) can't push the deadline back.
    let deadline = tokio::time::Instant::now() + cfg.server.drain_deadline;
    let close = async {
        if close_sender {
            let _ = tokio::time::timeout_at(
                deadline,
                send_close(&mut sink, CloseCode::Restart, "demarc shutting down"),
            )
            .await;
        }
    };
    let drain = async {
        // `timeout_at` polls the join before the clock, so adapters that already finished
        // are still counted once the deadline has passed.
        while !tasks.running.is_empty() {
            match tokio::time::timeout_at(deadline, tasks.set.join_next_with_id()).await {
                Ok(Some(Ok((id, stats)))) => {
                    tasks.running.remove(&id);
                    forwarded += stats.forwarded;
                    dropped_downstream += stats.dropped;
                    dropped_overflow += stats.overflowed;
                    reconnects += stats.reconnects;
                }
                Ok(Some(Err(e))) => {
                    // A panicked adapter task is contained to this session by construction.
                    let kind = tasks.running.remove(&e.id()).map_or("unknown", |(k, _)| k);
                    tracing::error!(call_id, adapter = kind, error = %e, "adapter task panicked");
                }
                Ok(None) => break,
                Err(_) => {
                    // Abort, then reap every task before counting its queue, so its Drop
                    // impls (gauges, the file adapter's counts) have run and it can no
                    // longer take frames. The file adapter's finalize may still be running
                    // on the blocking pool; its frames are already counted. A task that
                    // finished on its own just before the abort landed still reports its
                    // stats.
                    tasks.set.abort_all();
                    while let Some(res) = tasks.set.join_next_with_id().await {
                        match res {
                            Ok((id, stats)) => {
                                tasks.running.remove(&id);
                                forwarded += stats.forwarded;
                                dropped_downstream += stats.dropped;
                                dropped_overflow += stats.overflowed;
                                reconnects += stats.reconnects;
                            }
                            Err(e) if e.is_panic() => {
                                let kind =
                                    tasks.running.remove(&e.id()).map_or("unknown", |(k, _)| k);
                                tracing::error!(call_id, adapter = kind, error = %e, "adapter task panicked");
                            }
                            Err(_) => {} // cancelled: counted below
                        }
                    }
                    dropped_downstream += tasks.count_abandoned();
                    break;
                }
            }
        }
    };
    tokio::join!(close, drain);
    // Every task is reaped by now, so its Drop impls have run.
    for report in &unreported {
        let stats = report.take();
        forwarded += stats.forwarded;
        dropped_downstream += stats.dropped;
        dropped_overflow += stats.overflowed;
        reconnects += stats.reconnects;
    }

    let duration = started.elapsed();
    histogram!("demarc_session_duration_seconds").record(duration.as_secs_f64());
    tracing::info!(
        call_id,
        frames = counters.frames_received,
        forwarded,
        dropped_overflow,
        dropped_downstream,
        reconnects,
        dur_s = format!("{:.1}", duration.as_secs_f64()),
        "session.close"
    );
}

/// Exactly one increment of `demarc_sessions_closed_total{reason}` per session, so the sum
/// over reasons equals `demarc_sessions_total` once every session has ended. Counted when
/// the reader loop ends (`close`), not after the drain. A guard, like `ActiveGuard`, so a
/// session that never reaches `close` still counts: `panic` if it unwound, `aborted` if
/// its task was cancelled.
struct ClosedGuard {
    counted: bool,
}

impl ClosedGuard {
    fn new() -> Self {
        Self { counted: false }
    }

    fn close(&mut self, reason: &'static str) {
        if !self.counted {
            self.counted = true;
            counter!("demarc_sessions_closed_total", "reason" => reason).increment(1);
        }
    }
}

impl Drop for ClosedGuard {
    fn drop(&mut self) {
        let reason = if std::thread::panicking() {
            "panic"
        } else {
            "aborted"
        };
        self.close(reason);
    }
}

/// Send a Close to the sender, bounded: the session is ending anyway, so a sender that
/// won't read it doesn't get to delay the drain.
async fn send_close(sink: &mut SenderSink, code: CloseCode, reason: &'static str) {
    let close = Message::Close(Some(CloseFrame {
        code,
        reason: reason.into(),
    }));
    let _ = tokio::time::timeout(SENDER_WRITE_TIMEOUT, sink.send(close)).await;
}

/// A frame one adapter's queue dropped (the new one or its oldest), and how.
type Dropped = (&'static str, PushOutcome);

/// Push one frame to every adapter queue. Never waits: each queue's bound decides on the
/// spot whether the frame (or its oldest one) is dropped, and every drop is counted.
fn push_frame(
    downstreams: &[Downstream],
    frame: Bytes,
    received: tokio::time::Instant,
) -> Vec<Dropped> {
    let mut drops = Vec::new();
    for d in downstreams {
        // `Err(Closed)` is impossible here: only this session closes its queues, and only
        // after the reader loop is over.
        let Ok((outcome, depth)) = d.queue.push_at(frame.clone(), received) else {
            continue;
        };
        d.depth.record(depth as f64);
        match outcome {
            PushOutcome::Enqueued => continue,
            PushOutcome::DroppedOldest | PushOutcome::QueueFull => d.overflowed.increment(1),
            PushOutcome::MemoryLimit => {
                if let Some(c) = &d.memory_limited {
                    c.increment(1);
                }
            }
        }
        drops.push((d.kind, outcome));
    }
    drops
}

/// Resolves only on a real shutdown request. A dropped sender is *not* a shutdown —
/// treating it as one would kill live calls over a handle going out of scope.
pub(crate) async fn shutdown_requested(rx: &mut watch::Receiver<bool>) {
    loop {
        if *rx.borrow_and_update() {
            return;
        }
        if rx.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// Distinct per (call, adapter, moment) so two sessions never share a jitter schedule.
fn backoff_seed(call_id: &str, adapter_idx: usize) -> u64 {
    let mut h = DefaultHasher::new();
    call_id.hash(&mut h);
    adapter_idx.hash(&mut h);
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0)
        .hash(&mut h);
    h.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(n: u8) -> Bytes {
        Bytes::from(vec![n; 4])
    }

    fn drop_oldest(kind: &'static str, capacity: usize) -> Downstream {
        let q = FrameQueue::drop_oldest(capacity);
        Downstream::new(Arc::new(q), kind, OverflowPolicy::DropOldest)
    }

    fn buffer(kind: &'static str, max_bytes: usize, budget: &Arc<MemoryBudget>) -> Downstream {
        let q = FrameQueue::buffer(max_bytes, budget.clone());
        Downstream::new(Arc::new(q), kind, OverflowPolicy::Buffer)
    }

    /// Runs `f` against a thread-local Prometheus recorder and returns the rendered scrape.
    fn scrape_after(f: impl FnOnce()) -> String {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, f);
        handle.render()
    }

    #[test]
    fn a_session_is_counted_closed_exactly_once_on_every_exit_path() {
        let body = scrape_after(|| {
            let mut normal = ClosedGuard::new();
            normal.close("sender_closed");
            normal.close("shutdown"); // a second close is ignored
            drop(normal);

            drop(ClosedGuard::new()); // cancelled before the reader loop ended

            let unwound = std::panic::catch_unwind(|| {
                let _guard = ClosedGuard::new();
                panic!("session task panicked");
            });
            assert!(unwound.is_err());
        });
        for line in [
            r#"demarc_sessions_closed_total{reason="sender_closed"} 1"#,
            r#"demarc_sessions_closed_total{reason="aborted"} 1"#,
            r#"demarc_sessions_closed_total{reason="panic"} 1"#,
        ] {
            assert!(body.contains(line), "missing {line:?} in:\n{body}");
        }
        assert!(
            !body.contains(r#"reason="shutdown""#),
            "closed twice:\n{body}"
        );
    }

    #[tokio::test]
    async fn every_queue_gets_the_frame_when_there_is_room() {
        let budget = Arc::new(MemoryBudget::new(usize::MAX));
        let ds = [drop_oldest("websocket", 4), buffer("file", 1024, &budget)];

        assert!(push_frame(&ds, frame(1), tokio::time::Instant::now()).is_empty());
        assert_eq!(ds[0].queue.pop().await, Some(frame(1)));
        assert_eq!(ds[1].queue.pop().await, Some(frame(1)));
    }

    #[tokio::test]
    async fn a_full_buffer_queue_drops_only_its_own_copy() {
        let budget = Arc::new(MemoryBudget::new(usize::MAX));
        // Room for one 4-byte frame (plus per-frame overhead), not two.
        let ds = [buffer("file", 100, &budget), drop_oldest("websocket", 4)];
        assert!(push_frame(&ds, frame(0), tokio::time::Instant::now()).is_empty());

        let drops = push_frame(&ds, frame(1), tokio::time::Instant::now());

        assert_eq!(drops, [("file", PushOutcome::QueueFull)]);
        assert_eq!(
            ds[0].queue.depth(),
            1,
            "the full buffer queue keeps what it has"
        );
        assert_eq!(ds[1].queue.depth(), 2, "the other adapter is unaffected");
    }

    #[tokio::test]
    async fn drops_report_the_adapter_and_why() {
        let budget = Arc::new(MemoryBudget::new(100)); // one frame, process-wide
        let ds = [
            drop_oldest("websocket", 1),
            buffer("file", 1024, &budget),
            buffer("deepgram", 1024, &budget),
        ];
        assert_eq!(
            push_frame(&ds, frame(0), tokio::time::Instant::now()),
            [("deepgram", PushOutcome::MemoryLimit)]
        );

        let drops = push_frame(&ds, frame(1), tokio::time::Instant::now());

        assert_eq!(
            drops,
            [
                ("websocket", PushOutcome::DroppedOldest),
                ("file", PushOutcome::MemoryLimit),
                ("deepgram", PushOutcome::MemoryLimit),
            ]
        );
    }
}
