//! Adapters own the downstream: the handshake, auth, keepalive, the vendor's wire
//! encoding, reconnection, and relaying vendor responses back out as logs. The session
//! reader never touches any of this — it only fills the adapter's bounded queue.

mod breaker;
mod deepgram;
pub mod file;
pub mod normalize;
mod openai;
pub mod results;
mod segment;
mod websocket;
mod wsconn;

pub use breaker::{Breaker, Probe};
pub use deepgram::DeepgramAdapter;
pub use file::FileAdapter;
pub use openai::OpenAiRealtimeAdapter;
pub use segment::SegmentAdapter;
pub use websocket::WebsocketAdapter;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{bail, Result};
use bytes::Bytes;
use metrics::{counter, gauge, histogram, Counter, Gauge, Histogram};
use tokio::time::Instant;

use crate::backoff::Backoff;
use crate::buffer::{FrameQueue, MemoryBudget, Slot};
use crate::config::{AdapterCfg, ReconnectCfg, ResultsDefaultsCfg};
use crate::protocol::SessionMeta;

/// Closed set of shipped adapters (enum, not `dyn`: the in-tree bar is deliberately
/// high — see README non-goals — so a new variant per adapter is a feature, not churn).
pub enum AdapterInstance {
    File(FileAdapter),
    Websocket(WebsocketAdapter),
    Deepgram(DeepgramAdapter),
    OpenaiRealtime(OpenAiRealtimeAdapter),
    Segment(SegmentAdapter),
}

impl AdapterInstance {
    /// `results_budget` is the process-wide allowance for queued vendor results
    /// (`[buffer].max_results_bytes`), used by adapters with an `[adapter.results]` sink.
    pub fn from_cfg(
        cfg: &AdapterCfg,
        results_defaults: &ResultsDefaultsCfg,
        results_budget: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        Ok(match cfg {
            AdapterCfg::File {
                dir,
                format,
                filename_template,
                fsync,
                ..
            } => Self::File(
                FileAdapter::new(dir.clone(), *format, filename_template.clone())
                    .with_fsync(*fsync),
            ),
            AdapterCfg::Websocket {
                url, auth_header, ..
            } => Self::Websocket(WebsocketAdapter::new(url.clone(), auth_header.clone())?),
            AdapterCfg::Deepgram {
                api_key,
                url,
                model,
                language,
                results,
                ..
            } => Self::Deepgram(
                DeepgramAdapter::new(
                    api_key.clone(),
                    url.clone(),
                    model.clone(),
                    language.clone(),
                )
                .with_results(results, results_defaults, results_budget)?,
            ),
            AdapterCfg::OpenaiRealtime {
                api_key,
                url,
                transcription_model,
                results,
                ..
            } => Self::OpenaiRealtime(
                OpenAiRealtimeAdapter::new(
                    api_key.clone(),
                    url.clone(),
                    transcription_model.clone(),
                )
                .with_results(results, results_defaults, results_budget)?,
            ),
            AdapterCfg::Segment {
                url,
                auth_header,
                length,
                format,
                timeout,
                ..
            } => Self::Segment(SegmentAdapter::new(
                url.clone(),
                auth_header.clone(),
                *length,
                *format,
                *timeout,
            )?),
            AdapterCfg::GoogleGrpc { .. } => {
                bail!("google-grpc adapter is not implemented yet")
            }
        })
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Self::File(_) => "file",
            Self::Websocket(_) => "websocket",
            Self::Deepgram(_) => "deepgram",
            Self::OpenaiRealtime(_) => "openai-realtime",
            Self::Segment(_) => "segment",
        }
    }

    /// What this adapter dials, for keying the circuit breaker. Empty for the file adapter.
    fn target(&self) -> &str {
        match self {
            Self::File(_) => "",
            Self::Websocket(a) => a.target(),
            Self::Deepgram(a) => a.target(),
            Self::OpenaiRealtime(a) => a.target(),
            Self::Segment(a) => a.target(),
        }
    }

    pub async fn open(&mut self, meta: &SessionMeta) -> Result<()> {
        match self {
            Self::File(a) => a.open(meta).await,
            Self::Websocket(a) => a.open(meta).await,
            Self::Deepgram(a) => a.open(meta).await,
            Self::OpenaiRealtime(a) => a.open(meta).await,
            Self::Segment(a) => a.open(meta).await,
        }
    }

    pub async fn write(&mut self, frame: &Bytes) -> Result<()> {
        match self {
            Self::File(a) => a.write(frame).await,
            Self::Websocket(a) => a.write(frame).await,
            Self::Deepgram(a) => a.write(frame).await,
            Self::OpenaiRealtime(a) => a.write(frame).await,
            Self::Segment(a) => a.write(frame).await,
        }
    }

    pub async fn flush(&mut self) -> Result<()> {
        match self {
            Self::File(a) => a.flush().await,
            Self::Websocket(a) => a.flush().await,
            Self::Deepgram(a) => a.flush().await,
            Self::OpenaiRealtime(a) => a.flush().await,
            Self::Segment(a) => a.flush().await,
        }
    }

    pub async fn close(&mut self) -> Result<()> {
        match self {
            Self::File(a) => a.close().await,
            Self::Websocket(a) => a.close().await,
            Self::Deepgram(a) => a.close().await,
            Self::OpenaiRealtime(a) => a.close().await,
            Self::Segment(a) => a.close().await,
        }
    }

    /// Tell the adapter where the next `open` starts in the call. Only the `websocket`
    /// adapter puts it on the wire; Deepgram and OpenAI keep it for `resume()`.
    pub fn set_resume(&mut self, resume: Resume) {
        match self {
            Self::Websocket(a) => a.set_resume(resume),
            Self::Deepgram(a) => a.set_resume(resume),
            Self::OpenaiRealtime(a) => a.set_resume(resume),
            Self::File(_) | Self::Segment(_) => {}
        }
    }

    /// The `Resume` of the latest `open` (the connection held, once it succeeded). Each
    /// connection is a new vendor stream: `format = "raw"` results leave vendor timestamps
    /// untouched (so `offset_ms` maps them back onto the call), while normalized results
    /// shift `start_ms`/`end_ms` by `offset_ms`. `None` for adapters without one.
    pub fn resume(&self) -> Option<Resume> {
        match self {
            Self::Deepgram(a) => Some(a.resume()),
            Self::OpenaiRealtime(a) => Some(a.resume()),
            Self::Websocket(a) => Some(a.resume()),
            Self::File(_) | Self::Segment(_) => None,
        }
    }

    /// Give up on the current connection after a failure. Unlike `close()` there is no
    /// goodbye (CloseStream/Close down a dead socket) and no waiting for the vendor.
    pub async fn discard(&mut self) {
        match self {
            // No connection to abandon; finalize the header but keep the `.part` name, the
            // next open() appends to it.
            Self::File(a) => a.discard().await,
            Self::Websocket(a) => a.discard(),
            Self::Deepgram(a) => a.discard(),
            Self::OpenaiRealtime(a) => a.discard(),
            Self::Segment(a) => a.discard(),
        }
    }

    /// Frames that reached the downstream since the last call. `streamed` is how many
    /// frames the call just made took: for the streaming adapters a successful `write`
    /// is the handoff, so it is that many. `file` and `segment` accept a frame into
    /// memory first, so they count it only once its bytes are written or its segment
    /// POST is accepted (see ARCHITECTURE.md, "What forwarded means").
    fn take_delivered(&mut self, streamed: u64) -> u64 {
        match self {
            Self::File(a) => a.take_delivered(),
            Self::Segment(a) => a.take_delivered(),
            Self::Websocket(_) | Self::Deepgram(_) | Self::OpenaiRealtime(_) => streamed,
        }
    }

    /// Frames the adapter wrote off itself since the last call; it has already counted
    /// them in `demarc_frames_dropped_total`.
    fn take_dropped(&mut self) -> u64 {
        match self {
            Self::File(a) => a.take_dropped(),
            Self::Segment(a) => a.take_dropped(),
            Self::Websocket(_) | Self::Deepgram(_) | Self::OpenaiRealtime(_) => 0,
        }
    }

    /// Delivery is hopeless: count whatever the adapter accepted but never delivered.
    fn write_off_held(&mut self) {
        match self {
            Self::File(a) => a.write_off("downstream_down"),
            Self::Segment(a) => a.write_off("downstream_down"),
            Self::Websocket(_) | Self::Deepgram(_) | Self::OpenaiRealtime(_) => {}
        }
    }

    /// Where the adapter reports what its `Drop` counts (file and segment hold audio
    /// across `write` calls; the others hold none).
    fn report_to(&mut self, unreported: &Arc<Unreported>) {
        match self {
            Self::File(a) => a.report_to(unreported.clone()),
            Self::Segment(a) => a.report_to(unreported.clone()),
            Self::Websocket(_) | Self::Deepgram(_) | Self::OpenaiRealtime(_) => {}
        }
    }

    /// Keep an idle downstream open. Only Deepgram needs it (it hangs up after ~10s
    /// without audio); a no-op for the rest.
    pub async fn keepalive(&mut self) -> Result<()> {
        match self {
            Self::Deepgram(a) => a.keepalive().await,
            Self::File(_) | Self::Websocket(_) | Self::OpenaiRealtime(_) | Self::Segment(_) => {
                Ok(())
            }
        }
    }
}

/// Where one downstream connection starts in the call. Handed to the adapter before each
/// `open`, because a reconnect leaves a gap the downstream cannot see: each vendor
/// connection is a new stream, and a replayed `websocket` stream looks like one unbroken
/// call.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Resume {
    /// Connection number within this adapter's session: 0 for the first, then 1, 2, ...
    pub seq: u64,
    /// Where this connection's audio starts, in ms of call audio (the sender's timeline,
    /// before any resampling). Counts audio this adapter was offered but never delivered
    /// (dropped on overflow or lost in an outage), so
    /// `downstream timestamp + offset_ms` is the position in the call.
    pub offset_ms: u64,
}

impl Resume {
    /// `seq > 0`: this connection replaces an earlier one.
    pub fn resumed(&self) -> bool {
        self.seq > 0
    }
}

/// A byte position in the sender's L16 stream as ms of call audio, rounded down. Whole
/// sample frames (one sample per channel) only, so an odd byte or a partial channel set
/// left by an odd-sized message adds nothing. Converted from the total, not per frame,
/// so rounding never accumulates. `protocol.rs` keeps `channels` and `sample_rate`
/// nonzero; `u64` samples × 1000 overflows only after ~3,000 years at 192 kHz.
fn offset_ms(bytes: u64, meta: &SessionMeta) -> u64 {
    let samples = bytes / (2 * u64::from(meta.channels));
    samples * 1000 / u64::from(meta.sample_rate)
}

/// One `warn` per second, process-wide, for held frames dropped as stale (every drop is
/// still counted in `frames_dropped_total{reason="overflow"}`). Returns how many were
/// suppressed since the last line, or `None` when this one is suppressed.
fn stale_warn_due() -> Option<u64> {
    static LAST: Mutex<Option<std::time::Instant>> = Mutex::new(None);
    static SUPPRESSED: AtomicU64 = AtomicU64::new(0);
    let mut last = LAST.lock().unwrap_or_else(|p| p.into_inner());
    if last.is_some_and(|t| t.elapsed() < Duration::from_secs(1)) {
        SUPPRESSED.fetch_add(1, Ordering::Relaxed);
        return None;
    }
    *last = Some(std::time::Instant::now());
    Some(SUPPRESSED.swap(0, Ordering::Relaxed))
}

/// What one adapter task did over the session's lifetime; folded into `session.close`.
#[derive(Debug, Default, Clone, Copy)]
pub struct AdapterStats {
    pub forwarded: u64,
    pub dropped: u64,
    /// `drop_oldest` only: a frame awaiting retry, dropped because the queue had evicted
    /// newer audio (counted as `overflow`, like the queue's own evictions).
    pub overflowed: u64,
    pub reconnects: u64,
}

impl std::ops::AddAssign for AdapterStats {
    fn add_assign(&mut self, o: Self) {
        self.forwarded += o.forwarded;
        self.dropped += o.dropped;
        self.overflowed += o.overflowed;
        self.reconnects += o.reconnects;
    }
}

/// Counts an adapter task made but never returned, because it was aborted (at
/// `drain_deadline`): the task's own `AdapterStats`, and what the file and segment
/// adapters count in their `Drop`. The session reads it after reaping the task, so its
/// `session.close` line agrees with the metrics, which were counted where the audio went
/// either way. A few counters per adapter, not audio.
#[derive(Debug, Default)]
pub struct Unreported(Mutex<AdapterStats>);

impl Unreported {
    pub fn add(&self, stats: AdapterStats) {
        *self.0.lock().unwrap() += stats;
    }

    pub fn take(&self) -> AdapterStats {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

/// With no frame for this long, the task pings the downstream (see `keepalive`). Half of
/// Deepgram's ~10s inactivity limit.
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(5);

/// While the queue is open the task retries a failing downstream forever. Once the queue
/// is closed (the session is over) it gives up this long after noticing, and writes off
/// whatever is still undelivered.
const CLOSED_RETRY_BUDGET: Duration = Duration::from_secs(5);

/// A connection must stay up this long before it counts as healthy: only then does the
/// backoff return to `initial` and the circuit breaker see a success. Resetting at
/// `open()` instead turns a vendor that accepts the upgrade and then hangs up (bad
/// parameters, exhausted quota, auth rejected after the upgrade) into a loop at the
/// `initial` delay for the life of every call. Ten seconds outlasts the round trips in
/// which a vendor typically rejects a stream and is short against a call. A chosen
/// value, not a measured one.
const HEALTHY_AFTER: Duration = Duration::from_secs(10);

/// While the breaker is open, a waiting session re-checks it at a jittered point within
/// this interval rather than sleeping out the whole cooldown (up to 60 s), which would
/// keep it off a recovered downstream and wake every waiter at the same instant.
const BREAKER_POLL: Duration = Duration::from_secs(1);

/// Keeps `demarc_downstreams_connected{adapter}` raised for exactly as long as a
/// downstream connection is held. A guard rather than paired increment/decrement calls
/// so that every exit path balances it, including the task being aborted mid-await.
struct ConnectedGuard(Gauge);

impl ConnectedGuard {
    fn new(kind: &'static str) -> Self {
        let gauge = gauge!("demarc_downstreams_connected", "adapter" => kind);
        gauge.increment(1.0);
        Self(gauge)
    }
}

impl Drop for ConnectedGuard {
    fn drop(&mut self) {
        self.0.decrement(1.0);
    }
}

/// The adapter task: drains one queue into one downstream, owning all reconnection.
/// Runs until the queue is closed *and* drained (or delivery becomes hopeless after the
/// session has already ended). Never touches the FreeSWITCH-facing socket.
pub async fn run(
    idx: usize,
    adapter: AdapterInstance,
    queue: Arc<FrameQueue>,
    meta: SessionMeta,
    reconnect: ReconnectCfg,
    seed: u64,
    unreported: Arc<Unreported>,
) -> AdapterStats {
    let mut adapter = adapter;
    adapter.report_to(&unreported);
    let kind = adapter.kind();
    // Local-disk failures are not a shared-vendor outage; nothing to break.
    let breaker = (kind != "file").then(|| Breaker::shared(idx, kind, adapter.target()));
    AdapterTask {
        kind,
        adapter,
        queue,
        meta,
        backoff: Backoff::new(reconnect, seed),
        breaker,
        probe: None,
        healthy_after: HEALTHY_AFTER,
        up_since: Instant::now(),
        proven: false,
        rejected: None,
        keepalive_interval: KEEPALIVE_INTERVAL,
        closed_retry_budget: CLOSED_RETRY_BUDGET,
        stats: AdapterStats::default(),
        connections: 0,
        forwarded: counter!("demarc_frames_forwarded_total", "adapter" => kind),
        latency: histogram!("demarc_frame_latency_seconds", "adapter" => kind),
        write_duration: histogram!("demarc_downstream_write_duration_seconds", "adapter" => kind),
        outage: histogram!("demarc_downstream_outage_duration_seconds", "adapter" => kind),
        unreported,
        returned: false,
    }
    .serve()
    .await
}

struct AdapterTask {
    kind: &'static str,
    adapter: AdapterInstance,
    queue: Arc<FrameQueue>,
    meta: SessionMeta,
    backoff: Backoff,
    /// Shared by every session dialing this endpoint; `None` for the file adapter.
    breaker: Option<Arc<Breaker>>,
    /// Held while this session is the breaker's probe; dropping it (the task ending or
    /// being aborted mid-probe) frees the slot.
    probe: Option<Probe>,
    /// When the current connection was opened, and whether it has since lasted
    /// `healthy_after` (see `settle`).
    up_since: Instant,
    proven: bool,
    /// Status of the last open, if the vendor refused it permanently (see
    /// `errclass::permanent_rejection`). Picks the drop reason if the session ends first.
    rejected: Option<u16>,
    healthy_after: Duration,
    // Fields rather than the consts directly so tests can run on a short clock.
    keepalive_interval: Duration,
    closed_retry_budget: Duration,
    stats: AdapterStats,
    /// Connections opened so far; the next one's `Resume::seq`.
    connections: u64,
    // Handles resolved once per adapter task: a labelled metric macro call is a registry
    // lookup (and a label allocation) every time, which is too much per frame.
    /// Frames durably handed off to the downstream.
    forwarded: Counter,
    /// Reader receipt -> `write` returned `Ok`, per delivered frame.
    latency: Histogram,
    /// Duration of each successful `write` call.
    write_duration: Histogram,
    /// First failure -> connection restored, per outage that ended.
    outage: Histogram,
    /// Gets `stats` if the task is dropped before `serve` returns them.
    unreported: Arc<Unreported>,
    returned: bool,
}

impl Drop for AdapterTask {
    /// Runs before the adapter's own `Drop` (fields drop after this), which reports to
    /// the same `unreported`; both only add, so the order doesn't matter.
    fn drop(&mut self) {
        if !self.returned {
            self.unreported.add(self.stats);
        }
    }
}

impl AdapterTask {
    async fn serve(mut self) -> AdapterStats {
        self.deliver().await;
        self.returned = true;
        self.stats
    }

    async fn deliver(&mut self) {
        let kind = self.kind;

        // If the session ends before we ever connect, everything buffered is lost.
        // Close the adapter anyway: OpenAI `open()` can start `ResultsSink` on WS
        // connect and still fail before returning `Ok` (e.g. `session.update`), so
        // `close()` ensures any started sink still emits `session.end` and drains.
        let Some(mut connected) = self.connect_with_backoff(false, None, &mut None).await else {
            self.abandon(0).await;
            let _ = self.adapter.close().await;
            return;
        };

        'frames: loop {
            self.settle();
            let slot =
                match tokio::time::timeout(self.keepalive_interval, self.queue.pop_slot()).await {
                    Ok(Some(popped)) => popped,
                    Ok(None) => break,
                    Err(_idle) => {
                        if let Err(e) = self.adapter.keepalive().await {
                            match self.recover(connected, &e, &mut None).await {
                                Some(c) => connected = c,
                                None => {
                                    self.abandon(0).await;
                                    break;
                                }
                            }
                        }
                        continue;
                    }
                };

            // Deliver this frame, reconnecting as needed. Frames arriving meanwhile pile
            // up in the queue, where the overflow policy — not this loop — decides their
            // fate (including, under `drop_oldest`, this frame's: see `connect_with_backoff`).
            let mut in_flight = Some(slot);
            while let Some(Slot {
                frame, received, ..
            }) = &in_flight
            {
                // Per-frame cost of the timing: two `Instant::now()` reads (the second
                // also ends the latency measurement) and two histogram records on cached
                // handles; in metrics-exporter-prometheus 0.15 each record is one more
                // clock read and a push onto a lock-free sample bucket. Not benchmarked.
                let write_started = Instant::now();
                match self.adapter.write(frame).await {
                    Ok(()) => {
                        let done = Instant::now();
                        self.write_duration
                            .record(done.duration_since(write_started).as_secs_f64());
                        self.latency
                            .record(done.saturating_duration_since(*received).as_secs_f64());
                        // `forwarded` is counted where the adapter says the audio is
                        // durably handed off (see `settle_counts`), not here.
                        self.settle_counts(1);
                        self.queue.settle();
                        break;
                    }
                    Err(e) => match self.recover(connected, &e, &mut in_flight).await {
                        // retry the same frame on the new connection, unless it was dropped
                        Some(c) => connected = c,
                        None => {
                            self.abandon(u64::from(in_flight.is_some())).await;
                            break 'frames;
                        }
                    },
                }
            }
        }

        if let Err(e) = self.adapter.flush().await {
            crate::warn_throttled!(kind, &e, "flush on close failed", call_id = %self.meta.call_id);
        }
        self.settle_counts(0);
        if let Err(e) = self.adapter.close().await {
            crate::warn_throttled!(kind, &e, "close failed", call_id = %self.meta.call_id);
        }
        self.settle_counts(0);
        // Print any suppressed count whose window ran out with no later failure to carry it.
        crate::logthrottle::flush_expired();
    }

    /// Open the downstream, retrying with backoff. The one give-up rule: while the queue
    /// is open, retry forever; once it is closed, retry for `closed_retry_budget` more
    /// and then return `None`. `reconnecting` marks attempts that count as reconnects.
    /// Backoff is not reset here: opening is not success (see `HEALTHY_AFTER`).
    ///
    /// `down_since` is when the outage began, if the caller already knows (a failed
    /// write); an initial connect leaves it `None` and the outage starts at its first
    /// failed open, or at its first refusal by an open breaker. Time spent waiting on the
    /// breaker is part of the outage. A successful open records the outage's duration. An
    /// outage that never ends (`None` returned) is not recorded: the session is over, and
    /// its lost frames are in `frames_dropped_total{reason="downstream_down"}` (or
    /// `downstream_rejected`).
    ///
    /// `in_flight` is a frame already popped that the new connection carries first; with
    /// none, the next frame is the queue's head. Under `drop_oldest`, once the queue has
    /// evicted audio that came after it, it is dropped (counted as `overflow`) and set to
    /// `None`: delivering it would put stale audio right before a gap, so this
    /// connection's `offset_ms` would be wrong for every frame after the first.
    async fn connect_with_backoff(
        &mut self,
        reconnecting: bool,
        mut down_since: Option<Instant>,
        in_flight: &mut Option<Slot>,
    ) -> Option<ConnectedGuard> {
        let kind = self.kind;
        let mut closed_since: Option<Instant> = None;
        loop {
            // Process-wide gate: when this adapter is known to be down, wait for the
            // breaker's probe slot instead of dialing. Same give-up rule as below.
            if let Some(breaker) = &self.breaker {
                match breaker.admit() {
                    Ok(probe) => self.probe = probe,
                    Err(wait) => {
                        down_since.get_or_insert_with(Instant::now);
                        tracing::debug!(call_id = %self.meta.call_id, adapter = kind, wait_ms = wait.as_millis() as u64, "circuit breaker open; not dialing");
                        // Check back at least every BREAKER_POLL, at a jittered point, so
                        // a breaker that closes early is noticed within about a second and
                        // the waiting sessions don't all dial at the same instant.
                        let nap = self.backoff.scatter(wait.min(BREAKER_POLL));
                        let nap = self.cap_to_budget(&mut closed_since, nap)?;
                        tokio::time::sleep(nap).await;
                        continue;
                    }
                }
            }
            if reconnecting {
                counter!("demarc_downstream_reconnects_total", "adapter" => kind).increment(1);
                self.stats.reconnects += 1;
            }
            if in_flight
                .as_ref()
                .is_some_and(|slot| self.queue.evicted_after(slot.end()))
            {
                *in_flight = None;
                // Counted here, so no longer the session's to count on an abort.
                self.queue.settle();
                counter!("demarc_frames_dropped_total", "reason" => "overflow", "adapter" => kind)
                    .increment(1);
                self.stats.overflowed += 1;
                // At most once per outage per session (`in_flight` stays `None` from here
                // on), but a shared vendor outage ends in every session at about the same time.
                if let Some(suppressed) = stale_warn_due() {
                    tracing::warn!(call_id = %self.meta.call_id, adapter = kind, suppressed, "dropped the frame awaiting retry: drop_oldest evicted newer audio during the outage");
                }
            }
            // Recomputed per attempt: a long outage keeps moving the start point.
            let start = match in_flight {
                Some(slot) => slot.pos,
                None => self.queue.next_offset(),
            };
            let resume = Resume {
                seq: self.connections,
                offset_ms: offset_ms(start, &self.meta),
            };
            self.adapter.set_resume(resume);
            let err = match self.adapter.open(&self.meta).await {
                Ok(()) => {
                    self.connections += 1;
                    self.up_since = Instant::now();
                    self.proven = false;
                    self.rejected = None;
                    if let Some(since) = down_since {
                        self.outage.record(since.elapsed().as_secs_f64());
                    }
                    if resume.resumed() {
                        tracing::info!(
                            call_id = %self.meta.call_id,
                            adapter = kind,
                            seq = resume.seq,
                            offset_ms = resume.offset_ms,
                            "downstream resumed"
                        );
                    }
                    return Some(ConnectedGuard::new(kind));
                }
                Err(e) => e,
            };
            down_since.get_or_insert_with(Instant::now);
            self.rejected = crate::errclass::permanent_rejection(&err);
            // Permanent refusals (bad key, wrong path) don't get better with speed.
            let mut delay = match self.rejected {
                Some(_) => self.backoff.max_delay(),
                None => self.backoff.next_delay(),
            };
            crate::warn_throttled!(kind, &err, "downstream open failed", call_id = %self.meta.call_id, permanent = self.rejected.is_some(), retry_in_ms = delay.as_millis() as u64);
            self.note_failure();
            delay = self.cap_to_budget(&mut closed_since, delay)?;
            tokio::time::sleep(delay).await;
        }
    }

    /// Once the queue is closed, retrying is allowed only for `closed_retry_budget`.
    /// Returns the wait clipped to what is left, or `None` when the budget is spent.
    fn cap_to_budget(
        &self,
        closed_since: &mut Option<Instant>,
        wait: Duration,
    ) -> Option<Duration> {
        if !self.queue.is_closed() {
            return Some(wait);
        }
        let since = *closed_since.get_or_insert_with(Instant::now);
        let left = self.closed_retry_budget.saturating_sub(since.elapsed());
        (!left.is_zero()).then(|| wait.min(left))
    }

    /// Once the current connection has lasted `healthy_after`, credit it: backoff
    /// returns to `initial` and the breaker sees a success.
    fn settle(&mut self) {
        if self.proven || self.up_since.elapsed() < self.healthy_after {
            return;
        }
        self.proven = true;
        self.backoff.reset();
        self.probe = None;
        if self.breaker.as_ref().is_some_and(|b| b.record_success()) {
            let state = "closed";
            counter!("demarc_breaker_transitions_total", "adapter" => self.kind, "state" => state)
                .increment(1);
            tracing::info!(
                adapter = self.kind,
                "circuit breaker closed: downstream healthy again"
            );
        }
    }

    /// A failed open, or a connection lost before it proved healthy.
    fn note_failure(&mut self) {
        let (opened, reopened) = match self.probe.take() {
            Some(probe) => (false, probe.failed()),
            None => {
                let opened = self.breaker.as_ref().is_some_and(|b| b.record_failure());
                (opened, false)
            }
        };
        if opened {
            // Counted only closed -> open, so opens and closes pair up; a failed probe
            // leaves an open breaker open (it only lengthens the cooldown).
            let state = "open";
            counter!("demarc_breaker_transitions_total", "adapter" => self.kind, "state" => state)
                .increment(1);
        }
        if opened || reopened {
            // Once per transition, not once per session.
            tracing::warn!(adapter = self.kind, "circuit breaker open: downstream failing across sessions; pausing new connection attempts");
        }
    }

    /// A write or keepalive failed: throw the dead connection away, back off, and
    /// reconnect. `None` means the session is over and the downstream stayed down.
    async fn recover(
        &mut self,
        connected: ConnectedGuard,
        err: &anyhow::Error,
        in_flight: &mut Option<Slot>,
    ) -> Option<ConnectedGuard> {
        let down_since = Instant::now();
        self.settle();
        if !self.proven {
            self.note_failure();
        }
        let delay = self.backoff.next_delay();
        crate::warn_throttled!(self.kind, err, "downstream write failed; reconnecting", call_id = %self.meta.call_id, retry_in_ms = delay.as_millis() as u64);
        self.adapter.discard().await;
        self.settle_counts(0);
        drop(connected);
        tokio::time::sleep(delay).await;
        self.connect_with_backoff(true, Some(down_since), in_flight)
            .await
    }

    /// Fold what the adapter reports as delivered or written off into the task's stats
    /// and the metrics. `streamed` is the number of frames the preceding `write` took.
    fn settle_counts(&mut self, streamed: u64) {
        let delivered = self.adapter.take_delivered(streamed);
        if delivered > 0 {
            self.stats.forwarded += delivered;
            self.forwarded.increment(delivered);
        }
        self.stats.dropped += self.adapter.take_dropped();
    }

    /// Delivery is hopeless: count the in-flight frame (if any) and everything still
    /// queued as lost. Only called once the queue is closed, so the drain terminates.
    async fn abandon(&mut self, in_flight: u64) {
        let mut dropped = in_flight;
        while self.queue.pop().await.is_some() {
            dropped += 1;
        }
        self.queue.settle();
        // Audio the adapter accepted but never delivered is counted by the adapter.
        self.adapter.write_off_held();
        self.settle_counts(0);
        if dropped > 0 {
            let reason = if self.rejected.is_some() {
                "downstream_rejected"
            } else {
                "downstream_down"
            };
            counter!("demarc_frames_dropped_total", "reason" => reason, "adapter" => self.kind)
                .increment(dropped);
            tracing::warn!(call_id = %self.meta.call_id, adapter = self.kind, dropped, reason, "downstream unreachable after session end; dropping undelivered frames");
        }
        self.stats.dropped += dropped;
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::sync::Mutex;

    use futures_util::{SinkExt, StreamExt};
    use metrics::{GaugeFn, Key, KeyName, Metadata, Recorder, SharedString, Unit};
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;
    use tokio_tungstenite::tungstenite::Message;

    use super::*;

    /// Records the value of every gauge it hands out into one shared cell.
    #[derive(Default)]
    struct GaugeCell(Mutex<f64>);

    impl GaugeFn for GaugeCell {
        fn increment(&self, value: f64) {
            *self.0.lock().unwrap() += value;
        }
        fn decrement(&self, value: f64) {
            *self.0.lock().unwrap() -= value;
        }
        fn set(&self, value: f64) {
            *self.0.lock().unwrap() = value;
        }
    }

    struct CellRecorder(Arc<GaugeCell>);

    impl Recorder for CellRecorder {
        fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn register_counter(&self, _: &Key, _: &Metadata<'_>) -> metrics::Counter {
            metrics::Counter::noop()
        }
        fn register_gauge(&self, _: &Key, _: &Metadata<'_>) -> Gauge {
            Gauge::from_arc(self.0.clone())
        }
        fn register_histogram(&self, _: &Key, _: &Metadata<'_>) -> metrics::Histogram {
            metrics::Histogram::noop()
        }
    }

    fn connected_after(f: impl FnOnce()) -> f64 {
        let cell = Arc::new(GaugeCell::default());
        metrics::with_local_recorder(&CellRecorder(cell.clone()), f);
        let value = *cell.0.lock().unwrap();
        value
    }

    #[test]
    fn connected_guard_balances_however_it_is_dropped() {
        assert_eq!(connected_after(|| drop(ConnectedGuard::new("file"))), 0.0);
        assert_eq!(
            connected_after(|| {
                let a = ConnectedGuard::new("file");
                let b = ConnectedGuard::new("file");
                drop(a);
                drop(b);
            }),
            0.0
        );
        // ...and it is raised while held.
        let cell = Arc::new(GaugeCell::default());
        let held = metrics::with_local_recorder(&CellRecorder(cell.clone()), || {
            ConnectedGuard::new("file")
        });
        assert_eq!(*cell.0.lock().unwrap(), 1.0);
        drop(held); // drops outside the recorder scope: the guard keeps its own handle
        assert_eq!(*cell.0.lock().unwrap(), 0.0);
    }

    #[test]
    fn connected_guard_is_released_when_the_task_is_aborted() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let cell = Arc::new(GaugeCell::default());
        let seen_up = rt.block_on(async {
            let held = metrics::with_local_recorder(&CellRecorder(cell.clone()), || {
                ConnectedGuard::new("file")
            });
            let task = tokio::spawn(async move {
                let _held = held;
                std::future::pending::<()>().await;
            });
            tokio::task::yield_now().await; // let it start and take ownership
            let up = *cell.0.lock().unwrap();
            task.abort();
            let _ = task.await;
            up
        });
        assert_eq!(seen_up, 1.0);
        assert_eq!(*cell.0.lock().unwrap(), 0.0, "abort must release the guard");
    }

    /// A vendor that records every text/binary message and answers CloseStream (or a
    /// client Close) by closing, like the real thing.
    async fn spawn_vendor() -> (SocketAddr, mpsc::UnboundedReceiver<Message>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let tx = tx.clone();
                tokio::spawn(async move {
                    let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
                        return;
                    };
                    while let Some(Ok(msg)) = ws.next().await {
                        let done = match &msg {
                            Message::Text(t) => t.contains("CloseStream"),
                            Message::Close(_) => true,
                            _ => false,
                        };
                        let _ = tx.send(msg);
                        if done {
                            let _ = ws.send(Message::Close(None)).await;
                            break;
                        }
                    }
                });
            }
        });
        (addr, rx)
    }

    /// An address nothing listens on: connects are refused immediately.
    async fn dead_addr() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap()
    }

    /// A task on a short clock, with no breaker. Also used by the file and segment tests.
    pub(super) fn task(adapter: AdapterInstance, queue: Arc<FrameQueue>) -> AdapterTask {
        let kind = adapter.kind();
        AdapterTask {
            kind,
            adapter,
            queue,
            meta: SessionMeta::absent(),
            backoff: Backoff::new(
                ReconnectCfg {
                    initial: Duration::from_millis(20),
                    max: Duration::from_millis(50),
                    multiplier: 2.0,
                    jitter: 0.0,
                },
                1,
            ),
            breaker: None,
            probe: None,
            healthy_after: Duration::from_millis(200),
            up_since: Instant::now(),
            proven: false,
            rejected: None,
            keepalive_interval: Duration::from_secs(60),
            closed_retry_budget: Duration::from_millis(300),
            stats: AdapterStats::default(),
            connections: 0,
            forwarded: counter!("demarc_frames_forwarded_total", "adapter" => kind),
            latency: Histogram::noop(),
            write_duration: Histogram::noop(),
            outage: Histogram::noop(),
            unreported: Arc::default(),
            returned: false,
        }
    }

    fn queue() -> Arc<FrameQueue> {
        Arc::new(FrameQueue::drop_oldest(16))
    }

    #[tokio::test]
    async fn idle_deepgram_stream_gets_keepalives_and_audio_still_flows() {
        let (addr, mut vendor) = spawn_vendor().await;
        let q = queue();
        let mut t = task(
            AdapterInstance::Deepgram(DeepgramAdapter::new(
                "k".into(),
                format!("ws://{addr}/listen"),
                None,
                None,
            )),
            q.clone(),
        );
        t.keepalive_interval = Duration::from_millis(100);
        let handle = tokio::spawn(t.serve());

        let mut keepalives = 0;
        while keepalives < 2 {
            let msg = tokio::time::timeout(Duration::from_secs(3), vendor.recv())
                .await
                .expect("keepalive within 3s")
                .unwrap();
            if matches!(&msg, Message::Text(t) if t.as_str() == r#"{"type":"KeepAlive"}"#) {
                keepalives += 1;
            }
        }

        q.push(Bytes::from_static(&[1, 2, 3, 4])).unwrap();
        q.close();
        let stats = tokio::time::timeout(Duration::from_secs(10), handle)
            .await
            .expect("serve ends after close")
            .unwrap();
        assert_eq!((stats.forwarded, stats.dropped), (1, 0));
    }

    #[tokio::test]
    async fn closed_empty_queue_ends_the_task_promptly_despite_keepalive_wait() {
        let (addr, _vendor) = spawn_vendor().await;
        let q = queue();
        let adapter = AdapterInstance::Websocket(
            WebsocketAdapter::new(format!("ws://{addr}/x"), None).unwrap(),
        );
        // The real, production intervals.
        let handle = tokio::spawn(run(
            0,
            adapter,
            q.clone(),
            SessionMeta::absent(),
            ReconnectCfg::default(),
            1,
            Arc::default(),
        ));
        tokio::time::sleep(Duration::from_millis(100)).await; // connect, park in pop()
        q.close();
        let stats = tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("closing an empty queue must end the task promptly")
            .unwrap();
        assert_eq!((stats.forwarded, stats.dropped), (0, 0));
    }

    #[tokio::test]
    async fn retries_forever_while_the_queue_is_open_then_gives_up_after_the_budget() {
        let addr = dead_addr().await;
        let q = queue();
        q.push(Bytes::from_static(b"aa")).unwrap();
        q.push(Bytes::from_static(b"bb")).unwrap();
        let t = task(
            AdapterInstance::Websocket(
                WebsocketAdapter::new(format!("ws://{addr}/x"), None).unwrap(),
            ),
            q.clone(),
        );
        let handle = tokio::spawn(t.serve());

        // Well past the 300ms budget, but the session is still live: keep trying.
        tokio::time::sleep(Duration::from_millis(700)).await;
        assert!(
            !handle.is_finished(),
            "must not give up while the queue is open"
        );

        q.close();
        let stats = tokio::time::timeout(Duration::from_secs(3), handle)
            .await
            .expect("must give up once the budget after closure is spent")
            .unwrap();
        assert_eq!(stats.forwarded, 0);
        assert_eq!(
            stats.dropped, 2,
            "everything still queued is counted as lost"
        );
    }

    #[test]
    fn offset_ms_rounds_down_whole_sample_frames_from_the_total() {
        let meta = |rate, ch| {
            SessionMeta::from_text(&format!(r#"{{"sample_rate":{rate},"channels":{ch}}}"#))
        };
        let stereo16k = meta(16000, 2);
        assert_eq!(offset_ms(640, &stereo16k), 10, "640 B = 160 stereo samples");
        assert_eq!(
            offset_ms(643, &stereo16k),
            10,
            "a partial sample frame adds nothing"
        );
        assert_eq!(
            offset_ms(63, &stereo16k),
            0,
            "15.75 samples rounds down to 0 ms"
        );
        // 11025 Hz: 20 ms is 220.5 samples, so frames are odd-sized. Summing per-frame
        // rounded values would lose 0.5 ms per frame; converting the total does not.
        let mono11k = meta(11025, 1);
        assert_eq!(
            offset_ms(441 * 1000, &mono11k),
            20_000,
            "1000 x 441 B is 20 s"
        );
    }

    #[tokio::test]
    async fn a_retried_frame_that_drop_oldest_has_moved_past_is_dropped_not_delivered() {
        let (addr, mut vendor) = spawn_vendor().await;
        let ws = || {
            AdapterInstance::Websocket(
                WebsocketAdapter::new(format!("ws://{addr}/x"), None).unwrap(),
            )
        };
        let frame = || Bytes::from(vec![0u8; 1600]); // 100 ms at the default 8 kHz mono

        // Outage: the frame at 0 failed; the queue then evicted the frames at 100 and
        // 200 ms and holds 300 and 400 ms.
        let q = Arc::new(FrameQueue::drop_oldest(2));
        q.push(frame()).unwrap();
        let mut in_flight = q.pop_slot().await;
        for _ in 0..4 {
            q.push(frame()).unwrap();
        }
        let mut t = task(ws(), q.clone());
        assert!(t
            .connect_with_backoff(true, None, &mut in_flight)
            .await
            .is_some());
        assert!(
            in_flight.is_none(),
            "the stale frame must not be delivered ahead of a gap"
        );
        assert_eq!(t.stats.overflowed, 1, "and it is counted");
        assert_eq!(
            q.in_flight(),
            0,
            "once, so an abort now would not count it again as drain_deadline"
        );
        let Some(Message::Text(meta)) = vendor.recv().await else {
            panic!("no metadata")
        };
        let meta: serde_json::Value = serde_json::from_str(&meta).unwrap();
        assert_eq!(
            meta["offset_ms"], 300,
            "the connection starts at the queue's head"
        );
        t.adapter.discard().await;

        // Short outage, nothing evicted: the failed frame is retried and the offset is its own.
        let q = Arc::new(FrameQueue::drop_oldest(4));
        q.push(frame()).unwrap(); // at 100 ms, right after the in-flight frame
        let mut t = task(ws(), q);
        let mut in_flight = Some(Slot {
            frame: frame(),
            received: Instant::now(),
            pos: 0,
        });
        assert!(t
            .connect_with_backoff(true, None, &mut in_flight)
            .await
            .is_some());
        assert!(
            in_flight.is_some(),
            "a frame with no gap after it is still retried"
        );
        assert_eq!(t.stats.overflowed, 0);
        let Some(Message::Text(meta)) = vendor.recv().await else {
            panic!("no metadata")
        };
        let meta: serde_json::Value = serde_json::from_str(&meta).unwrap();
        assert_eq!(meta["offset_ms"], 0);
        assert_eq!(meta["seq"], 0);
    }

    #[tokio::test]
    async fn a_connection_lost_mid_call_is_replaced() {
        // One vendor that severs the first connection after its first frame.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, mut rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            for conn in 0.. {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
                while let Some(Ok(msg)) = ws.next().await {
                    if let Message::Binary(b) = msg {
                        let _ = tx.send((conn, b));
                        if conn == 0 {
                            break; // drop without a close frame
                        }
                    }
                }
            }
        });

        let q = queue();
        let t = task(
            AdapterInstance::Websocket(
                WebsocketAdapter::new(format!("ws://{addr}/x"), None).unwrap(),
            ),
            q.clone(),
        );
        let handle = tokio::spawn(t.serve());

        q.push(Bytes::from_static(b"one")).unwrap();
        assert_eq!(rx.recv().await.unwrap().0, 0);
        // Keep feeding until the dead connection is noticed and a new one carries data.
        let mut got_on_new_conn = false;
        for _ in 0..50 {
            q.push(Bytes::from_static(b"more")).unwrap();
            if let Ok(Some((conn, _))) =
                tokio::time::timeout(Duration::from_millis(100), rx.recv()).await
            {
                if conn == 1 {
                    got_on_new_conn = true;
                    break;
                }
            }
        }
        q.close();
        let stats = handle.await.unwrap();
        assert!(got_on_new_conn, "audio must resume on a fresh connection");
        assert!(stats.reconnects >= 1);
    }

    /// What the misbehaving vendor does with each connection.
    #[derive(Clone, Copy)]
    enum Behaviour {
        /// Completes the upgrade, then closes straight away.
        CloseAfterUpgrade,
        /// Refuses the upgrade with HTTP 401.
        Reject401,
    }

    /// A vendor that logs when each connection attempt arrived.
    async fn spawn_bad_vendor(how: Behaviour) -> (SocketAddr, Arc<Mutex<Vec<Instant>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let attempts = Arc::new(Mutex::new(Vec::new()));
        let log = attempts.clone();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                log.lock().unwrap().push(Instant::now());
                tokio::spawn(async move {
                    match how {
                        Behaviour::CloseAfterUpgrade => {
                            let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
                                return;
                            };
                            let _ = ws.close(None).await;
                            // Let the close frame reach the client before the socket goes.
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                        Behaviour::Reject401 => {
                            use tokio::io::{AsyncReadExt, AsyncWriteExt};
                            let mut buf = [0u8; 2048];
                            let _ = stream.read(&mut buf).await;
                            let _ = stream
                                .write_all(
                                    b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                                )
                                .await;
                        }
                    }
                });
            }
        });
        (addr, attempts)
    }

    fn ws_task(addr: SocketAddr, q: Arc<FrameQueue>) -> AdapterTask {
        task(
            AdapterInstance::Websocket(
                WebsocketAdapter::new(format!("ws://{addr}/x"), None).unwrap(),
            ),
            q,
        )
    }

    fn backoff_of(initial_ms: u64, max_ms: u64, multiplier: f64, seed: u64) -> Backoff {
        Backoff::new(
            ReconnectCfg {
                initial: Duration::from_millis(initial_ms),
                max: Duration::from_millis(max_ms),
                multiplier,
                jitter: 0.0,
            },
            seed,
        )
    }

    /// Feed one frame every 10ms until `stop` elapses, then close the queue.
    async fn feed_for(q: &FrameQueue, stop: Duration) {
        let end = Instant::now() + stop;
        while Instant::now() < end {
            let _ = q.push(Bytes::from_static(b"frame"));
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        q.close();
    }

    #[tokio::test]
    async fn a_vendor_that_accepts_then_hangs_up_gets_slower_retries_not_a_tight_loop() {
        let (addr, attempts) = spawn_bad_vendor(Behaviour::CloseAfterUpgrade).await;
        let q = queue();
        let mut t = ws_task(addr, q.clone());
        // healthy_after (200ms) is longer than any connection here survives.
        t.backoff = backoff_of(100, 400, 2.0, 1);
        let handle = tokio::spawn(t.serve());
        feed_for(&q, Duration::from_millis(1600)).await;
        let _ = handle.await;

        let at = attempts.lock().unwrap().clone();
        // Reset-on-open would retry every ~100ms: 15+ attempts. With growth the delays
        // go 100, 200, 400, 400...: about 6.
        assert!(at.len() >= 3, "should keep retrying, saw {}", at.len());
        assert!(
            at.len() <= 9,
            "tight reconnect loop: {} attempts in 1.6s",
            at.len()
        );
        let last_gap = at[at.len() - 1] - at[at.len() - 2];
        assert!(
            last_gap >= Duration::from_millis(350),
            "backoff must have grown to the cap, last gap {last_gap:?}"
        );
    }

    #[tokio::test]
    async fn a_connection_that_stays_up_resets_the_backoff() {
        let (addr, _vendor) = spawn_vendor().await;
        let q = queue();
        let mut t = ws_task(addr, q.clone());
        // Long enough that the settle() straight after connecting can't see it elapsed,
        // even on a loaded machine.
        t.healthy_after = Duration::from_millis(500);
        // Grow the backoff as if there had been several failures.
        for _ in 0..4 {
            t.backoff.next_delay();
        }
        let guard = t
            .connect_with_backoff(false, None, &mut None)
            .await
            .expect("connects");
        t.settle();
        assert!(!t.proven, "opening alone is not health");
        tokio::time::sleep(Duration::from_millis(520)).await;
        t.settle();
        assert!(t.proven);
        assert_eq!(
            t.backoff.next_delay(),
            Duration::from_millis(20),
            "back to initial"
        );
        drop(guard);
    }

    #[tokio::test]
    async fn a_401_on_the_upgrade_retries_at_the_max_delay() {
        let (addr, attempts) = spawn_bad_vendor(Behaviour::Reject401).await;
        let q = queue();
        let mut t = ws_task(addr, q.clone());
        // initial 100ms would give ~10 attempts in 1s; the max of 400ms gives ~3.
        t.backoff = backoff_of(100, 400, 1.0, 1);
        let handle = tokio::spawn(t.serve());
        tokio::time::sleep(Duration::from_millis(1000)).await;
        // Counted before closing the queue: after that, the give-up budget retries too.
        let at = attempts.lock().unwrap().clone();
        q.close();
        let _ = handle.await;
        assert!(
            at.len() >= 2 && at.len() <= 4,
            "saw {} attempts: {:?}",
            at.len(),
            at.windows(2).map(|w| w[1] - w[0]).collect::<Vec<_>>()
        );
        // Initial would be 100ms. 300 leaves slack for a late-logged first accept.
        assert!(
            at[1] - at[0] >= Duration::from_millis(300),
            "gap {:?}",
            at[1] - at[0]
        );
    }

    #[test]
    fn a_session_that_ends_against_a_rejecting_vendor_counts_downstream_rejected() {
        let counts = Arc::new(CounterMap::default());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let stats = metrics::with_local_recorder(&CounterRecorder(counts.clone()), || {
            rt.block_on(async {
                let (addr, _attempts) = spawn_bad_vendor(Behaviour::Reject401).await;
                let q = queue();
                q.push(Bytes::from_static(b"aa")).unwrap();
                q.push(Bytes::from_static(b"bb")).unwrap();
                q.close();
                ws_task(addr, q).serve().await
            })
        });
        assert_eq!(stats.dropped, 2);
        let seen = counts.0.lock().unwrap().clone();
        assert_eq!(seen.get("downstream_rejected"), Some(&2), "got {seen:?}");
        assert_eq!(seen.get("downstream_down"), None);
    }

    /// A breaker opened by "other sessions", with a cooldown far longer than any test.
    fn tripped_breaker() -> Arc<Breaker> {
        let b = Arc::new(Breaker::new(
            1,
            Duration::from_secs(60),
            Duration::from_secs(60),
        ));
        assert!(b.record_failure());
        b
    }

    #[tokio::test(start_paused = true)]
    async fn a_session_waiting_on_an_open_breaker_gives_up_on_budget_and_counts_its_frames() {
        let (addr, attempts) = spawn_bad_vendor(Behaviour::Reject401).await;
        let q = queue();
        q.push(Bytes::from_static(b"aa")).unwrap();
        q.push(Bytes::from_static(b"bb")).unwrap();
        let mut t = ws_task(addr, q.clone());
        t.breaker = Some(tripped_breaker());
        let started = Instant::now();
        let handle = tokio::spawn(t.serve());

        // Live session: waits on the breaker as long as it takes, never dials.
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert!(
            !handle.is_finished(),
            "must not give up while the queue is open"
        );
        q.close();
        let stats = handle.await.unwrap();

        let budget_spent = started.elapsed() - Duration::from_secs(30);
        assert!(
            budget_spent >= Duration::from_millis(300) && budget_spent < Duration::from_secs(2),
            "gave up after {budget_spent:?}, not on the 300ms budget"
        );
        assert_eq!(stats.dropped, 2, "the queued frames are counted as lost");
        assert_eq!(stats.forwarded, 0);
        assert!(
            attempts.lock().unwrap().is_empty(),
            "nothing dialed while open"
        );
    }

    /// Keeps every value recorded into a histogram.
    #[derive(Default)]
    struct Samples(Mutex<Vec<f64>>);

    impl metrics::HistogramFn for Samples {
        fn record(&self, value: f64) {
            self.0.lock().unwrap().push(value);
        }
    }

    #[tokio::test]
    async fn time_spent_waiting_on_an_open_breaker_counts_as_outage() {
        // Real time: the probe dials a real socket, which paused time would race past.
        let (addr, _rx) = spawn_vendor().await;
        let cooldown = Duration::from_millis(300);
        let breaker = Arc::new(Breaker::new(1, cooldown, cooldown));
        assert!(breaker.record_failure());
        let q = queue();
        let mut t = ws_task(addr, q.clone());
        t.breaker = Some(breaker);
        let samples = Arc::new(Samples::default());
        t.outage = Histogram::from_arc(samples.clone());

        let guard = t
            .connect_with_backoff(false, None, &mut None)
            .await
            .expect("connects");
        drop(guard);
        let seen = samples.0.lock().unwrap().clone();
        assert_eq!(
            seen.len(),
            1,
            "one outage, ended by the probe's open: {seen:?}"
        );
        // The session found the breaker open, so its outage began then, not at a failed
        // open of its own (it had none).
        assert!(
            seen[0] >= 0.25,
            "outage {}s excludes the breaker wait",
            seen[0]
        );
        q.close();
    }

    #[test]
    fn breaker_opens_and_closes_are_each_counted_once() {
        let counts = Arc::new(CounterMap::default());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        metrics::with_local_recorder(&CounterRecorder(counts.clone()), || {
            rt.block_on(async {
                let breaker = Arc::new(Breaker::new(
                    1,
                    Duration::from_millis(50),
                    Duration::from_millis(50),
                ));
                // One failure trips a threshold-1 breaker.
                let mut t = ws_task(dead_addr().await, queue());
                t.breaker = Some(breaker.clone());
                t.note_failure();
                assert!(breaker.is_open());
                // A failure from a session that is not the probe moves nothing.
                t.note_failure();

                // Another session probes a healthy vendor and stays up past the mark.
                let (good, _rx) = spawn_vendor().await;
                let mut t = ws_task(good, queue());
                t.breaker = Some(breaker.clone());
                let guard = t
                    .connect_with_backoff(false, None, &mut None)
                    .await
                    .expect("connects");
                tokio::time::sleep(t.healthy_after).await;
                t.settle();
                t.settle();
                assert!(!breaker.is_open());
                drop(guard);
            })
        });
        let seen = counts.0.lock().unwrap().clone();
        assert_eq!(seen.get("breaker_open"), Some(&1), "got {seen:?}");
        assert_eq!(seen.get("breaker_closed"), Some(&1), "got {seen:?}");
    }

    #[tokio::test]
    async fn a_probe_aborted_mid_attempt_releases_the_probe_slot() {
        // Accepts TCP and never answers the upgrade: the probe hangs in open().
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hold = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                held.push(stream);
            }
        });
        let breaker = Arc::new(Breaker::new(
            1,
            Duration::from_millis(20),
            Duration::from_millis(20),
        ));
        assert!(breaker.record_failure());
        tokio::time::sleep(Duration::from_millis(30)).await;

        let q = queue();
        let mut t = ws_task(addr, q.clone());
        t.breaker = Some(breaker.clone());
        let handle = tokio::spawn(t.serve());
        tokio::time::timeout(Duration::from_secs(5), async {
            while !breaker.probing() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the session becomes the probe");

        // The drain deadline aborts the adapter task mid-probe.
        handle.abort();
        let _ = handle.await;
        assert!(
            !breaker.probing(),
            "an aborted probe must not keep the slot"
        );
        hold.abort();
    }

    #[tokio::test]
    async fn the_breaker_stops_many_sessions_from_each_rediscovering_an_outage() {
        let (addr, attempts) = spawn_bad_vendor(Behaviour::Reject401).await;
        let breaker = Arc::new(Breaker::new(
            3,
            Duration::from_millis(400),
            Duration::from_millis(400),
        ));
        let mut handles = Vec::new();
        let mut queues = Vec::new();
        for i in 0..8 {
            let q = queue();
            let mut t = ws_task(addr, q.clone());
            // Per-session backoff alone would allow an attempt every 20ms per session.
            t.backoff = backoff_of(20, 20, 1.0, i);
            t.breaker = Some(breaker.clone());
            queues.push(q);
            handles.push(tokio::spawn(t.serve()));
        }
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert!(breaker.is_open());
        let n = attempts.lock().unwrap().len();
        // Unbroken: 8 sessions * ~75 attempts. Broken: a few to trip it (sessions racing
        // past the gate can overshoot the threshold), then one probe per 400ms.
        assert!(
            n <= 20,
            "{n} attempts: the breaker did not hold sessions back"
        );
        for q in &queues {
            q.close();
        }
        for h in handles {
            let _ = h.await;
        }
    }

    #[tokio::test]
    async fn failed_initial_deepgram_open_does_not_start_results_sink() {
        let (addr, attempts) = spawn_bad_vendor(Behaviour::Reject401).await;
        let dir = tempfile::tempdir().unwrap();
        let budget = Arc::new(MemoryBudget::new(1024 * 1024));
        let results_cfg = crate::config::ResultsCfg {
            dir: Some(dir.path().to_string_lossy().into_owned()),
            ..Default::default()
        };
        let dg = DeepgramAdapter::new("k".into(), format!("ws://{addr}/v1/listen"), None, None)
            .with_results(
                &[results_cfg],
                &crate::config::ResultsDefaultsCfg::default(),
                &budget,
            )
            .unwrap();
        let q = queue();
        q.push(Bytes::from_static(b"aa")).unwrap();
        let mut t = task(AdapterInstance::Deepgram(dg), q.clone());
        t.meta = SessionMeta::from_text(r#"{"call_id":"refused-401","sample_rate":16000}"#);
        let handle = tokio::spawn(t.serve());

        tokio::time::timeout(Duration::from_secs(3), async {
            while attempts.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("at least one refused handshake attempt");
        q.close();

        let stats = tokio::time::timeout(Duration::from_secs(3), handle)
            .await
            .expect("task gives up after closed_retry_budget")
            .unwrap();
        assert_eq!(stats.dropped, 1);
        assert_eq!(
            std::fs::read_dir(dir.path()).unwrap().count(),
            0,
            "refused initial handshake must create neither .ndjson nor .part"
        );
    }

    #[tokio::test]
    async fn openai_open_starting_results_then_failing_session_update_closes_sink_on_abandon() {
        // Accept the WS handshake so `ResultsSink::start` runs, then immediately drop the
        // socket and listener so `session.update` (or the first write after TCP RST)
        // fails and `deliver()` abandons + calls `close()`.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (accepted_tx, accepted_rx) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            drop(listener);
            let Ok(ws) = tokio_tungstenite::accept_async(stream).await else {
                return;
            };
            drop(ws);
            let _ = accepted_tx.send(());
        });

        let dir = tempfile::tempdir().unwrap();
        let budget = Arc::new(MemoryBudget::new(1024 * 1024));
        let results_cfg = crate::config::ResultsCfg {
            dir: Some(dir.path().to_string_lossy().into_owned()),
            ..Default::default()
        };
        let openai =
            OpenAiRealtimeAdapter::new("k".into(), format!("ws://{addr}/v1/realtime"), None)
                .with_results(
                    &[results_cfg],
                    &crate::config::ResultsDefaultsCfg::default(),
                    &budget,
                )
                .unwrap();
        let q = queue();
        let mut t = task(AdapterInstance::OpenaiRealtime(openai), q.clone());
        t.meta = SessionMeta::from_text(r#"{"call_id":"oai-abandon","sample_rate":24000}"#);
        let handle = tokio::spawn(t.serve());

        tokio::time::timeout(Duration::from_secs(3), accepted_rx)
            .await
            .expect("WS upgrade completed")
            .unwrap();
        // Let TCP RST from the dropped server socket settle before sending audio.
        tokio::time::sleep(Duration::from_millis(50)).await;
        q.push(Bytes::from_static(&[0u8; 320])).unwrap();
        q.close();

        tokio::time::timeout(Duration::from_secs(3), handle)
            .await
            .expect("task completes after closed_retry_budget")
            .unwrap();

        let published = dir.path().join("oai-abandon.ndjson");
        assert!(
            published.exists(),
            "started results sink must still publish cleanly on abandon"
        );
        assert!(!dir.path().join("oai-abandon.ndjson.part").exists());
        let events: Vec<String> = std::fs::read_to_string(&published)
            .unwrap()
            .lines()
            .map(|l| {
                serde_json::from_str::<serde_json::Value>(l).unwrap()["event"]
                    .as_str()
                    .unwrap()
                    .to_string()
            })
            .collect();
        assert_eq!(events, ["session.start", "session.end"]);
    }

    #[derive(Default)]
    struct CounterMap(Mutex<std::collections::HashMap<String, u64>>);

    struct CounterCell(Arc<CounterMap>, String);

    impl metrics::CounterFn for CounterCell {
        fn increment(&self, value: u64) {
            *self.0 .0.lock().unwrap().entry(self.1.clone()).or_default() += value;
        }
        fn absolute(&self, _: u64) {}
    }

    /// Collects `demarc_frames_dropped_total` by its `reason` label, and
    /// `demarc_breaker_transitions_total` as `breaker_<state>`.
    struct CounterRecorder(Arc<CounterMap>);

    impl Recorder for CounterRecorder {
        fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> metrics::Counter {
            let reason = key
                .labels()
                .find(|l| l.key() == "reason")
                .map(|l| l.value().to_string());
            let state = key
                .labels()
                .find(|l| l.key() == "state")
                .map(|l| format!("breaker_{}", l.value()));
            match (key.name(), reason.or(state)) {
                ("demarc_frames_dropped_total" | "demarc_breaker_transitions_total", Some(r)) => {
                    metrics::Counter::from_arc(Arc::new(CounterCell(self.0.clone(), r)))
                }
                _ => metrics::Counter::noop(),
            }
        }
        fn register_gauge(&self, _: &Key, _: &Metadata<'_>) -> Gauge {
            Gauge::noop()
        }
        fn register_histogram(&self, _: &Key, _: &Metadata<'_>) -> metrics::Histogram {
            metrics::Histogram::noop()
        }
    }
}

/// A recorder that keeps counters, so tests can assert what the adapters counted.
#[cfg(test)]
pub(crate) mod testutil {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};

    use metrics::{Counter, CounterFn, Gauge, Histogram, Key, KeyName, Metadata, Recorder};
    use metrics::{SharedString, Unit};

    struct Cell(AtomicU64);

    impl CounterFn for Cell {
        fn increment(&self, value: u64) {
            self.0.fetch_add(value, Ordering::SeqCst);
        }
        fn absolute(&self, value: u64) {
            self.0.store(value, Ordering::SeqCst);
        }
    }

    /// Counters by `name{label=value,...}`; gauges and histograms are ignored.
    #[derive(Default)]
    pub struct Counters(Mutex<HashMap<String, Arc<Cell>>>);

    impl Counters {
        pub fn get(&self, name: &str, labels: &[(&str, &str)]) -> u64 {
            let key = Self::key(name, labels.iter().copied());
            self.0
                .lock()
                .unwrap()
                .get(&key)
                .map_or(0, |c| c.0.load(Ordering::SeqCst))
        }

        /// `demarc_frames_forwarded_total` for one adapter.
        pub fn forwarded(&self, adapter: &str) -> u64 {
            self.get("demarc_frames_forwarded_total", &[("adapter", adapter)])
        }

        /// `demarc_frames_dropped_total` for one adapter and reason.
        pub fn dropped(&self, adapter: &str, reason: &str) -> u64 {
            self.get(
                "demarc_frames_dropped_total",
                &[("adapter", adapter), ("reason", reason)],
            )
        }

        /// `demarc_frames_dropped_total` for one adapter, summed over every reason.
        pub fn dropped_any(&self, adapter: &str) -> u64 {
            let prefix = format!("demarc_frames_dropped_total{{adapter={adapter},");
            let cells = self.0.lock().unwrap();
            cells
                .iter()
                .filter(|(k, _)| k.starts_with(&prefix))
                .map(|(_, c)| c.0.load(Ordering::SeqCst))
                .sum()
        }

        fn key<'a>(name: &str, labels: impl Iterator<Item = (&'a str, &'a str)>) -> String {
            let mut labels: Vec<_> = labels.map(|(k, v)| format!("{k}={v}")).collect();
            labels.sort();
            format!("{name}{{{}}}", labels.join(","))
        }
    }

    impl Recorder for Counters {
        fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
            let k = Self::key(key.name(), key.labels().map(|l| (l.key(), l.value())));
            let cell = self
                .0
                .lock()
                .unwrap()
                .entry(k)
                .or_insert_with(|| Arc::new(Cell(AtomicU64::new(0))))
                .clone();
            Counter::from_arc(cell)
        }
        fn register_gauge(&self, _: &Key, _: &Metadata<'_>) -> Gauge {
            Gauge::noop()
        }
        fn register_histogram(&self, _: &Key, _: &Metadata<'_>) -> Histogram {
            Histogram::noop()
        }
    }

    /// Run `f` on a current-thread runtime with `counters` as the recorder, so every
    /// `counter!` the adapters emit on the way lands in it.
    pub fn with_counters<T>(counters: &Counters, f: impl std::future::Future<Output = T>) -> T {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        metrics::with_local_recorder(counters, || rt.block_on(f))
    }
}
