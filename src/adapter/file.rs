//! File adapter: one WAV (or raw PCM) file per session. The demo path, and the honest
//! pairing for `[buffer].overflow = "buffer"` — a recording should ride out a slow disk
//! on minutes of buffered audio, not lose frames to a 5 s `drop_oldest` window.
//!
//! A recording is written to `<name>.part` and renamed to `<name>` when the session
//! closes, so a file under its final name is always complete: anything watching the
//! directory (an uploader, a transcoder) can pick up final names without racing the
//! writer. Once published, a recording is never reopened or overwritten. While the call
//! is live the WAV header is rewritten every [`HEADER_FLUSH_INTERVAL`], so a hard crash
//! leaves a `.part` that decoders can read up to the last flush rather than a header that
//! claims zero samples.

use std::fs::File;
use std::io::{BufWriter, ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use bytes::Bytes;
use metrics::counter;

use super::{AdapterStats, Unreported};
use crate::config::FileFormat;
use crate::protocol::SessionMeta;

/// How much PCM `write` accumulates before handing it to the blocking pool. One
/// `spawn_blocking` per 20 ms frame would be ~100k tasks/s at 2,000 calls; at this size
/// it is at most about one per second per call (16 kHz stereo).
const WRITE_CHUNK_BYTES: usize = 64 * 1024;

/// The longest a live recording's WAV header (and the buffered bytes behind it) goes
/// without being rewritten. Every chunk write also flushes (a frame counts as forwarded
/// only once flushed), so this only fires when a chunk takes longer than this to fill:
/// 64 KiB is ~4 s at 8 kHz mono, so in practice a stream that pauses or trickles. A crash
/// loses at most this much audio plus whatever the OS had not yet written back. The value
/// is a trade-off chosen by reasoning, not a measurement. Header flushes are driven by
/// arriving frames, so a stalled stream does not flush until it resumes.
pub const HEADER_FLUSH_INTERVAL: Duration = Duration::from_secs(5);

/// Suffix of a recording that is still being written.
pub const PART_SUFFIX: &str = ".part";

pub struct FileAdapter {
    dir: String,
    format: FileFormat,
    filename_template: String,
    /// The open recording. `None` before `open()`, after `close()`, after a failed
    /// write, and while a blocking call has it.
    rec: Option<Recording>,
    /// The final path this session owns, whose `.part` it is writing. Set by the first
    /// open, kept across `discard()` so the next open appends, and cleared once
    /// `close()` has tried to publish it: after that nobody touches that name again.
    claimed_path: Option<PathBuf>,
    /// A blocking call is in flight and owns the recording. If the adapter is dropped
    /// now (its task aborted), that call's `Recording` publishes itself when the
    /// blocking pool drops it, so `Drop` here must leave the file alone.
    busy: bool,
    /// PCM accepted by `write` but not yet handed to the blocking pool. For WAV it also
    /// carries a trailing partial sample-frame over to the next write.
    pending: Vec<u8>,
    /// Sender frames in `pending`: accepted by `write`, not yet written to the file.
    pending_frames: u64,
    /// Frames in the chunk currently out on the blocking pool; non-zero only while a
    /// write is awaited, so `Drop` can count them if the task is aborted mid-write.
    writing_frames: u64,
    /// Frames whose bytes have been written and flushed, not yet reported through
    /// `take_delivered`. This is what `forwarded` means for this adapter.
    delivered: u64,
    /// Frames lost on a failed write, already counted in `demarc_frames_dropped_total`,
    /// not yet reported through `take_dropped`.
    lost: u64,
    /// Where `Drop` reports what it counts, for the session's `session.close` line.
    unreported: Arc<Unreported>,
    /// The smallest unit written to the file: one sample per channel (`2 * channels`
    /// bytes) for WAV, a single byte for raw passthrough.
    frame_bytes: usize,
    /// `fsync` the file (and its directory) when the recording is renamed into place.
    fsync: bool,
    header_flush_interval: Duration,
    last_header_flush: Instant,
    /// The session's call_id, for log lines; empty until the first `open`.
    call_id: String,
}

enum State {
    Wav(hound::WavWriter<BufWriter<File>>),
    Raw(BufWriter<File>),
}

/// An open (or finalized but unpublished) recording, plus what must happen to it if it
/// is dropped without being finished explicitly. Dropping it writes `tail`, finalizes
/// the header and, if `publish` is set, renames the `.part` into place. That makes the
/// recording safe wherever it is dropped: in `FileAdapter`'s `Drop`, or on the blocking
/// pool when a call that was carrying it outlives its aborted task. The normal paths
/// disarm `publish` and do these steps themselves so they can report errors.
struct Recording {
    state: Option<State>,
    tail: Vec<u8>,
    /// The final path to publish to on drop; `None` means leave the `.part` as it is.
    publish: Option<PathBuf>,
    fsync: bool,
    call_id: String,
}

impl Recording {
    fn write(&mut self, chunk: &[u8]) -> Result<()> {
        match self.state.as_mut() {
            Some(state) => write_chunk(state, chunk),
            None => bail!("recording already finalized"),
        }
    }

    fn flush(&mut self) -> Result<()> {
        match self.state.as_mut() {
            Some(State::Wav(writer)) => writer.flush().context("flushing WAV"),
            Some(State::Raw(writer)) => writer.flush().context("flushing raw PCM"),
            None => bail!("recording already finalized"),
        }
    }

    /// Write `tail` and finalize the header. A recording that fails to finalize is
    /// disarmed: it is never published under its final name, and stays a `.part`.
    fn finalize(&mut self) -> Result<()> {
        let Some(mut state) = self.state.take() else {
            return Ok(());
        };
        let tail = std::mem::take(&mut self.tail);
        let result = write_chunk(&mut state, &tail).and_then(|()| match state {
            // finalize() patches the WAV header's length fields; skipping it leaves a
            // file most decoders reject.
            State::Wav(writer) => writer.finalize().context("finalizing WAV"),
            State::Raw(mut writer) => writer.flush().context("closing raw PCM"),
        });
        if result.is_err() {
            self.publish = None;
        }
        result
    }
}

/// Its frames were counted when the adapter let go of it (see `FileAdapter`'s `Drop`),
/// so a failure here is logged, never counted again.
impl Drop for Recording {
    fn drop(&mut self) {
        if let Err(e) = self.finalize() {
            crate::warn_throttled!(
                "file",
                &e,
                "could not write buffered audio while dropping the file adapter; leaving it as .part",
                call_id = %self.call_id
            );
            return;
        }
        if let Some(path) = self.publish.take() {
            if let Err(e) = publish_if_present(&path, self.fsync, &self.call_id) {
                crate::warn_throttled!(
                    "file",
                    &e,
                    "could not publish the recording; leaving it as .part",
                    call_id = %self.call_id
                );
            }
        }
    }
}

impl FileAdapter {
    pub fn new(dir: String, format: FileFormat, filename_template: String) -> Self {
        Self {
            dir,
            format,
            filename_template,
            rec: None,
            claimed_path: None,
            busy: false,
            pending: Vec::new(),
            pending_frames: 0,
            writing_frames: 0,
            delivered: 0,
            lost: 0,
            unreported: Arc::default(),
            frame_bytes: 1,
            fsync: false,
            header_flush_interval: HEADER_FLUSH_INTERVAL,
            last_header_flush: Instant::now(),
            call_id: String::new(),
        }
    }

    /// `fsync` on close: the recording is durable before it appears under its final name.
    pub fn with_fsync(mut self, fsync: bool) -> Self {
        self.fsync = fsync;
        self
    }

    pub(super) fn report_to(&mut self, unreported: Arc<Unreported>) {
        self.unreported = unreported;
    }

    /// Frames written out since the last call.
    pub fn take_delivered(&mut self) -> u64 {
        std::mem::take(&mut self.delivered)
    }

    /// Frames lost (and counted) since the last call.
    pub fn take_dropped(&mut self) -> u64 {
        std::mem::take(&mut self.lost)
    }

    /// Count audio accepted into `pending` that will never be written.
    pub fn write_off(&mut self, reason: &'static str) {
        let frames = std::mem::take(&mut self.pending_frames);
        self.pending.clear();
        self.count_lost(frames, reason);
    }

    fn count_lost(&mut self, frames: u64, reason: &'static str) {
        if frames == 0 {
            return;
        }
        counter!("demarc_frames_dropped_total", "reason" => reason, "adapter" => "file")
            .increment(frames);
        self.lost += frames;
        tracing::warn!(call_id = %self.call_id, dropped = frames, reason, "file adapter lost buffered audio");
    }

    /// `{call_id}` always comes from the session; `{recording_id}` is optional and
    /// comes from the sender's first metadata frame (`meta.safe_recording_id()`) when
    /// the template asks for it, falling back to `{call_id}` if the sender didn't send
    /// a `recording_id`.
    pub fn path_for(&self, meta: &SessionMeta) -> PathBuf {
        PathBuf::from(&self.dir).join(render_filename(&self.filename_template, meta))
    }

    pub async fn open(&mut self, meta: &SessionMeta) -> Result<()> {
        let format = self.format;
        let spec = hound::WavSpec {
            channels: meta.channels.max(1),
            sample_rate: meta.sample_rate.max(1),
            bits_per_sample: 16,
            sample_format: hound::SampleFormat::Int,
        };
        // Set before the open, so a loss logged after a failed open still names the call.
        self.call_id.clone_from(&meta.call_id);
        let dir = PathBuf::from(&self.dir);
        let claimed = self.claimed_path.clone();
        let final_name = render_filename(&self.filename_template, meta);
        let (fsync, call_id) = (self.fsync, self.call_id.clone());
        self.busy = true;
        let rec = run_blocking(move || {
            let (state, path) = open_state(format, &dir, claimed, &final_name, spec)?;
            // Armed from the start: if this task is aborted before the recording is
            // handed back, dropping it on the blocking pool still publishes it.
            Ok(Recording {
                state: Some(state),
                tail: Vec::new(),
                publish: Some(path),
                fsync,
                call_id,
            })
        })
        .await;
        self.busy = false;
        let rec = rec?;

        self.frame_bytes = match format {
            FileFormat::Wav => 2 * usize::from(spec.channels),
            FileFormat::Raw => 1,
        };
        self.claimed_path = rec.publish.clone();
        self.rec = Some(rec);
        self.last_header_flush = Instant::now();
        Ok(())
    }

    /// Accepts the frame into memory; the file is only touched once a chunk's worth has
    /// built up. A full chunk is written out *before* this frame is accepted, so when that
    /// fails the frame is not half-taken: the error drops the writer (a WAV is finalized
    /// up to the last good write) and loses that chunk, then `adapter::run` does
    /// `discard()` / `open()`, which appends to the same `.part`, and retries this frame.
    pub async fn write(&mut self, frame: &Bytes) -> Result<()> {
        self.rec.as_ref().context("file adapter not open")?;
        if self.pending.len() >= WRITE_CHUNK_BYTES
            || self.last_header_flush.elapsed() >= self.header_flush_interval
        {
            self.write_pending().await?;
        }
        self.pending.extend_from_slice(frame);
        self.pending_frames += 1;
        Ok(())
    }

    pub async fn flush(&mut self) -> Result<()> {
        self.write_pending().await
    }

    /// Finalize the file and rename it from `.part` to its final name. Also publishes a
    /// `.part` left behind by an earlier `discard()`. Publishing is attempted once: on
    /// failure the recording stays a `.part` (and is logged at the next startup), and a
    /// second `close()` is a no-op.
    pub async fn close(&mut self) -> Result<()> {
        self.finish(true).await
    }

    /// Give up on the current writer after a failure: finalize what was written but keep
    /// the `.part` name, because `adapter::run` will `open()` again and append to it.
    pub async fn discard(&mut self) {
        if let Err(e) = self.finish(false).await {
            tracing::warn!(call_id = %self.call_id, error = %e, "finalizing the file after a failure");
        }
    }

    async fn finish(&mut self, publish: bool) -> Result<()> {
        let rec = self.rec.take();
        if rec.is_none() && (!publish || self.claimed_path.is_none()) {
            // Nothing to finalize or publish. Returning here, rather than going through the
            // pool, also keeps `busy` clear, so a `Drop` now still publishes the `.part`.
            return Ok(());
        }
        let tail = if rec.is_some() {
            self.take_whole_frames()
        } else {
            Vec::new()
        };
        if publish && !self.pending.is_empty() {
            tracing::warn!(
                call_id = %self.call_id,
                len = self.pending.len(),
                "dropping trailing bytes that don't make a whole sample frame"
            );
            self.pending.clear();
        }
        // On discard the partial sample-frame stays in `pending`: the next frame after
        // the reopen completes it, instead of every later sample being shifted by a byte.
        let final_path = if publish {
            self.claimed_path.take()
        } else {
            None
        };
        let (fsync, call_id) = (self.fsync, self.call_id.clone());
        let frames = std::mem::take(&mut self.pending_frames);
        self.writing_frames = frames;
        self.busy = true;
        // The outer `Result` is the tail write and finalize, which decides how `frames` are
        // counted; the inner one is the publish, which happens after they are in the file.
        let returned = run_blocking(move || {
            let Some(mut rec) = rec else {
                // Nothing open: publish the `.part` an earlier discard() left.
                let published = match final_path {
                    Some(path) => publish_if_present(&path, fsync, &call_id),
                    None => Ok(()),
                };
                return Ok((None, published));
            };
            rec.tail = tail;
            rec.finalize()?;
            match final_path {
                Some(path) => {
                    rec.publish = None;
                    Ok((None, publish_if_present(&path, fsync, &call_id)))
                }
                // Hand the finalized recording back still armed: if this task was
                // aborted meanwhile, the blocking pool drops it and it publishes itself.
                None => Ok((Some(rec), Ok(()))),
            }
        })
        .await;
        self.busy = false;
        self.writing_frames = 0;
        let (rec, published) = match returned {
            Ok(r) => {
                self.delivered += frames;
                r
            }
            Err(e) => {
                self.count_lost(frames, "write_error");
                return Err(e);
            }
        };
        if let Some(mut rec) = rec {
            rec.publish.take(); // received: the `.part` waits for the next open()
        }
        published
    }

    /// Hand the whole sample-frames in `pending`, and a flush (which for WAV also
    /// rewrites the header), to the blocking pool. The recording travels with the chunk
    /// and comes back afterwards; any remainder stays in `pending` for the next call. A
    /// no-op if the adapter isn't open. On failure the recording is dropped without being
    /// published, and `adapter::run` reopens it.
    async fn write_pending(&mut self) -> Result<()> {
        let Some(mut rec) = self.rec.take() else {
            return Ok(());
        };
        let chunk = self.take_whole_frames();
        let frames = std::mem::take(&mut self.pending_frames);
        self.writing_frames = frames;
        self.busy = true;
        // Always flushed: a frame counts as forwarded only once it is past our own
        // buffers, so a later failure can't take frames that were already counted.
        let rec = run_blocking(move || match rec.write(&chunk).and_then(|()| rec.flush()) {
            Ok(()) => Ok(rec),
            Err(e) => {
                rec.publish.take(); // disarmed: a failed recording is not published
                Err(e)
            }
        })
        .await;
        self.busy = false;
        self.writing_frames = 0;
        match rec {
            Ok(rec) => {
                self.delivered += frames;
                self.rec = Some(rec);
                self.last_header_flush = Instant::now();
                Ok(())
            }
            Err(e) => {
                // The writer is gone with the chunk. A trailing partial sample-frame
                // stays in `pending` and goes out after the reopen.
                self.count_lost(frames, "write_error");
                Err(e)
            }
        }
    }

    /// Remove and return the longest prefix of `pending` made of whole sample-frames.
    fn take_whole_frames(&mut self) -> Vec<u8> {
        let whole = self.pending.len() - self.pending.len() % self.frame_bytes;
        let rest = self.pending.split_off(whole);
        std::mem::replace(&mut self.pending, rest)
    }
}

/// An adapter dropped without `close()` (its task aborted at the drain deadline, a
/// panic, or the runtime shutting down) must not lose audio it already accepted, and
/// should still publish what it has. The finishing work (write up to one chunk plus a
/// frame, finalize the header, rename, optionally `fsync`) goes to the blocking pool
/// rather than running here: the usual reason for an abort is a disk too slow to drain
/// within the deadline, which is exactly when blocking a runtime worker would stall
/// every other session on it. If the pool is already shutting down, tokio drops the
/// closure without running it, and dropping the `Recording` does the work right there;
/// outside a runtime it runs inline. Either way it happens exactly once.
///
/// Counting, by contrast, is finished here, synchronously, so the session's
/// `session.close` line (read right after the aborted task is reaped) agrees with the
/// metrics exactly, and nothing on the blocking pool ever touches a counter. Every
/// successful write is flushed, so frames already in the file are in `delivered` and are
/// reported as forwarded below. What is left is audio whose write has not finished when
/// the adapter goes: a chunk a blocking call is still writing, and `pending`, which goes
/// to the pool with the recording. Whether those land is not known yet, so they are
/// counted as dropped with `reason="drain_deadline"`, never as forwarded, even though the
/// pool usually writes them into the published file. The cost is an undercount of
/// `forwarded` by at most one chunk plus one sender message per dropped adapter; the
/// alternative, waiting for the pool before logging, would stretch the drain.
impl Drop for FileAdapter {
    fn drop(&mut self) {
        let mut unsettled = std::mem::take(&mut self.writing_frames);
        let rec = if self.busy {
            // The in-flight blocking call holds an armed Recording and publishes it.
            None
        } else {
            match self.rec.take() {
                Some(mut rec) => {
                    rec.tail = self.take_whole_frames();
                    unsettled += std::mem::take(&mut self.pending_frames);
                    Some(rec)
                }
                // Between a discard() and the next open(): publish the finalized `.part`.
                None => self.claimed_path.take().map(|path| Recording {
                    state: None,
                    tail: Vec::new(),
                    publish: Some(path),
                    fsync: self.fsync,
                    call_id: self.call_id.clone(),
                }),
            }
        };
        if unsettled > 0 {
            counter!("demarc_frames_dropped_total", "reason" => "drain_deadline", "adapter" => "file")
                .increment(unsettled);
            self.lost += unsettled;
            tracing::warn!(call_id = %self.call_id, dropped = unsettled, reason = "drain_deadline", "file adapter dropped mid-write; counted as dropped because the write had not finished (the blocking pool still finishes and publishes the recording)");
        }
        // No writer took it (open never succeeded, or a failed write dropped it): whatever
        // `pending` still holds can't be written.
        self.write_off("downstream_down");
        if let Some(rec) = rec {
            match tokio::runtime::Handle::try_current() {
                Ok(rt) => {
                    rt.spawn_blocking(move || drop(rec));
                }
                Err(_) => drop(rec),
            }
        }
        // Nobody calls `take_delivered`/`take_dropped` now, so count what they would
        // have returned here, and hand it to the session for its `session.close` line.
        let forwarded = std::mem::take(&mut self.delivered);
        if forwarded > 0 {
            counter!("demarc_frames_forwarded_total", "adapter" => "file").increment(forwarded);
        }
        self.unreported.add(AdapterStats {
            forwarded,
            dropped: std::mem::take(&mut self.lost),
            ..AdapterStats::default()
        });
    }
}

/// Run blocking file I/O on the blocking pool, off the async worker threads — a slow
/// disk or NFS mount must not stall every session sharing a worker.
async fn run_blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .context("file I/O task failed")?
}

fn write_chunk(state: &mut State, chunk: &[u8]) -> Result<()> {
    match state {
        State::Wav(writer) => {
            let mut samples = writer.get_i16_writer((chunk.len() / 2) as u32);
            for pair in chunk.chunks_exact(2) {
                samples.write_sample(i16::from_le_bytes([pair[0], pair[1]]));
            }
            samples.flush().context("writing WAV samples")?;
        }
        State::Raw(writer) => writer.write_all(chunk).context("writing raw PCM")?,
    }
    Ok(())
}

/// Render a filename template for a session into a single safe filename component.
///
/// `{call_id}` always comes from the session (`meta.safe_call_id()`); `{recording_id}` is
/// optional and comes from the sender's first metadata frame (`meta.safe_recording_id()`)
/// when the template asks for it, falling back to `{call_id}` if the sender didn't send
/// a `recording_id`.
///
/// Path separators (`/`, `\`), NUL bytes, and leading dots are neutralized so neither
/// metadata nor a template can escape the output directory. If nothing remains, falls
/// back to `meta.safe_call_id()`.
pub(crate) fn render_filename(template: &str, meta: &SessionMeta) -> String {
    let mut name = template.replace("{call_id}", meta.safe_call_id());
    if name.contains("{recording_id}") {
        let recording_id = meta
            .safe_recording_id()
            .unwrap_or_else(|| meta.safe_call_id());
        name = name.replace("{recording_id}", recording_id);
    }
    let sanitized: String = name
        .chars()
        .map(|c| {
            if matches!(c, '/' | '\\' | '\0') {
                '_'
            } else {
                c
            }
        })
        .collect();
    let trimmed = sanitized.trim_start_matches('.');
    if trimmed.is_empty() {
        meta.safe_call_id().to_owned()
    } else {
        trimmed.to_owned()
    }
}

/// Atomically claim a `<final_name>.part` file in `dir` that nobody else holds.
///
/// Checks that `dir` exists (demarc does not create output directories itself — a missing
/// directory surfaces as a clear error instead of masquerading as a claim failure). Tries
/// `dir/<final_name>.part` first via `O_EXCL` (`create_new(true)`), treating an existing
/// final file as taken too, and falls back to a random UUID-suffixed candidate on
/// `AlreadyExists`. Any other I/O error (permissions, disk full, ...) is returned
/// directly without masking it.
///
/// Returns `(part_path, final_path, file)`.
pub(crate) fn claim_part(dir: &Path, final_name: &str) -> Result<(PathBuf, PathBuf, File)> {
    // demarc no longer creates `dir` itself — surface a clear error instead of letting a
    // missing directory masquerade as "couldn't claim a path".
    if !dir_exists(dir) {
        bail!(
            "output dir {} does not exist — create it before starting demarc",
            dir.display()
        );
    }
    let base = dir.join(final_name);
    let (file, final_path) = claim_unique_path(&base)?;
    let part = part_path(&final_path);
    Ok((part, final_path, file))
}

/// The first open claims a fresh path (as `<path>.part`) and builds the writer from that
/// very handle; a later open (after a write failure) appends to the `.part` already
/// claimed.
fn open_state(
    format: FileFormat,
    dir: &Path,
    claimed: Option<PathBuf>,
    final_name: &str,
    spec: hound::WavSpec,
) -> Result<(State, PathBuf)> {
    if let Some(path) = claimed {
        return Ok((reopen(format, &path)?, path));
    }
    let (_part, path, file) = claim_part(dir, final_name)?;
    let state = match format {
        FileFormat::Wav => State::Wav(
            hound::WavWriter::new(BufWriter::new(file), spec)
                .with_context(|| format!("writing WAV header to {}", path.display()))?,
        ),
        FileFormat::Raw => State::Raw(BufWriter::new(file)),
    };
    Ok((state, path))
}

/// `<final>.part`
pub fn part_path(final_path: &Path) -> PathBuf {
    let mut s = final_path.as_os_str().to_owned();
    s.push(PART_SUFFIX);
    PathBuf::from(s)
}

/// Move `part` to `final_path` without ever replacing a file that is already there. If
/// something else created `final_path` while the file was being written, it is published
/// under a UUID-suffixed name instead. Optionally `fsync`s the file before and its
/// parent directory after, so the new name can't outlive the data it points at. Returns
/// the published path.
pub(crate) fn publish_part(
    part: &Path,
    final_path: &Path,
    fsync: bool,
    call_id: &str,
) -> Result<PathBuf> {
    if fsync {
        File::open(part)
            .and_then(|f| f.sync_all())
            .with_context(|| format!("fsync {}", part.display()))?;
    }
    let published = match rename_no_clobber(part, final_path) {
        Ok(()) => final_path.to_path_buf(),
        Err(e) if e.kind() == ErrorKind::AlreadyExists => {
            let fallback = disambiguate(final_path, &uuid::Uuid::new_v4());
            tracing::warn!(call_id, taken = %final_path.display(), path = %fallback.display(), "final name was created by someone else while recording; publishing under a suffixed name");
            rename_no_clobber(part, &fallback).with_context(|| {
                format!("renaming {} to {}", part.display(), fallback.display())
            })?;
            fallback
        }
        Err(e) => {
            return Err(e).with_context(|| {
                format!("renaming {} to {}", part.display(), final_path.display())
            })
        }
    };
    if fsync {
        fsync_dir(&published)?;
    }
    Ok(published)
}

/// `fsync` the parent directory of `path`, so a link/unlink directory entry is durable.
fn fsync_dir(path: &Path) -> Result<()> {
    if let Some(dir) = path.parent() {
        let dir = if dir.as_os_str().is_empty() {
            Path::new(".")
        } else {
            dir
        };
        File::open(dir)
            .and_then(|d| d.sync_all())
            .with_context(|| format!("fsync {}", dir.display()))?;
    }
    Ok(())
}

/// Publish `<final_path>.part` if it exists (a no-op if there is no `.part`).
fn publish_if_present(final_path: &Path, fsync: bool, call_id: &str) -> Result<()> {
    let part = part_path(final_path);
    if !part.exists() {
        return Ok(());
    }
    publish_part(&part, final_path, fsync, call_id).map(|_| ())
}

/// A rename that fails with `AlreadyExists` instead of replacing `to`. `link(2)` refuses
/// an existing target atomically on any POSIX filesystem with hard links (ext4, xfs,
/// btrfs, NFS), and needs no `unsafe` or platform-specific `renameat2`. The cost: for a
/// moment both names exist, and a crash in that moment leaves a `.part` beside its
/// published copy (the startup sweep says so). On a filesystem without hard links this
/// falls back to check-then-rename, which can still lose a race with another writer.
fn rename_no_clobber(from: &Path, to: &Path) -> std::io::Result<()> {
    match std::fs::hard_link(from, to) {
        Ok(()) => std::fs::remove_file(from),
        Err(e) if e.kind() == ErrorKind::AlreadyExists => Err(e),
        Err(e) if e.kind() == ErrorKind::NotFound => Err(e),
        Err(_) => {
            if to.exists() {
                return Err(ErrorKind::AlreadyExists.into());
            }
            std::fs::rename(from, to)
        }
    }
}

/// Log every `*.part` file in `dir`, at startup (used for both `[adapter] type = "file"`
/// and `[adapter.results]` output directories). These are files that were never closed: a
/// previous run crashed or was killed, or another demarc writing into the same directory
/// has them open right now. They are deliberately left alone, not renamed or deleted:
/// renaming a live file would publish a half-written output, and deleting one destroys
/// data. An operator can decide (a WAV `.part` is readable up to its last header flush,
/// and an NDJSON `.part` holds complete lines written before the crash). A missing or
/// unreadable `dir` is skipped here; it is reported when the first call tries to open a
/// file. Returns how many were found.
pub fn sweep_orphans(dir: &str) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    let mut found = 0;
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.to_str().and_then(|p| p.strip_suffix(PART_SUFFIX)) else {
            continue;
        };
        found += 1;
        let bytes = entry.metadata().map(|m| m.len()).unwrap_or(0);
        if Path::new(name).exists() {
            tracing::warn!(path = %path.display(), bytes, "found a .part whose final name also exists (interrupted while publishing?); leaving both as is");
        } else {
            tracing::warn!(path = %path.display(), bytes, "found an unfinished recording (an earlier run, or another instance still writing); leaving it as is");
        }
    }
    found
}

/// Reopen this session's own `.part` for append after a `discard()`. A published
/// recording is never reopened: something may already have picked it up.
fn reopen(format: FileFormat, final_path: &Path) -> Result<State> {
    let part = part_path(final_path);
    let path = part.as_path();
    Ok(match format {
        FileFormat::Wav => State::Wav(
            hound::WavWriter::append(path)
                .with_context(|| format!("reopening {} for append", path.display()))?,
        ),
        FileFormat::Raw => State::Raw(BufWriter::new(
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .with_context(|| format!("reopening {} for append", path.display()))?,
        )),
    })
}

fn dir_exists(dir: &Path) -> bool {
    std::fs::metadata(dir).map(|m| m.is_dir()).unwrap_or(false)
}

/// Atomically claim a filesystem path nobody else currently holds: try `base` first,
/// then a random UUID-suffixed candidate, and return the open handle with its path.
/// `create_new` is `O_EXCL`, so each check-then-claim is atomic — there is no window
/// where two sessions racing on the same call_id both "win" the same filename. A UUID
/// (over a predictable counter) also means one session can't guess or squat the name
/// another collision will fall back to. Only `AlreadyExists` moves on to the next
/// candidate; any other error (permissions, disk full, ...) is reported as itself.
fn claim_unique_path(base: &Path) -> Result<(File, PathBuf)> {
    match try_claim(base) {
        Ok(file) => return Ok((file, base.to_path_buf())),
        Err(e) if e.kind() == ErrorKind::AlreadyExists => {}
        Err(e) => return Err(e).with_context(|| format!("creating {}", base.display())),
    }

    let candidate = disambiguate(base, &uuid::Uuid::new_v4());
    match try_claim(&candidate) {
        Ok(file) => Ok((file, candidate)),
        Err(e) => Err(e).with_context(|| {
            format!(
                "creating {} (fallback: {} is taken)",
                candidate.display(),
                base.display()
            )
        }),
    }
}

/// Claims `<path>.part`; a `path` that already exists as a finished recording counts as
/// taken too. That second check is only a fast path: `publish_part` never replaces a
/// final name, so a file that appears there later is not clobbered either.
fn try_claim(path: &Path) -> std::io::Result<File> {
    if path.exists() {
        return Err(ErrorKind::AlreadyExists.into());
    }
    let part = part_path(path);
    let file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&part)?;
    if path.exists() {
        let _ = std::fs::remove_file(&part);
        return Err(ErrorKind::AlreadyExists.into());
    }
    Ok(file)
}

/// `dir/name.ext` -> `dir/name-<uuid>.ext`; a name with no extension gets the suffix
/// appended directly.
fn disambiguate(base: &Path, suffix: &uuid::Uuid) -> PathBuf {
    let stem = base.file_stem().and_then(|s| s.to_str()).unwrap_or("file");
    let dir = base.parent().unwrap_or_else(|| Path::new("."));
    match base.extension().and_then(|e| e.to_str()) {
        Some(ext) => dir.join(format!("{stem}-{suffix}.{ext}")),
        None => dir.join(format!("{stem}-{suffix}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn meta(call_id: &str) -> SessionMeta {
        SessionMeta::from_text(
            &json!({"call_id": call_id, "sample_rate": 8000, "channels": 1}).to_string(),
        )
    }

    #[tokio::test]
    async fn writes_a_valid_wav_with_the_exact_samples() {
        let dir = tempfile::tempdir().unwrap();
        let mut a = FileAdapter::new(
            dir.path().to_str().unwrap().into(),
            FileFormat::Wav,
            "{call_id}.wav".into(),
        );
        let m = meta("wav-test");
        a.open(&m).await.unwrap();

        let samples: Vec<i16> = (0..320).map(|n| (n * 7) as i16).collect();
        let bytes: Vec<u8> = samples.iter().flat_map(|s| s.to_le_bytes()).collect();
        a.write(&Bytes::from(bytes[..320].to_vec())).await.unwrap();
        a.write(&Bytes::from(bytes[320..].to_vec())).await.unwrap();
        a.close().await.unwrap();

        let mut reader = hound::WavReader::open(dir.path().join("wav-test.wav")).unwrap();
        assert_eq!(reader.spec().sample_rate, 8000);
        assert_eq!(reader.spec().channels, 1);
        let read: Vec<i16> = reader.samples::<i16>().map(Result::unwrap).collect();
        assert_eq!(read, samples);
    }

    #[tokio::test]
    async fn raw_format_is_byte_identical() {
        let dir = tempfile::tempdir().unwrap();
        let mut a = FileAdapter::new(
            dir.path().to_str().unwrap().into(),
            FileFormat::Raw,
            "{call_id}.pcm".into(),
        );
        let m = meta("raw-test");
        a.open(&m).await.unwrap();
        a.write(&Bytes::from_static(b"\x01\x02\x03\x04"))
            .await
            .unwrap();
        a.close().await.unwrap();
        let data = std::fs::read(dir.path().join("raw-test.pcm")).unwrap();
        assert_eq!(data, b"\x01\x02\x03\x04");
    }

    #[tokio::test]
    async fn stereo_streams_are_written_correctly_interleaved() {
        let dir = tempfile::tempdir().unwrap();
        let mut a = FileAdapter::new(
            dir.path().to_str().unwrap().into(),
            FileFormat::Wav,
            "{call_id}.wav".into(),
        );
        let m = SessionMeta::from_text(
            &json!({"call_id": "stereo-test", "sample_rate": 8000, "channels": 2}).to_string(),
        );
        a.open(&m).await.unwrap();

        // 100 interleaved (L, R) sample-frames: L = n, R = -n.
        let samples: Vec<i16> = (0..100i16).flat_map(|n| [n, -n]).collect();
        let bytes: Vec<u8> = samples.iter().flat_map(|s| s.to_le_bytes()).collect();
        a.write(&Bytes::from(bytes)).await.unwrap();
        a.close().await.unwrap();

        let mut reader = hound::WavReader::open(dir.path().join("stereo-test.wav")).unwrap();
        assert_eq!(
            reader.spec().channels,
            2,
            "channel count must come from session metadata"
        );
        let read: Vec<i16> = reader.samples::<i16>().map(Result::unwrap).collect();
        assert_eq!(read, samples, "L/R interleaving must survive the write");
    }

    fn stereo_meta(call_id: &str) -> SessionMeta {
        SessionMeta::from_text(
            &json!({"call_id": call_id, "sample_rate": 8000, "channels": 2}).to_string(),
        )
    }

    fn to_bytes(samples: &[i16]) -> Vec<u8> {
        samples.iter().flat_map(|s| s.to_le_bytes()).collect()
    }

    fn read_wav(path: PathBuf) -> Vec<i16> {
        let mut reader = hound::WavReader::open(path).unwrap();
        reader.samples::<i16>().map(Result::unwrap).collect()
    }

    #[tokio::test]
    async fn stereo_split_at_odd_byte_boundaries_round_trips_exactly() {
        let dir = tempfile::tempdir().unwrap();
        let mut a = FileAdapter::new(
            dir.path().to_str().unwrap().into(),
            FileFormat::Wav,
            "{call_id}.wav".into(),
        );
        a.open(&stereo_meta("split")).await.unwrap();

        let samples: Vec<i16> = (0..1001i16).flat_map(|n| [n, -n]).collect();
        let bytes = to_bytes(&samples);
        // Frames of 1, 3, 5, 7 bytes: odd lengths, and cuts mid-sample and mid-channel-frame.
        let mut rest = &bytes[..];
        for len in [1usize, 3, 5, 7].iter().cycle() {
            let (frame, tail) = rest.split_at((*len).min(rest.len()));
            a.write(&Bytes::copy_from_slice(frame)).await.unwrap();
            rest = tail;
            if rest.is_empty() {
                break;
            }
        }
        a.close().await.unwrap();

        assert_eq!(read_wav(dir.path().join("split.wav")), samples);
    }

    #[tokio::test]
    async fn a_trailing_partial_channel_frame_is_dropped_at_close_without_corrupting_the_wav() {
        let dir = tempfile::tempdir().unwrap();
        let mut a = FileAdapter::new(
            dir.path().to_str().unwrap().into(),
            FileFormat::Wav,
            "{call_id}.wav".into(),
        );
        a.open(&stereo_meta("partial")).await.unwrap();

        // Two whole (L, R) frames plus one stray sample and one stray byte.
        let mut bytes = to_bytes(&[1, -1, 2, -2, 3]);
        bytes.push(0xff);
        a.write(&Bytes::from(bytes)).await.unwrap();
        a.close().await.unwrap();

        assert_eq!(read_wav(dir.path().join("partial.wav")), [1, -1, 2, -2]);
    }

    #[tokio::test]
    async fn recordings_larger_than_one_chunk_are_complete() {
        let dir = tempfile::tempdir().unwrap();
        let mut a = FileAdapter::new(
            dir.path().to_str().unwrap().into(),
            FileFormat::Wav,
            "{call_id}.wav".into(),
        );
        a.open(&stereo_meta("big")).await.unwrap();

        // ~320 KiB in 20 ms stereo frames (1,280 bytes at 16 kHz): several chunks' worth.
        let samples: Vec<i16> = (0..163_840).map(|n| (n % 30_011) as i16).collect();
        let bytes = to_bytes(&samples);
        assert!(bytes.len() > 4 * WRITE_CHUNK_BYTES);
        for frame in bytes.chunks(1280) {
            a.write(&Bytes::copy_from_slice(frame)).await.unwrap();
        }
        a.close().await.unwrap();

        assert_eq!(read_wav(dir.path().join("big.wav")), samples);
    }

    #[tokio::test]
    async fn flush_writes_out_what_has_been_accepted_so_far() {
        let dir = tempfile::tempdir().unwrap();
        let mut a = FileAdapter::new(
            dir.path().to_str().unwrap().into(),
            FileFormat::Raw,
            "{call_id}.pcm".into(),
        );
        a.open(&meta("flushed")).await.unwrap();
        a.write(&Bytes::from_static(b"abc")).await.unwrap();
        // Accepted, but small enough to still be in memory.
        assert_eq!(
            std::fs::read(dir.path().join("flushed.pcm.part")).unwrap(),
            b""
        );
        a.flush().await.unwrap();
        assert_eq!(
            std::fs::read(dir.path().join("flushed.pcm.part")).unwrap(),
            b"abc"
        );
        a.write(&Bytes::from_static(b"def")).await.unwrap();
        a.close().await.unwrap();
        assert_eq!(
            std::fs::read(dir.path().join("flushed.pcm")).unwrap(),
            b"abcdef"
        );
    }

    #[tokio::test]
    async fn dropping_the_adapter_mid_recording_leaves_a_readable_wav() {
        let dir = tempfile::tempdir().unwrap();
        let mut a = FileAdapter::new(
            dir.path().to_str().unwrap().into(),
            FileFormat::Wav,
            "{call_id}.wav".into(),
        );
        a.open(&meta("aborted")).await.unwrap();
        let samples: Vec<i16> = (0..60_000).map(|n| (n % 1000) as i16).collect();
        for frame in to_bytes(&samples).chunks(320) {
            a.write(&Bytes::copy_from_slice(frame)).await.unwrap();
        }
        // The adapter task being aborted drops it without close(): everything accepted
        // must still reach the file, with a finalized header.
        assert!(
            !a.pending.is_empty() && a.pending.len() < WRITE_CHUNK_BYTES + 320,
            "test should leave audio buffered in memory"
        );
        drop(a);

        // The finishing work runs on the blocking pool; the final name appears only
        // once the header is finalized.
        let published = dir.path().join("aborted.wav");
        wait_for(&published).await;
        assert_eq!(read_wav(published), samples);
        assert!(!part_of(&dir, "aborted.wav").exists());
    }

    /// Polls for `path` on a generous deadline, for work handed to the blocking pool.
    async fn wait_for(path: &Path) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !path.exists() {
            assert!(
                Instant::now() < deadline,
                "{} never appeared",
                path.display()
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn writing_before_open_is_an_error() {
        let mut a = FileAdapter::new("/nonexistent".into(), FileFormat::Wav, "x.wav".into());
        let err = a.write(&Bytes::from_static(b"ab")).await.unwrap_err();
        assert!(err.to_string().contains("not open"), "{err}");
    }

    /// A chunk that fails to write must surface from `write()` (so `adapter::run`'s
    /// discard / open / retry kicks in), and the retry path must carry on appending.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_failed_chunk_write_surfaces_and_the_reopen_path_carries_on() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("failing.pcm");

        let mut a = FileAdapter::new(
            dir.path().to_str().unwrap().into(),
            FileFormat::Raw,
            "failing.pcm".into(),
        );
        // A writer whose every write fails with ENOSPC, standing in for a full disk.
        let full = std::fs::OpenOptions::new()
            .write(true)
            .open("/dev/full")
            .unwrap();
        a.rec = Some(Recording {
            state: Some(State::Raw(BufWriter::new(full))),
            tail: Vec::new(),
            publish: Some(path.clone()),
            fsync: false,
            call_id: "failing".into(),
        });
        a.claimed_path = Some(path.clone());

        let frame = Bytes::from(vec![7u8; 40_000]);
        a.write(&frame).await.unwrap();
        a.write(&frame).await.unwrap(); // pending now exceeds a chunk
        let err = a.write(&frame).await.unwrap_err();
        assert!(format!("{err:#}").contains("writing raw PCM"), "{err:#}");

        // The failed recording is not published.
        assert!(!path.exists());

        // What adapter::run does next: discard, reopen, retry the same frame.
        a.discard().await;
        a.open(&meta("failing")).await.unwrap();
        a.write(&frame).await.unwrap();
        a.close().await.unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), frame.as_ref());
        assert!(!part_path(&path).exists());
    }

    fn failing_recording(path: &Path) -> Recording {
        // A writer whose every write fails with ENOSPC, standing in for a full disk.
        let full = std::fs::OpenOptions::new()
            .write(true)
            .open("/dev/full")
            .unwrap();
        Recording {
            state: Some(State::Raw(BufWriter::new(full))),
            tail: Vec::new(),
            publish: Some(path.to_path_buf()),
            fsync: false,
            call_id: "failing".into(),
        }
    }

    /// Frames count as forwarded once their bytes are written, not when `write` takes
    /// them into memory; a chunk that then fails to write is counted as dropped. Together
    /// they never exceed what was accepted.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_failed_chunk_write_is_counted_as_dropped_and_never_as_forwarded() {
        use crate::adapter::testutil::{with_counters, Counters};

        let counters = Counters::default();
        with_counters(&counters, async {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("lost.pcm");
            let mut a = FileAdapter::new(
                dir.path().to_str().unwrap().into(),
                FileFormat::Raw,
                "lost.pcm".into(),
            );
            a.rec = Some(failing_recording(&path));
            a.claimed_path = Some(path.clone());

            let frame = Bytes::from(vec![7u8; 40_000]);
            a.write(&frame).await.unwrap();
            a.write(&frame).await.unwrap();
            assert_eq!(
                a.take_delivered(),
                0,
                "accepted into memory is not forwarded"
            );

            a.write(&frame).await.unwrap_err(); // the two buffered frames fail to write
            assert_eq!(a.take_delivered(), 0);
            assert_eq!(a.take_dropped(), 2);
            assert_eq!(counters.dropped("file", "write_error"), 2);

            // The retry of the third frame lands after the reopen.
            a.discard().await;
            a.open(&meta("lost")).await.unwrap();
            a.write(&frame).await.unwrap();
            a.close().await.unwrap();
            assert_eq!(a.take_delivered(), 1);
            assert_eq!(a.take_dropped(), 0);
            assert_eq!(std::fs::read(&path).unwrap(), frame.as_ref());
        });
    }

    #[tokio::test]
    async fn frames_are_forwarded_once_flushed_to_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let mut a = FileAdapter::new(
            dir.path().to_str().unwrap().into(),
            FileFormat::Raw,
            "{call_id}.pcm".into(),
        );
        a.open(&meta("fwd")).await.unwrap();
        for _ in 0..3 {
            a.write(&Bytes::from_static(b"abcd")).await.unwrap();
        }
        assert_eq!(a.take_delivered(), 0);
        a.flush().await.unwrap();
        assert_eq!(a.take_delivered(), 3);
        a.write(&Bytes::from_static(b"abcd")).await.unwrap();
        a.close().await.unwrap();
        assert_eq!(a.take_delivered(), 1);
    }

    /// An adapter dropped without `close()` counts everything at once: flushed frames as
    /// forwarded, and audio whose write it hands to the blocking pool as `drain_deadline`,
    /// whether that write then succeeds or fails. Nothing is counted later on the pool.
    #[cfg(target_os = "linux")]
    #[test]
    fn dropping_the_adapter_counts_flushed_frames_as_forwarded_and_unwritten_ones_as_drain_deadline(
    ) {
        use crate::adapter::testutil::{with_counters, Counters};

        let counters = Counters::default();
        with_counters(&counters, async {
            let dir = tempfile::tempdir().unwrap();
            let mut a = FileAdapter::new(
                dir.path().to_str().unwrap().into(),
                FileFormat::Raw,
                "x.pcm".into(),
            );
            let mut rec = failing_recording(&dir.path().join("x.pcm"));
            rec.publish = None;
            a.rec = Some(rec);
            for _ in 0..5 {
                a.write(&Bytes::from_static(b"abcd")).await.unwrap();
            }
            drop(a);
            assert_eq!(counters.dropped("file", "drain_deadline"), 5);
            assert_eq!(counters.forwarded("file"), 0);

            let mut b = FileAdapter::new(
                dir.path().to_str().unwrap().into(),
                FileFormat::Raw,
                "{call_id}.pcm".into(),
            );
            b.open(&meta("ok")).await.unwrap();
            for _ in 0..4 {
                b.write(&Bytes::from_static(b"abcd")).await.unwrap();
            }
            b.flush().await.unwrap();
            for _ in 0..2 {
                b.write(&Bytes::from_static(b"efgh")).await.unwrap();
            }
            drop(b);
            assert_eq!(counters.forwarded("file"), 4);
            assert_eq!(counters.dropped("file", "drain_deadline"), 5 + 2);
            assert_eq!(counters.dropped_any("file"), 5 + 2);

            // The pool still writes and publishes the recording, all of it.
            let published = dir.path().join("ok.pcm");
            wait_for(&published).await;
            assert_eq!(
                std::fs::read(&published).unwrap(),
                b"abcdabcdabcdabcdefghefgh"
            );
        });
    }

    #[tokio::test]
    async fn sender_supplied_recording_id_is_used_when_the_template_asks_for_it() {
        let dir = tempfile::tempdir().unwrap();
        let a = FileAdapter::new(
            dir.path().to_str().unwrap().into(),
            FileFormat::Wav,
            "{recording_id}.wav".into(),
        );
        let with_id = SessionMeta::from_text(
            &json!({"call_id": "c1", "recording_id": "custom-name"}).to_string(),
        );
        assert_eq!(a.path_for(&with_id), dir.path().join("custom-name.wav"));

        // No recording_id from the sender: falls back to call_id.
        let without_id = meta("c1");
        assert_eq!(a.path_for(&without_id), dir.path().join("c1.wav"));

        // A hostile recording_id is sanitized the same way call_id is.
        let hostile = SessionMeta::from_text(
            &json!({"call_id": "c1", "recording_id": "../../evil"}).to_string(),
        );
        let path = a.path_for(&hostile);
        assert!(
            path.starts_with(dir.path()),
            "path {} escaped {}",
            path.display(),
            dir.path().display()
        );
    }

    #[tokio::test]
    async fn missing_output_dir_is_a_clear_error_not_a_claim_failure() {
        let missing = tempfile::tempdir().unwrap().path().join("does-not-exist");
        let mut a = FileAdapter::new(
            missing.to_str().unwrap().into(),
            FileFormat::Wav,
            "{call_id}.wav".into(),
        );
        let err = a.open(&meta("c1")).await.unwrap_err().to_string();
        assert!(err.contains("does not exist"), "{err}");
    }

    #[tokio::test]
    async fn a_taken_name_falls_back_to_a_suffixed_one_without_touching_the_original() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("c1.pcm"), b"someone else's").unwrap();
        let mut a = FileAdapter::new(
            dir.path().to_str().unwrap().into(),
            FileFormat::Raw,
            "{call_id}.pcm".into(),
        );
        a.open(&meta("c1")).await.unwrap();
        a.write(&Bytes::from_static(b"mine")).await.unwrap();
        a.close().await.unwrap();

        assert_eq!(
            std::fs::read(dir.path().join("c1.pcm")).unwrap(),
            b"someone else's"
        );
        let mut others: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p != &dir.path().join("c1.pcm"))
            .collect();
        assert_eq!(others.len(), 1, "exactly one fallback file: {others:?}");
        let fallback = others.pop().unwrap();
        assert_eq!(std::fs::read(&fallback).unwrap(), b"mine");
        assert!(fallback.extension().is_some_and(|e| e == "pcm"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_permission_error_is_reported_as_such_and_leaves_no_files() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o555)).unwrap();
        // Root ignores directory permissions, so there is nothing to observe.
        if std::fs::File::create(dir.path().join("probe")).is_ok() {
            eprintln!("skipping: directory permissions are not enforced (running as root?)");
            return;
        }

        let mut a = FileAdapter::new(
            dir.path().to_str().unwrap().into(),
            FileFormat::Wav,
            "{call_id}.wav".into(),
        );
        let err = format!("{:#}", a.open(&meta("c1")).await.unwrap_err());
        assert!(err.contains("Permission denied"), "{err}");
        assert!(!err.contains("File exists"), "{err}");
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);

        // The failed open claimed nothing, so a retry once the problem is fixed lands on
        // the plain name rather than a suffixed one.
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        a.open(&meta("c1")).await.unwrap();
        a.close().await.unwrap();
        assert!(dir.path().join("c1.wav").exists());
    }

    #[tokio::test]
    async fn hostile_call_id_cannot_escape_the_output_dir() {
        let dir = tempfile::tempdir().unwrap();
        let a = FileAdapter::new(
            dir.path().to_str().unwrap().into(),
            FileFormat::Wav,
            "{call_id}.wav".into(),
        );
        let m = meta("../../evil");
        let path = a.path_for(&m);
        assert!(
            path.starts_with(dir.path()),
            "path {} escaped {}",
            path.display(),
            dir.path().display()
        );
        assert!(
            !path
                .components()
                .any(|c| matches!(c, std::path::Component::ParentDir)),
            "sanitized path must have no `..` component: {}",
            path.display()
        );
    }

    fn part_of(dir: &tempfile::TempDir, name: &str) -> PathBuf {
        dir.path().join(format!("{name}.part"))
    }

    #[tokio::test]
    async fn no_final_name_exists_while_the_call_is_live() {
        let dir = tempfile::tempdir().unwrap();
        let mut a = FileAdapter::new(
            dir.path().to_str().unwrap().into(),
            FileFormat::Wav,
            "{call_id}.wav".into(),
        );
        a.open(&meta("live")).await.unwrap();
        a.write(&Bytes::from(to_bytes(&[1, 2, 3, 4])))
            .await
            .unwrap();
        assert!(!dir.path().join("live.wav").exists());
        assert!(part_of(&dir, "live.wav").exists());
        a.close().await.unwrap();
    }

    #[tokio::test]
    async fn close_renames_the_part_file_into_a_valid_recording() {
        let dir = tempfile::tempdir().unwrap();
        let mut a = FileAdapter::new(
            dir.path().to_str().unwrap().into(),
            FileFormat::Wav,
            "{call_id}.wav".into(),
        )
        .with_fsync(true);
        a.open(&meta("done")).await.unwrap();
        let samples: Vec<i16> = (0..400).collect();
        a.write(&Bytes::from(to_bytes(&samples))).await.unwrap();
        a.close().await.unwrap();
        assert!(!part_of(&dir, "done.wav").exists());
        assert_eq!(read_wav(dir.path().join("done.wav")), samples);
    }

    #[tokio::test]
    async fn the_wav_header_is_valid_mid_call_after_the_flush_interval() {
        let dir = tempfile::tempdir().unwrap();
        let mut a = FileAdapter::new(
            dir.path().to_str().unwrap().into(),
            FileFormat::Wav,
            "{call_id}.wav".into(),
        );
        a.header_flush_interval = Duration::from_millis(20);
        a.open(&meta("crashy")).await.unwrap();
        let first: Vec<i16> = (0..160).collect();
        a.write(&Bytes::from(to_bytes(&first))).await.unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        // This write finds the interval elapsed and flushes `first` plus the header.
        a.write(&Bytes::from(to_bytes(&[9, 9]))).await.unwrap();

        // Read the .part as a crash would leave it (the adapter is still open).
        let mut reader = hound::WavReader::open(part_of(&dir, "crashy.wav")).unwrap();
        let read: Vec<i16> = reader.samples::<i16>().map(Result::unwrap).collect();
        assert_eq!(read, first);
        a.close().await.unwrap();
    }

    #[tokio::test]
    async fn reopen_after_discard_appends_and_close_publishes_once() {
        let dir = tempfile::tempdir().unwrap();
        let mut a = FileAdapter::new(
            dir.path().to_str().unwrap().into(),
            FileFormat::Wav,
            "{call_id}.wav".into(),
        );
        let m = meta("re");
        a.open(&m).await.unwrap();
        a.write(&Bytes::from(to_bytes(&[1, 2]))).await.unwrap();
        a.discard().await;
        assert!(!dir.path().join("re.wav").exists());
        a.open(&m).await.unwrap();
        a.write(&Bytes::from(to_bytes(&[3, 4]))).await.unwrap();
        a.close().await.unwrap();
        assert_eq!(read_wav(dir.path().join("re.wav")), [1, 2, 3, 4]);
    }

    #[test]
    fn sweep_finds_orphaned_part_files_and_leaves_them_alone() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(part_of(&dir, "old.wav"), b"RIFF").unwrap();
        std::fs::write(dir.path().join("fine.wav"), b"RIFF").unwrap();
        assert_eq!(sweep_orphans(dir.path().to_str().unwrap()), 1);
        assert!(part_of(&dir, "old.wav").exists());
        assert_eq!(sweep_orphans("/nonexistent-demarc-dir"), 0);
    }

    #[tokio::test]
    async fn a_final_name_created_during_the_call_is_never_overwritten() {
        let dir = tempfile::tempdir().unwrap();
        let mut a = FileAdapter::new(
            dir.path().to_str().unwrap().into(),
            FileFormat::Raw,
            "{call_id}.pcm".into(),
        );
        a.open(&meta("c1")).await.unwrap();
        a.write(&Bytes::from_static(b"mine")).await.unwrap();
        // Someone else writes the final name after this session claimed its `.part`.
        std::fs::write(dir.path().join("c1.pcm"), b"theirs").unwrap();
        a.close().await.unwrap();

        assert_eq!(std::fs::read(dir.path().join("c1.pcm")).unwrap(), b"theirs");
        let others: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p != &dir.path().join("c1.pcm"))
            .collect();
        assert_eq!(others.len(), 1, "exactly one fallback file: {others:?}");
        assert_eq!(std::fs::read(&others[0]).unwrap(), b"mine");
        assert!(others[0].extension().is_some_and(|e| e == "pcm"));
    }

    #[tokio::test]
    async fn a_published_recording_is_never_reopened() {
        let dir = tempfile::tempdir().unwrap();
        let mut a = FileAdapter::new(
            dir.path().to_str().unwrap().into(),
            FileFormat::Raw,
            "{call_id}.pcm".into(),
        );
        a.open(&meta("once")).await.unwrap();
        a.write(&Bytes::from_static(b"first")).await.unwrap();
        a.close().await.unwrap();
        a.close().await.unwrap(); // a second close is a no-op
        a.open(&meta("once")).await.unwrap();
        a.write(&Bytes::from_static(b"second")).await.unwrap();
        a.close().await.unwrap();

        assert_eq!(
            std::fs::read(dir.path().join("once.pcm")).unwrap(),
            b"first"
        );
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
    }

    #[tokio::test]
    async fn dropping_the_adapter_between_discard_and_reopen_publishes_the_part() {
        let dir = tempfile::tempdir().unwrap();
        let mut a = FileAdapter::new(
            dir.path().to_str().unwrap().into(),
            FileFormat::Wav,
            "{call_id}.wav".into(),
        );
        a.open(&meta("parked")).await.unwrap();
        a.write(&Bytes::from(to_bytes(&[5, 6, 7]))).await.unwrap();
        a.discard().await;
        drop(a);

        let published = dir.path().join("parked.wav");
        wait_for(&published).await;
        assert_eq!(read_wav(published), [5, 6, 7]);
    }

    #[tokio::test]
    async fn an_aborted_adapter_task_still_publishes_a_readable_recording() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap().to_string();
        let task = tokio::spawn(async move {
            let mut a = FileAdapter::new(path, FileFormat::Wav, "{call_id}.wav".into());
            a.open(&meta("abort")).await.unwrap();
            // Writes chunks to the blocking pool continuously, so the abort lands either
            // mid-write (a blocking call owns the recording) or between writes.
            loop {
                a.write(&Bytes::from(vec![1u8; 4096])).await.unwrap();
                tokio::task::yield_now().await;
            }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        task.abort();
        let _ = task.await;

        let published = dir.path().join("abort.wav");
        wait_for(&published).await;
        let samples = read_wav(published);
        assert!(!samples.is_empty());
        assert!(samples.iter().all(|&s| s == 0x0101));
        assert!(!part_of(&dir, "abort.wav").exists());
    }

    #[tokio::test]
    async fn a_sample_split_across_a_discard_is_rejoined_after_the_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let mut a = FileAdapter::new(
            dir.path().to_str().unwrap().into(),
            FileFormat::Wav,
            "{call_id}.wav".into(),
        );
        let m = meta("split-discard");
        a.open(&m).await.unwrap();
        let bytes = to_bytes(&[100, 200, 300]);
        a.write(&Bytes::copy_from_slice(&bytes[..3])).await.unwrap(); // 1.5 samples
        a.discard().await;
        a.open(&m).await.unwrap();
        a.write(&Bytes::copy_from_slice(&bytes[3..])).await.unwrap();
        a.close().await.unwrap();
        assert_eq!(
            read_wav(dir.path().join("split-discard.wav")),
            [100, 200, 300]
        );
    }

    #[test]
    fn a_rename_never_replaces_an_existing_target() {
        let dir = tempfile::tempdir().unwrap();
        let (from, to) = (dir.path().join("a"), dir.path().join("b"));
        std::fs::write(&from, b"new").unwrap();
        std::fs::write(&to, b"old").unwrap();
        let err = rename_no_clobber(&from, &to).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read(&to).unwrap(), b"old");
        assert_eq!(std::fs::read(&from).unwrap(), b"new");

        std::fs::remove_file(&to).unwrap();
        rename_no_clobber(&from, &to).unwrap();
        assert!(!from.exists());
        assert_eq!(std::fs::read(&to).unwrap(), b"new");
    }

    /// The drain-deadline abort, at whatever point it lands: mid-chunk-write, between
    /// chunks, in `close()`, or after the task finished. The session's share (queue
    /// depth and the in-flight frame) plus what the adapter counted must come to exactly
    /// what the task was given, and the counts reported for the log must already equal
    /// the metrics when the reap returns, although the file is finished later on the
    /// blocking pool. The published file holds every forwarded frame and nothing that
    /// was never counted. The assertions hold for every timing.
    #[test]
    fn an_abort_at_any_point_leaves_every_frame_counted_exactly_once() {
        use std::sync::Arc;

        use crate::adapter::tests::task;
        use crate::adapter::testutil::{with_counters, Counters};
        use crate::adapter::AdapterInstance;
        use crate::buffer::FrameQueue;

        const N: u64 = 9;
        const FRAME: usize = 40_000;
        for wait_us in (0..10u64).map(|i| i * 300) {
            let counters = Counters::default();
            let dir = tempfile::tempdir().unwrap();
            let (queued, in_flight, reported) = with_counters(&counters, async {
                let q = Arc::new(FrameQueue::drop_oldest(16));
                for _ in 0..N {
                    // Two of these fill a chunk, so the task writes as it goes.
                    q.push(Bytes::from(vec![7u8; FRAME])).unwrap();
                }
                q.close();
                let mut task = task(
                    AdapterInstance::File(FileAdapter::new(
                        dir.path().to_str().unwrap().into(),
                        FileFormat::Raw,
                        "{call_id}.pcm".into(),
                    )),
                    q.clone(),
                );
                task.meta = meta("abort");
                task.adapter.report_to(&task.unreported);
                let unreported = task.unreported.clone();
                let handle = tokio::spawn(task.serve());
                tokio::time::sleep(Duration::from_micros(wait_us)).await;
                handle.abort();
                // What the session's `session.close` line gets: returned stats if the
                // task finished first, plus whatever its Drop impls reported.
                let mut reported = handle.await.unwrap_or_default();
                reported += unreported.take();
                // A task that took any frame had opened the file, so the pool publishes
                // it; the final name is not there yet when the reap returns.
                if reported.forwarded + reported.dropped > 0 {
                    let published = dir.path().join("abort.pcm");
                    wait_for(&published).await;
                    let deadline = Instant::now() + Duration::from_secs(10);
                    while part_path(&published).exists() {
                        assert!(Instant::now() < deadline, "the .part was never removed");
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                }
                (q.depth() as u64, q.in_flight() as u64, reported)
            });
            let forwarded = counters.forwarded("file");
            let counted = forwarded + counters.dropped_any("file");
            assert_eq!(queued + in_flight + counted, N, "abort after {wait_us} us");
            assert_eq!(
                (reported.forwarded, reported.dropped),
                (forwarded, counters.dropped_any("file")),
                "the log's counts match the metrics, abort after {wait_us} us"
            );
            if counted > 0 {
                let len = std::fs::read(dir.path().join("abort.pcm")).unwrap().len() as u64;
                let unsettled = counters.dropped("file", "drain_deadline");
                assert!(
                    (forwarded * FRAME as u64..=(forwarded + unsettled) * FRAME as u64)
                        .contains(&len),
                    "file has {len} bytes, forwarded {forwarded}, drain_deadline {unsettled}, abort after {wait_us} us"
                );
            }
        }
    }

    #[test]
    fn render_filename_handles_ndjson_templates_and_prevents_path_traversal() {
        let dir = tempfile::tempdir().unwrap();
        let plain = meta("call-123");
        assert_eq!(
            render_filename("{call_id}.ndjson", &plain),
            "call-123.ndjson"
        );
        assert_eq!(
            render_filename("{recording_id}.ndjson", &plain),
            "call-123.ndjson",
            "absent recording_id falls back to call_id"
        );

        let with_rec = SessionMeta::from_text(
            &json!({"call_id": "call-123", "recording_id": "rec-42"}).to_string(),
        );
        assert_eq!(
            render_filename("{recording_id}.ndjson", &with_rec),
            "rec-42.ndjson"
        );
        assert_eq!(
            render_filename("{call_id}-{recording_id}.ndjson", &with_rec),
            "call-123-rec-42.ndjson"
        );

        let hostile_meta = SessionMeta::from_text(
            &json!({"call_id": "../../etc/passwd", "recording_id": "../secret"}).to_string(),
        );
        for (template, m) in [
            ("{call_id}.ndjson", &hostile_meta),
            ("{recording_id}.ndjson", &hostile_meta),
            ("../../{call_id}.ndjson", &plain),
            ("/etc/{call_id}.ndjson", &plain),
            ("sub\\{call_id}.ndjson", &plain),
            ("..", &plain),
            (".", &plain),
            ("", &plain),
        ] {
            let name = render_filename(template, m);
            assert!(
                !name.is_empty(),
                "template {template:?} produced empty name"
            );
            assert!(
                !name.starts_with('.'),
                "template {template:?} produced dot-prefixed name {name:?}"
            );
            let components: Vec<_> = Path::new(&name).components().collect();
            assert_eq!(
                components.len(),
                1,
                "template {template:?} produced multi-component name {name:?}"
            );
            assert!(
                matches!(components[0], std::path::Component::Normal(_)),
                "template {template:?} produced non-normal component {name:?}"
            );
            let joined = dir.path().join(&name);
            assert!(
                joined.starts_with(dir.path()),
                "joined path {} escaped {}",
                joined.display(),
                dir.path().display()
            );
        }
    }

    #[test]
    fn claim_part_and_publish_part_round_trip_an_ndjson_file() {
        let dir = tempfile::tempdir().unwrap();
        let (part, final_path, mut file) = claim_part(dir.path(), "c1.ndjson").unwrap();
        assert_eq!(part, dir.path().join("c1.ndjson.part"));
        assert_eq!(final_path, dir.path().join("c1.ndjson"));
        assert!(part.exists());
        assert!(!final_path.exists());

        writeln!(file, r#"{{"call_id":"c1","n":1}}"#).unwrap();
        writeln!(file, r#"{{"call_id":"c1","n":2}}"#).unwrap();
        file.flush().unwrap();
        drop(file);

        let published = publish_part(&part, &final_path, true, "c1").unwrap();
        assert_eq!(published, final_path);
        assert!(!part.exists());
        assert_eq!(
            std::fs::read_to_string(&final_path).unwrap(),
            "{\"call_id\":\"c1\",\"n\":1}\n{\"call_id\":\"c1\",\"n\":2}\n"
        );

        let missing = dir.path().join("does-not-exist");
        let err = claim_part(&missing, "c1.ndjson").unwrap_err().to_string();
        assert!(err.contains("does not exist"), "{err}");
    }

    #[test]
    fn claim_part_and_publish_part_never_clobber_an_existing_ndjson_file() {
        let dir = tempfile::tempdir().unwrap();

        // Claim-time collision with an already-published `.ndjson` file.
        let taken = dir.path().join("c1.ndjson");
        std::fs::write(&taken, "{\"owner\":\"first\"}\n").unwrap();
        let (part, final_path, mut file) = claim_part(dir.path(), "c1.ndjson").unwrap();
        assert_ne!(final_path, taken);
        assert_eq!(
            final_path.extension().and_then(|e| e.to_str()),
            Some("ndjson")
        );
        assert_eq!(part, part_path(&final_path));
        writeln!(file, r#"{{"owner":"second"}}"#).unwrap();
        drop(file);
        let published = publish_part(&part, &final_path, false, "c1").unwrap();
        assert_eq!(published, final_path);
        assert!(!part.exists());
        assert_eq!(
            std::fs::read_to_string(&taken).unwrap(),
            "{\"owner\":\"first\"}\n"
        );
        assert_eq!(
            std::fs::read_to_string(&published).unwrap(),
            "{\"owner\":\"second\"}\n"
        );

        // Claim-time collision with an in-flight `.ndjson.part`.
        let (part_a, final_a, _file_a) = claim_part(dir.path(), "live.ndjson").unwrap();
        let (part_b, final_b, _file_b) = claim_part(dir.path(), "live.ndjson").unwrap();
        assert_ne!(part_a, part_b);
        assert_ne!(final_a, final_b);
        assert_eq!(final_b.extension().and_then(|e| e.to_str()), Some("ndjson"));

        // Publish-time collision: someone creates the final `.ndjson` while `.part` is open.
        let (race_part, race_final, mut race_file) = claim_part(dir.path(), "race.ndjson").unwrap();
        writeln!(race_file, r#"{{"owner":"mine"}}"#).unwrap();
        drop(race_file);
        std::fs::write(&race_final, "{\"owner\":\"theirs\"}\n").unwrap();

        let fallback = publish_part(&race_part, &race_final, true, "race").unwrap();
        assert_ne!(fallback, race_final);
        assert_eq!(
            fallback.extension().and_then(|e| e.to_str()),
            Some("ndjson")
        );
        assert!(!race_part.exists());
        assert_eq!(
            std::fs::read_to_string(&race_final).unwrap(),
            "{\"owner\":\"theirs\"}\n"
        );
        assert_eq!(
            std::fs::read_to_string(&fallback).unwrap(),
            "{\"owner\":\"mine\"}\n"
        );
    }
}
