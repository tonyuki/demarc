//! Segment adapter: cuts each call into fixed-length pieces of audio (30 s by default),
//! encodes each piece, and POSTs it to an HTTP endpoint. The shape for post-call and
//! near-real-time batch transcription, where the downstream is a queue or an upload API
//! feeding Whisper-style models rather than a streaming vendor.
//!
//! The body depends on `format`:
//!
//! | `format`               | `Content-Type`             | Body                             |
//! |------------------------|----------------------------|----------------------------------|
//! | `pcm_base64` (default) | `application/json`         | the JSON envelope below          |
//! | `pcm`                  | `application/octet-stream` | signed 16-bit little-endian PCM  |
//! | `flac`                 | `audio/flac`               | a FLAC file                      |
//! | `wav`                  | `audio/wav`                | a WAV file                       |
//!
//! The default is base64 in JSON so that HTTP libraries and packages can decode the body
//! out of the box. The envelope repeats the headers' metadata, so a receiver that only
//! looks at the body has everything:
//!
//! ```json
//! {"call_id": "...", "segment": 0, "start_ms": 0, "duration_ms": 30000, "last": false,
//!  "encoding": "pcm_s16le", "sample_rate": 16000, "channels": 1, "audio": "<base64>"}
//! ```
//!
//! `call_id` is the session's call_id: the sender's own, unaltered, or a generated
//! `anon-…` id when its metadata had none. `audio` is standard base64 with padding of
//! the same bytes `pcm` would send, interleaved when `channels` > 1.
//! `pcm` is deliberately not labelled `audio/L16`: RFC 2586 defines that as big-endian.
//!
//! Delivery is at-least-once and in order. A POST that times out may have landed, so
//! the retry can duplicate it: receivers should dedupe on (call id, segment index).
//! Every request carries those, plus where the segment sits in the call and the shape of
//! its audio, whatever the `format`:
//!
//! | Header                 | Value                                              |
//! |------------------------|----------------------------------------------------|
//! | `X-Demarc-Call-Id`     | the session's call_id                              |
//! | `X-Demarc-Segment`     | 0-based index within the call                      |
//! | `X-Demarc-Start-Ms`    | offset of the first sample from the call's start   |
//! | `X-Demarc-Duration-Ms` | audio length of this segment                       |
//! | `X-Demarc-Last`        | `true` on the call's final segment                 |
//! | `X-Demarc-Encoding`    | `pcm_s16le` (`pcm`, `pcm_base64`), `flac`, `wav`   |
//! | `X-Demarc-Sample-Rate` | samples per second per channel                     |
//! | `X-Demarc-Channels`    | channel count; samples are interleaved             |
//!
//! The shape headers matter most for `pcm`, whose body says nothing about itself.
//!
//! `X-Demarc-Last` is how the downstream learns the call ended. It comes from the media
//! stream closing, not from ESL, so it still arrives when the event socket is down.

use std::io::Cursor;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use bytes::Bytes;
use metrics::counter;
use reqwest::header::{HeaderName, HeaderValue, CONTENT_TYPE};
use reqwest::StatusCode;
use serde::Serialize;

use super::websocket::parse_auth_header;
use super::{AdapterStats, Unreported};
use crate::config::SegmentFormat;
use crate::protocol::SessionMeta;

/// `close()` tries the last segments this many times before writing them off. Mid-call
/// failures are retried forever by `adapter::run`; once the call is over there is no
/// later write to retry on, and the drain deadline is close.
const CLOSE_ATTEMPTS: u32 = 3;
const CLOSE_RETRY_DELAY: Duration = Duration::from_millis(500);

pub struct SegmentAdapter {
    url: String,
    /// Pre-parsed so a malformed `auth_header` fails at boot, not on the first upload.
    auth: Option<(HeaderName, HeaderValue)>,
    length: Duration,
    format: SegmentFormat,
    timeout: Duration,
    client: reqwest::Client,
    /// Set by the first `open()`; the session's audio shape doesn't change after that.
    call: Option<Call>,
    /// PCM of the segment being filled.
    current: Vec<u8>,
    /// Sender frames in `current`, so a lost segment is counted in frames like every
    /// other drop.
    current_frames: u64,
    /// Frames of a segment that `cut` has taken out of `current` and is encoding on the
    /// blocking pool; non-zero only while that is awaited, so `Drop` can count them if
    /// the task is aborted mid-encode.
    encoding_frames: u64,
    /// A segment that is cut and encoded but not yet accepted by the downstream.
    pending: Option<Segment>,
    next_index: u64,
    /// Per-channel samples already cut into segments: where `current` starts.
    cut_samples: u64,
    /// Frames in segments the downstream has accepted, not yet reported through
    /// `take_delivered`. This is what `forwarded` means for this adapter: a frame sitting
    /// in `current` or `pending` has not been forwarded yet.
    delivered: u64,
    /// Frames lost (rejected, unencodable, written off), already counted in
    /// `demarc_frames_dropped_total`, not yet reported through `take_dropped`.
    lost: u64,
    /// Where `Drop` reports what it counts, for the session's `session.close` line.
    unreported: Arc<Unreported>,
}

struct Call {
    /// For logs and the `pcm_base64` envelope, as is.
    call_id: String,
    /// For the `X-Demarc-Call-Id` header: the raw id if it is a valid header value.
    call_id_header: HeaderValue,
    sample_rate: u32,
    channels: u16,
    /// One sample per channel; segments are cut on these boundaries.
    frame_bytes: usize,
    segment_bytes: usize,
}

struct Segment {
    index: u64,
    start_ms: u64,
    duration_ms: u64,
    last: bool,
    body: Bytes,
    frames: u64,
}

enum Delivery {
    Delivered,
    /// The downstream refused the segment outright (a 4xx other than 408/429). Sending
    /// it again won't help, and retrying forever would stall the rest of the call.
    Rejected(StatusCode),
}

impl SegmentAdapter {
    pub fn new(
        url: String,
        auth_header: Option<String>,
        length: Duration,
        format: SegmentFormat,
        timeout: Duration,
    ) -> Result<Self> {
        let auth = auth_header
            .map(|h| -> Result<_> {
                let (name, value) = parse_auth_header(&h)?;
                Ok((
                    HeaderName::try_from(name).context("auth_header name")?,
                    HeaderValue::try_from(value).context("auth_header value")?,
                ))
            })
            .transpose()?;
        Ok(Self {
            url,
            auth,
            length,
            format,
            timeout,
            client: shared_client()?,
            call: None,
            current: Vec::new(),
            current_frames: 0,
            encoding_frames: 0,
            pending: None,
            next_index: 0,
            cut_samples: 0,
            delivered: 0,
            lost: 0,
            unreported: Arc::default(),
        })
    }

    /// Frames in segments accepted by the downstream since the last call.
    pub fn take_delivered(&mut self) -> u64 {
        std::mem::take(&mut self.delivered)
    }

    /// Frames lost (and counted) since the last call.
    pub fn take_dropped(&mut self) -> u64 {
        std::mem::take(&mut self.lost)
    }

    pub(super) fn report_to(&mut self, unreported: Arc<Unreported>) {
        self.unreported = unreported;
    }

    /// The endpoint this adapter dials; keys the circuit breaker so that two vendors of
    /// the same kind do not share one.
    pub fn target(&self) -> &str {
        &self.url
    }

    /// There is no connection to open. On a reconnect this is where a segment that
    /// failed to upload is retried, so `adapter::run`'s backoff paces the retries.
    pub async fn open(&mut self, meta: &SessionMeta) -> Result<()> {
        if self.call.is_none() {
            let channels = meta.channels.max(1);
            let sample_rate = meta.sample_rate.max(1);
            let frame_bytes = 2 * usize::from(channels);
            let samples = (self.length.as_secs_f64() * f64::from(sample_rate)) as usize;
            self.call = Some(Call {
                call_id: meta.call_id.clone(),
                call_id_header: HeaderValue::from_str(&meta.call_id)
                    .or_else(|_| HeaderValue::from_str(meta.safe_call_id()))?,
                sample_rate,
                channels,
                frame_bytes,
                segment_bytes: samples.max(1) * frame_bytes,
            });
        }
        self.deliver_pending().await
    }

    /// Takes the frame into the current segment. A full segment is cut and uploaded
    /// only when the next frame arrives, so that `close()` can mark the true final one,
    /// and always *before* this frame is taken: when the upload fails, the error leaves
    /// the frame untaken and `adapter::run` retries it without duplicating audio.
    pub async fn write(&mut self, frame: &Bytes) -> Result<()> {
        let segment_bytes = self
            .call
            .as_ref()
            .context("segment adapter not open")?
            .segment_bytes;
        self.deliver_pending().await?;
        if self.current.len() >= segment_bytes {
            self.cut(false).await;
            self.deliver_pending().await?;
        }
        self.current.extend_from_slice(frame);
        self.current_frames += 1;
        Ok(())
    }

    /// A no-op: cutting a short segment on flush would break the fixed length the
    /// downstream relies on. The tail goes out in `close()`.
    pub async fn flush(&mut self) -> Result<()> {
        Ok(())
    }

    /// Upload whatever is left, the tail marked as the call's last segment. A few
    /// attempts, then the audio is counted as lost.
    pub async fn close(&mut self) -> Result<()> {
        if self.call.is_none() {
            return Ok(());
        }
        let mut result = self.deliver_pending_with_retries().await;
        if result.is_ok() && !self.current.is_empty() {
            self.cut(true).await;
            result = self.deliver_pending_with_retries().await;
        }
        if result.is_err() {
            self.write_off("downstream_down");
        }
        result
    }

    /// Nothing to tear down. Undelivered audio stays put for the retry in `open()`.
    pub fn discard(&mut self) {}

    async fn deliver_pending(&mut self) -> Result<()> {
        let Some(segment) = &self.pending else {
            return Ok(());
        };
        let (frames, index) = (segment.frames, segment.index);
        match self.post(segment).await? {
            Delivery::Delivered => self.delivered += frames,
            Delivery::Rejected(status) => {
                self.lost += frames;
                counter!("demarc_frames_dropped_total", "reason" => "rejected", "adapter" => "segment")
                    .increment(frames);
                tracing::error!(
                    call_id = self.call.as_ref().map_or("", |c| c.call_id.as_str()),
                    segment = index,
                    %status,
                    "downstream rejected the segment; dropping it"
                );
            }
        }
        self.pending = None;
        Ok(())
    }

    async fn deliver_pending_with_retries(&mut self) -> Result<()> {
        let mut attempt = 1;
        loop {
            match self.deliver_pending().await {
                Ok(()) => return Ok(()),
                Err(e) if attempt >= CLOSE_ATTEMPTS => return Err(e),
                Err(e) => {
                    crate::warn_throttled!(
                        "segment",
                        &e,
                        "segment upload failed at close; retrying",
                        call_id = self.call.as_ref().map_or("", |c| c.call_id.as_str()),
                        attempt
                    );
                    tokio::time::sleep(CLOSE_RETRY_DELAY * attempt).await;
                    attempt += 1;
                }
            }
        }
    }

    async fn post(&self, segment: &Segment) -> Result<Delivery> {
        let call = self.call.as_ref().context("segment adapter not open")?;
        let content_type = match self.format {
            SegmentFormat::PcmBase64 => "application/json",
            SegmentFormat::Pcm => "application/octet-stream",
            SegmentFormat::Flac => "audio/flac",
            SegmentFormat::Wav => "audio/wav",
        };
        let mut request = self
            .client
            .post(&self.url)
            .timeout(self.timeout)
            .header(CONTENT_TYPE, content_type)
            .header("X-Demarc-Call-Id", call.call_id_header.clone())
            .header("X-Demarc-Segment", segment.index)
            .header("X-Demarc-Start-Ms", segment.start_ms)
            .header("X-Demarc-Duration-Ms", segment.duration_ms)
            .header("X-Demarc-Last", if segment.last { "true" } else { "false" })
            .header("X-Demarc-Encoding", encoding_name(self.format))
            .header("X-Demarc-Sample-Rate", call.sample_rate)
            .header("X-Demarc-Channels", call.channels)
            .body(segment.body.clone());
        if let Some((name, value)) = &self.auth {
            request = request.header(name, value);
        }
        let status = request
            .send()
            .await
            .with_context(|| format!("uploading segment {}", segment.index))?
            .status();
        if status.is_success() {
            Ok(Delivery::Delivered)
        } else if status.is_server_error()
            || status == StatusCode::REQUEST_TIMEOUT
            || status == StatusCode::TOO_MANY_REQUESTS
        {
            Err(anyhow::Error::new(crate::errclass::HttpStatusError {
                status: status.as_u16(),
                what: format!("segment {}", segment.index),
            }))
        } else {
            Ok(Delivery::Rejected(status))
        }
    }

    /// Move the whole sample-frames of `current` into `pending` as an encoded segment.
    /// A trailing partial sample stays behind for the next segment.
    async fn cut(&mut self, last: bool) {
        let Some(call) = &self.call else { return };
        let whole = self.current.len() - self.current.len() % call.frame_bytes;
        let rest = self.current.split_off(whole);
        let pcm = std::mem::replace(&mut self.current, rest);
        let frames = std::mem::take(&mut self.current_frames);
        if pcm.is_empty() {
            return;
        }

        let samples = (pcm.len() / call.frame_bytes) as u64;
        let rate = u64::from(call.sample_rate);
        let start_ms = self.cut_samples * 1000 / rate;
        self.cut_samples += samples;
        let end_ms = self.cut_samples * 1000 / rate;
        let index = self.next_index;
        self.next_index += 1;

        let duration_ms = end_ms - start_ms;

        let format = self.format;
        let info = SegmentInfo {
            call_id: call.call_id.clone(),
            index,
            start_ms,
            duration_ms,
            last,
            sample_rate: call.sample_rate,
            channels: call.channels,
        };
        // Every format goes through the blocking pool, `pcm` included (for it that is
        // only a move), so there is one path: FLAC, and base64 of a segment that can be tens
        // of MB, are too much work to do on an async worker.
        self.encoding_frames = frames;
        let encoded = tokio::task::spawn_blocking(move || encode_segment(format, pcm, &info))
            .await
            .context("encoding task failed")
            .and_then(|r| r);
        self.encoding_frames = 0;
        match encoded {
            Ok(body) => {
                self.pending = Some(Segment {
                    index,
                    start_ms,
                    duration_ms,
                    last,
                    body: body.into(),
                    frames,
                });
            }
            Err(e) => {
                self.lost += frames;
                counter!("demarc_frames_dropped_total", "reason" => "encode_error", "adapter" => "segment")
                    .increment(frames);
                tracing::error!(
                    call_id = call.call_id,
                    segment = index,
                    error = %e,
                    "could not encode segment; dropping it"
                );
            }
        }
    }

    /// Count everything not yet delivered as lost, and let it go.
    pub fn write_off(&mut self, reason: &'static str) {
        let frames = self.pending.take().map_or(0, |s| s.frames)
            + self.current_frames
            + std::mem::take(&mut self.encoding_frames);
        self.current.clear();
        self.current_frames = 0;
        self.lost += frames;
        if frames > 0 {
            counter!("demarc_frames_dropped_total", "reason" => reason, "adapter" => "segment")
                .increment(frames);
            tracing::warn!(
                call_id = self.call.as_ref().map_or("", |c| c.call_id.as_str()),
                dropped = frames,
                "segment downstream unreachable; dropping undelivered audio"
            );
        }
    }
}

/// Audio still held here when the adapter is dropped never reached the downstream:
/// either the task was aborted at the drain deadline mid-upload, or the downstream
/// stayed down after the call ended. Either way it is lost, and it must be counted.
///
/// Segments accepted since the task last called `take_delivered` are counted here too:
/// an abort can land on the next await (an encode, the next POST) after a segment was
/// accepted, and nobody will call `take_delivered` any more.
impl Drop for SegmentAdapter {
    fn drop(&mut self) {
        let delivered = std::mem::take(&mut self.delivered);
        if delivered > 0 {
            counter!("demarc_frames_forwarded_total", "adapter" => "segment").increment(delivered);
        }
        self.write_off("downstream_down");
        // Nobody calls `take_delivered`/`take_dropped` now: hand the counts to the
        // session for its `session.close` line.
        self.unreported.add(AdapterStats {
            forwarded: delivered,
            dropped: std::mem::take(&mut self.lost),
            ..AdapterStats::default()
        });
    }
}

/// One client for every session, so uploads reuse pooled connections instead of a TLS
/// handshake per call. Redirects are off: a POST that turns into a GET is a lost segment.
pub(super) fn shared_client() -> Result<reqwest::Client> {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    if let Some(client) = CLIENT.get() {
        return Ok(client.clone());
    }
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .context("building the HTTP client")?;
    Ok(CLIENT.get_or_init(|| client).clone())
}

/// What the `pcm_base64` envelope says about a segment, besides the audio.
struct SegmentInfo {
    call_id: String,
    index: u64,
    start_ms: u64,
    duration_ms: u64,
    last: bool,
    sample_rate: u32,
    channels: u16,
}

/// The `pcm_base64` body. Receivers should read fields by name; their order is not
/// part of the contract.
#[derive(Serialize)]
struct Envelope<'a> {
    call_id: &'a str,
    segment: u64,
    start_ms: u64,
    duration_ms: u64,
    last: bool,
    encoding: &'static str,
    sample_rate: u32,
    channels: u16,
    audio: Base64<'a>,
}

/// Serializes as a base64 string written straight into the JSON output, so the PCM
/// is not held a third time as an intermediate `String`.
struct Base64<'a>(&'a [u8]);

impl Serialize for Base64<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(&base64::display::Base64Display::new(
            self.0,
            &base64::engine::general_purpose::STANDARD,
        ))
    }
}

/// The name of the PCM layout, in the envelope's `encoding` field.
const PCM_S16LE: &str = "pcm_s16le";

/// `X-Demarc-Encoding`: what the audio is once any envelope is unwrapped, so
/// `pcm_base64` and `pcm` say the same thing.
fn encoding_name(format: SegmentFormat) -> &'static str {
    match format {
        SegmentFormat::PcmBase64 | SegmentFormat::Pcm => PCM_S16LE,
        SegmentFormat::Flac => "flac",
        SegmentFormat::Wav => "wav",
    }
}

/// Encode one segment's raw little-endian L16 PCM into the configured upload body.
fn encode_segment(format: SegmentFormat, pcm: Vec<u8>, info: &SegmentInfo) -> Result<Vec<u8>> {
    let (sample_rate, channels) = (info.sample_rate, info.channels);
    let samples = pcm
        .chunks_exact(2)
        .map(|b| i16::from_le_bytes([b[0], b[1]]));
    match format {
        // The sender's L16 is already little-endian: sent as it came.
        SegmentFormat::Pcm => Ok(pcm),
        SegmentFormat::PcmBase64 => {
            let envelope = Envelope {
                call_id: &info.call_id,
                segment: info.index,
                start_ms: info.start_ms,
                duration_ms: info.duration_ms,
                last: info.last,
                encoding: PCM_S16LE,
                sample_rate,
                channels,
                audio: Base64(&pcm),
            };
            // Sized for the base64 (4/3 of the PCM) plus the metadata.
            let mut out = Vec::with_capacity(pcm.len().div_ceil(3) * 4 + 512);
            serde_json::to_writer(&mut out, &envelope).context("writing the JSON envelope")?;
            Ok(out)
        }
        SegmentFormat::Wav => {
            let spec = hound::WavSpec {
                channels,
                sample_rate,
                bits_per_sample: 16,
                sample_format: hound::SampleFormat::Int,
            };
            let mut out = Cursor::new(Vec::with_capacity(pcm.len() + 44));
            let mut writer = hound::WavWriter::new(&mut out, spec).context("starting WAV")?;
            let mut samples_out = writer.get_i16_writer(pcm.len() as u32 / 2);
            for s in samples {
                samples_out.write_sample(s);
            }
            samples_out.flush().context("writing WAV samples")?;
            writer.finalize().context("finalizing WAV")?;
            Ok(out.into_inner())
        }
        SegmentFormat::Flac => {
            use flacenc::component::BitRepr;
            use flacenc::error::Verify;

            let samples: Vec<i32> = samples.map(i32::from).collect();
            let config = flacenc::config::Encoder::default()
                .into_verified()
                .map_err(|(_, e)| anyhow!("FLAC encoder config: {e:?}"))?;
            let source = flacenc::source::MemSource::from_samples(
                &samples,
                usize::from(channels),
                16,
                sample_rate as usize,
            );
            let stream = flacenc::encode_with_fixed_block_size(&config, source, config.block_size)
                .map_err(|e| anyhow!("FLAC encode: {e:?}"))?;
            let mut sink = flacenc::bitsink::ByteSink::new();
            if let Err(e) = stream.write(&mut sink) {
                bail!("FLAC output: {e:?}");
            }
            Ok(sink.into_inner())
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::sync::Arc;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;
    use crate::adapter::testutil::{with_counters, Counters};
    use crate::adapter::{AdapterInstance, AdapterTask};
    use crate::buffer::FrameQueue;

    /// 20 ms of 8 kHz mono; a 40 ms segment is two of these.
    fn frame() -> Bytes {
        Bytes::from(vec![1u8; 320])
    }

    fn adapter(addr: SocketAddr) -> SegmentAdapter {
        SegmentAdapter::new(
            format!("http://{addr}/seg"),
            None,
            Duration::from_millis(40),
            SegmentFormat::Pcm,
            Duration::from_secs(30),
        )
        .unwrap()
    }

    fn meta() -> SessionMeta {
        SessionMeta::from_text(r#"{"call_id":"seg-count","sample_rate":8000,"channels":1}"#)
    }

    /// An HTTP endpoint answering every request with `status`, or, when `status` is
    /// `None`, reading it and never answering.
    async fn http(status: Option<u16>) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    loop {
                        let mut chunk = [0u8; 4096];
                        match stream.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                        let Some(head_end) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
                            continue;
                        };
                        let head = String::from_utf8_lossy(&buf[..head_end]).to_lowercase();
                        let len: usize = head
                            .lines()
                            .find_map(|l| l.strip_prefix("content-length:"))
                            .and_then(|v| v.trim().parse().ok())
                            .unwrap_or(0);
                        if buf.len() < head_end + 4 + len {
                            continue;
                        }
                        buf.drain(..head_end + 4 + len);
                        if let Some(status) = status {
                            let reply = format!("HTTP/1.1 {status} X\r\nContent-Length: 0\r\n\r\n");
                            if stream.write_all(reply.as_bytes()).await.is_err() {
                                return;
                            }
                        }
                    }
                });
            }
        });
        addr
    }

    /// An address nothing listens on: connects are refused at once.
    async fn dead_addr() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap()
    }

    fn task(a: SegmentAdapter, queue: Arc<FrameQueue>) -> AdapterTask {
        let mut task = crate::adapter::tests::task(AdapterInstance::Segment(a), queue);
        task.meta = meta();
        task.adapter.report_to(&task.unreported);
        task
    }

    #[tokio::test]
    async fn frames_are_forwarded_when_their_segment_is_accepted_not_when_buffered() {
        let mut a = adapter(http(Some(200)).await);
        a.open(&meta()).await.unwrap();

        a.write(&frame()).await.unwrap();
        a.write(&frame()).await.unwrap();
        assert_eq!(a.take_delivered(), 0, "held in the segment being filled");

        // The third frame cuts and uploads the first segment (two frames).
        a.write(&frame()).await.unwrap();
        assert_eq!(a.take_delivered(), 2);

        a.close().await.unwrap();
        assert_eq!(a.take_delivered(), 1, "the last segment, at close");
        assert_eq!(a.take_dropped(), 0);
    }

    #[test]
    fn a_segment_lost_at_close_is_dropped_and_never_counted_as_forwarded() {
        let counters = Counters::default();
        with_counters(&counters, async {
            let mut a = adapter(dead_addr().await);
            a.open(&meta()).await.unwrap();
            a.write(&frame()).await.unwrap();
            a.write(&frame()).await.unwrap();

            a.close().await.unwrap_err();

            assert_eq!(a.take_delivered(), 0);
            assert_eq!(a.take_dropped(), 2);
            assert_eq!(counters.dropped("segment", "downstream_down"), 2);
            assert_eq!(counters.forwarded("segment"), 0);
        });
    }

    #[test]
    fn rejected_segments_are_dropped_not_forwarded() {
        let counters = Counters::default();
        with_counters(&counters, async {
            let mut a = adapter(http(Some(400)).await);
            a.open(&meta()).await.unwrap();
            for _ in 0..3 {
                a.write(&frame()).await.unwrap();
            }
            a.close().await.unwrap();

            assert_eq!(a.take_delivered(), 0);
            assert_eq!(a.take_dropped(), 3);
            assert_eq!(counters.dropped("segment", "rejected"), 3);
        });
    }

    /// The case behind the double count: frames sat in `current`, were counted
    /// forwarded, and were then counted dropped by `write_off`. Whatever the task is
    /// pushed, forwarded + dropped must come to exactly what it was given.
    #[test]
    fn a_dead_downstream_never_makes_forwarded_plus_dropped_exceed_received() {
        let counters = Counters::default();
        let stats = with_counters(&counters, async {
            let q = Arc::new(FrameQueue::drop_oldest(16));
            for _ in 0..5 {
                q.push(frame()).unwrap();
            }
            q.close();
            task(adapter(dead_addr().await), q.clone()).serve().await
        });
        assert_eq!(stats.forwarded, 0);
        assert_eq!(stats.dropped, 5);
        assert_eq!(counters.forwarded("segment"), 0);
        assert_eq!(counters.dropped("segment", "downstream_down"), 5);
    }

    #[test]
    fn a_healthy_downstream_forwards_every_frame_once() {
        let counters = Counters::default();
        let stats = with_counters(&counters, async {
            let q = Arc::new(FrameQueue::drop_oldest(16));
            for _ in 0..5 {
                q.push(frame()).unwrap();
            }
            q.close();
            task(adapter(http(Some(200)).await), q.clone())
                .serve()
                .await
        });
        assert_eq!((stats.forwarded, stats.dropped), (5, 0));
        assert_eq!(counters.forwarded("segment"), 5);
    }

    /// The drain-deadline abort: the frame the task popped and was uploading, and the
    /// audio the adapter held, must each be counted exactly once between the queue's
    /// in-flight marker (the session counts it) and the adapter's `Drop`.
    #[test]
    fn an_aborted_task_leaves_nothing_uncounted() {
        let counters = Counters::default();
        with_counters(&counters, async {
            let q = Arc::new(FrameQueue::drop_oldest(16));
            for _ in 0..4 {
                q.push(frame()).unwrap();
            }
            // The endpoint takes requests and never answers, so the upload of the first
            // segment hangs while the third frame is in hand.
            let handle = tokio::spawn(task(adapter(http(None).await), q.clone()).serve());
            tokio::time::timeout(Duration::from_secs(5), async {
                while q.depth() > 1 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;

            handle.abort();
            let _ = handle.await;

            let queued = q.depth() as u64;
            let in_flight = q.in_flight() as u64;
            let held = counters.dropped("segment", "downstream_down");
            assert_eq!((queued, in_flight, held), (1, 1, 2));
            assert_eq!(queued + in_flight + held, 4, "every frame accounted for");
            assert_eq!(counters.forwarded("segment"), 0);
        });
    }

    /// A cheap property check over the two paths above: for every call length, against
    /// a downstream that accepts or refuses everything, each frame is counted exactly
    /// once, and the task's own stats agree with the metrics.
    #[test]
    fn every_frame_is_counted_exactly_once_whatever_the_call_length() {
        for status in [200, 400] {
            for n in 0..8u64 {
                let counters = Counters::default();
                let stats = with_counters(&counters, async {
                    let q = Arc::new(FrameQueue::drop_oldest(16));
                    for _ in 0..n {
                        q.push(frame()).unwrap();
                    }
                    q.close();
                    task(adapter(http(Some(status)).await), q).serve().await
                });
                let case = format!("status {status}, {n} frames");
                assert_eq!(stats.forwarded + stats.dropped, n, "{case}");
                assert_eq!(counters.forwarded("segment"), stats.forwarded, "{case}");
                assert_eq!(counters.dropped_any("segment"), stats.dropped, "{case}");
            }
        }
    }

    /// The drain-deadline abort, at whatever point it lands: mid-encode, mid-POST, between
    /// segments, or after the task finished. What the session counts (queue depth and
    /// the in-flight frame) plus what the adapter counted must come to exactly what the
    /// task was given. The assertion holds for every timing, so load can't flake it.
    #[test]
    fn an_abort_at_any_point_leaves_every_frame_counted_exactly_once() {
        const N: u64 = 7;
        for hang in [false, true] {
            for wait_ms in 0..12u64 {
                let counters = Counters::default();
                let (queued, in_flight, reported) = with_counters(&counters, async {
                    let status = if hang { None } else { Some(200) };
                    let q = Arc::new(FrameQueue::drop_oldest(16));
                    for _ in 0..N {
                        q.push(frame()).unwrap();
                    }
                    q.close();
                    let task = task(adapter(http(status).await), q.clone());
                    let unreported = task.unreported.clone();
                    let handle = tokio::spawn(task.serve());
                    tokio::time::sleep(Duration::from_millis(wait_ms * 3)).await;
                    handle.abort();
                    // What the session's `session.close` line gets: returned stats if the
                    // task finished first, plus whatever its Drop impls reported.
                    let mut reported = handle.await.unwrap_or_default();
                    reported += unreported.take();
                    (q.depth() as u64, q.in_flight() as u64, reported)
                });
                let counted = counters.forwarded("segment") + counters.dropped_any("segment");
                assert_eq!(
                    queued + in_flight + counted,
                    N,
                    "hang {hang}, abort after {} ms",
                    wait_ms * 3
                );
                assert_eq!(
                    (reported.forwarded, reported.dropped),
                    (
                        counters.forwarded("segment"),
                        counters.dropped_any("segment")
                    ),
                    "the log's counts match the metrics: hang {hang}, abort after {} ms",
                    wait_ms * 3
                );
            }
        }
    }
}
