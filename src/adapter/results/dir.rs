//! Crash-safe per-call NDJSON results sink (`dir = ...`).
//!
//! Writes one JSON line per record to `<name>.part` in `dir` (named by `filename_template`,
//! supporting `{call_id}` and `{recording_id}` via [`crate::adapter::file::render_filename`])
//! and atomically publishes `<name>.part` → `<name>` on close via
//! [`crate::adapter::file::publish_part`].
//!
//! All file I/O runs on Tokio's blocking pool so slow local disks or NFS mounts never stall
//! async worker threads, and records stream line-by-line (O(1) RAM per call). Per-call disk
//! usage is bounded by `max_file_bytes` (`0` = unlimited); once reached, normal records are
//! dropped as `file_limit`, while `session.end` is always written so the published file keeps
//! a clean call boundary and accurate `dropped_results` count.

use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use bytes::Bytes;

use super::Failure;
use crate::adapter::file::{claim_part, publish_part, render_filename};
use crate::protocol::SessionMeta;

pub(super) struct DirConfig {
    pub(super) dir: String,
    pub(super) filename_template: String,
    pub(super) fsync: bool,
    pub(super) max_file_bytes: usize,
}

/// An open (or closed-after-error) `.part` file, plus what must happen to it if dropped
/// without `DirWriter::close()` finishing it. Carrying `PartFile` into each
/// `spawn_blocking` closure makes the file safe on both abort timings:
/// - aborted between writes: `DirWriter::drop` hands `PartFile` to `spawn_blocking` (or
///   drops it inline outside a runtime), flushing and publishing `<part>` → `<final>`;
/// - aborted mid-`spawn_blocking`: the blocking closure finishes and drops `PartFile` on
///   the blocking thread, flushing and publishing `<part>` → `<final>`.
struct PartFile {
    file: Option<File>,
    part_path: PathBuf,
    final_path: PathBuf,
    /// Armed once at least one record has landed, disarmed when `close()` publishes it.
    publish: bool,
    fsync: bool,
    call_id: String,
}

impl PartFile {
    /// Flush and close the open file handle, then atomically publish `<part>` to
    /// `<final_path>`. Disarms `publish` first so `Drop` never attempts a second publish.
    fn flush_and_publish(&mut self) -> Result<PathBuf> {
        self.publish = false;
        if let Some(mut file) = self.file.take() {
            file.flush()
                .with_context(|| format!("flushing {}", self.part_path.display()))?;
            // Dropping `file` closes the fd before `publish_part` syncs/renames it.
        }
        publish_part(&self.part_path, &self.final_path, self.fsync, &self.call_id)
    }
}

impl Drop for PartFile {
    fn drop(&mut self) {
        if !self.publish {
            return;
        }
        if let Err(e) = self.flush_and_publish() {
            tracing::warn!(
                call_id = %self.call_id,
                part = %self.part_path.display(),
                error = %e,
                "could not publish results file on drop; leaving it as .part"
            );
        }
    }
}

pub(super) struct DirWriter {
    dir: PathBuf,
    final_name: String,
    fsync: bool,
    max_file_bytes: usize,
    call_id: String,
    /// The open `.part` file, `None` before the first successful write, after `close()`,
    /// and while a blocking call owns it.
    part: Option<PartFile>,
    /// Bytes committed to the `.part` file so far (newlines included).
    bytes_written: usize,
    /// Set once `max_file_bytes` is hit so subsequent non-`session.end` records are
    /// dropped in order rather than letting shorter later records slip past a gap.
    limit_reached: bool,
}

impl DirWriter {
    pub(super) fn new(cfg: &DirConfig, meta: &SessionMeta) -> Self {
        Self {
            dir: PathBuf::from(&cfg.dir),
            final_name: render_filename(&cfg.filename_template, meta),
            fsync: cfg.fsync,
            max_file_bytes: cfg.max_file_bytes,
            call_id: meta.call_id.clone(),
            part: None,
            bytes_written: 0,
            limit_reached: false,
        }
    }

    pub(super) async fn write(&mut self, line: &Bytes, event: &'static str) -> Result<(), Failure> {
        let record_bytes = line.len().saturating_add(1); // JSON line + '\n'
                                                         // Enforce `max_file_bytes` on normal records, while always allowing `session.end`
                                                         // so the published per-call file still has its call boundary and accurate
                                                         // `dropped_results` count.
        if event != "session.end"
            && self.max_file_bytes > 0
            && (self.limit_reached
                || self.bytes_written.saturating_add(record_bytes) > self.max_file_bytes)
        {
            self.limit_reached = true;
            return Err((
                "file_limit",
                anyhow::anyhow!(
                    "results file reached max_file_bytes limit ({} bytes)",
                    self.max_file_bytes
                ),
            ));
        }

        let part = self.part.take();
        let dir = self.dir.clone();
        let final_name = self.final_name.clone();
        let fsync = self.fsync;
        let call_id = self.call_id.clone();
        let prev_bytes = self.bytes_written;
        let line = line.clone();

        let outcome = tokio::task::spawn_blocking(move || {
            write_line(part, &dir, &final_name, fsync, call_id, prev_bytes, &line)
        })
        .await;

        match outcome {
            Ok((part, Ok(written))) => {
                self.part = part;
                self.bytes_written = self.bytes_written.saturating_add(written);
                Ok(())
            }
            Ok((part, Err(e))) => {
                self.part = part;
                Err(("write_failed", e))
            }
            Err(join_err) => Err((
                "write_failed",
                anyhow::Error::new(join_err).context("results file I/O task failed"),
            )),
        }
    }

    /// Flush, optionally `fsync`, and atomically publish `<name>.part` → `<name>`.
    /// A no-op if no file was ever opened (e.g. 0 records written) or already closed.
    pub(super) async fn close(&mut self) {
        let Some(mut part) = self.part.take() else {
            return;
        };
        let call_id = self.call_id.clone();
        let res = tokio::task::spawn_blocking(move || part.flush_and_publish()).await;
        match res {
            Ok(Ok(_published)) => {}
            Ok(Err(e)) => {
                tracing::warn!(
                    call_id = %call_id,
                    error = %e,
                    "could not publish results file; leaving it as .part"
                );
            }
            Err(e) => {
                tracing::warn!(
                    call_id = %call_id,
                    error = %e,
                    "results file publish task failed; leaving it as .part"
                );
            }
        }
    }
}

impl Drop for DirWriter {
    /// If the writer task was aborted (`FINISH_TIMEOUT` or `drain_deadline`) while idle
    /// between writes, hand the armed `PartFile` off to the blocking pool so it flushes
    /// and publishes without blocking a Tokio worker thread. If dropped while a blocking
    /// write or close is in flight, `self.part` is `None` and the blocking task's own
    /// `PartFile` publishes when dropped there.
    fn drop(&mut self) {
        if let Some(part) = self.part.take() {
            match tokio::runtime::Handle::try_current() {
                Ok(rt) => {
                    rt.spawn_blocking(move || drop(part));
                }
                Err(_) => drop(part),
            }
        }
    }
}

fn write_line(
    part: Option<PartFile>,
    dir: &Path,
    final_name: &str,
    fsync: bool,
    call_id: String,
    prev_bytes: usize,
    line: &[u8],
) -> (Option<PartFile>, Result<usize>) {
    let mut newly_claimed = false;
    let mut part = match part {
        Some(mut p) => {
            if p.file.is_none() {
                match std::fs::OpenOptions::new().append(true).open(&p.part_path) {
                    Ok(f) => p.file = Some(f),
                    Err(e) => {
                        let err = anyhow::Error::new(e)
                            .context(format!("reopening results file {}", p.part_path.display()));
                        return (Some(p), Err(err));
                    }
                }
            }
            p
        }
        None => {
            let (part_path, final_path, file) = match claim_part(dir, final_name) {
                Ok(claimed) => claimed,
                Err(e) => return (None, Err(e)),
            };
            newly_claimed = true;
            PartFile {
                file: Some(file),
                part_path,
                final_path,
                // Stay disarmed until the first record actually lands so an error on the
                // very first write never publishes an empty file.
                publish: false,
                fsync,
                call_id,
            }
        }
    };

    // Assemble line + '\n' into one buffer so each record is handed to the kernel as one
    // `write(2)` call.
    let mut buf = Vec::with_capacity(line.len() + 1);
    buf.extend_from_slice(line);
    buf.push(b'\n');

    let write_res = {
        let file = part.file.as_mut().expect("file was opened above");
        file.write_all(&buf)
            .and_then(|()| file.flush())
            .with_context(|| format!("writing results file {}", part.part_path.display()))
    };

    match write_res {
        Ok(()) => {
            part.publish = true;
            (Some(part), Ok(buf.len()))
        }
        Err(e) => {
            // Roll back any partial write before dropping the handle so the `.part` file
            // only ever contains complete NDJSON lines.
            if let Some(file) = part.file.take() {
                let _ = file.set_len(prev_bytes as u64);
            }
            if newly_claimed {
                // First write failed with 0 bytes committed: remove the empty `.part` so
                // a retry can claim the plain name and we never publish an empty file.
                part.publish = false;
                let _ = std::fs::remove_file(&part.part_path);
                (None, Err(e))
            } else {
                // Earlier records are intact; keep `part` armed (with `file: None`) so
                // the next write reopens for append and close/drop still publishes it.
                (Some(part), Err(e))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::file::PART_SUFFIX;
    use std::time::{Duration, Instant};

    fn meta(call_id: &str) -> SessionMeta {
        SessionMeta::from_text(&format!(r#"{{"call_id":"{call_id}"}}"#))
    }

    fn cfg_for(dir: &Path, fsync: bool, max_file_bytes: usize) -> DirConfig {
        DirConfig {
            dir: dir.to_str().unwrap().into(),
            filename_template: "{call_id}.ndjson".into(),
            fsync,
            max_file_bytes,
        }
    }

    async fn wait_for_path(path: &Path) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !path.exists() {
            assert!(
                Instant::now() < deadline,
                "{} never appeared",
                path.display()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn writes_to_part_while_live_and_publishes_on_close() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = DirWriter::new(&cfg_for(dir.path(), false, 0), &meta("c1"));

        let final_path = dir.path().join("c1.ndjson");
        let part_path = dir.path().join(format!("c1.ndjson{PART_SUFFIX}"));

        // Lazy creation: nothing on disk before the first write.
        assert!(!final_path.exists());
        assert!(!part_path.exists());

        w.write(
            &Bytes::from_static(br#"{"event":"session.start"}"#),
            "session.start",
        )
        .await
        .unwrap();
        w.write(
            &Bytes::from_static(br#"{"event":"transcript.final","text":"hi"}"#),
            "transcript.final",
        )
        .await
        .unwrap();

        // Still live: only `.part` exists and holds both complete lines.
        assert!(!final_path.exists());
        assert!(part_path.exists());
        assert_eq!(
            std::fs::read_to_string(&part_path).unwrap(),
            "{\"event\":\"session.start\"}\n{\"event\":\"transcript.final\",\"text\":\"hi\"}\n"
        );

        w.write(
            &Bytes::from_static(br#"{"event":"session.end","dropped_results":0}"#),
            "session.end",
        )
        .await
        .unwrap();
        w.close().await;
        w.close().await; // second close is a no-op

        assert!(!part_path.exists());
        assert_eq!(
            std::fs::read_to_string(&final_path).unwrap(),
            "{\"event\":\"session.start\"}\n{\"event\":\"transcript.final\",\"text\":\"hi\"}\n{\"event\":\"session.end\",\"dropped_results\":0}\n"
        );
    }

    #[tokio::test]
    async fn zero_records_written_creates_no_file() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = DirWriter::new(&cfg_for(dir.path(), false, 0), &meta("empty"));
        w.close().await;
        drop(w);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn enforces_max_file_bytes_and_still_allows_session_end() {
        let dir = tempfile::tempdir().unwrap();
        let start = Bytes::from_static(br#"{"event":"session.start"}"#); // 25 + 1 = 26 bytes
        let f1 = Bytes::from_static(br#"{"event":"transcript.final","text":"one"}"#); // 41 + 1 = 42 bytes
        let f2 = Bytes::from_static(br#"{"event":"transcript.final","text":"two-longer"}"#); // 48 + 1 = 49 bytes
        let f3 = Bytes::from_static(br#"{"event":"transcript.final","text":"a"}"#); // 39 + 1 = 40 bytes
        let end = Bytes::from_static(br#"{"event":"session.end","dropped_results":2}"#);

        // Exact cap for start + f1 = 68 bytes.
        let mut w = DirWriter::new(&cfg_for(dir.path(), false, 68), &meta("capped"));
        w.write(&start, "session.start").await.unwrap();
        w.write(&f1, "transcript.final").await.unwrap();

        let (reason, _) = w.write(&f2, "transcript.final").await.unwrap_err();
        assert_eq!(reason, "file_limit");
        // Even a shorter later record stays capped once the limit is reached.
        let (reason, _) = w.write(&f3, "transcript.final").await.unwrap_err();
        assert_eq!(reason, "file_limit");

        // `session.end` is always allowed so the call boundary and `dropped_results` land.
        w.write(&end, "session.end").await.unwrap();
        w.close().await;

        let content = std::fs::read_to_string(dir.path().join("capped.ndjson")).unwrap();
        let lines: Vec<&str> = content.lines().collect();
        assert_eq!(lines.len(), 3);
        assert_eq!(lines[0], std::str::from_utf8(&start).unwrap());
        assert_eq!(lines[1], std::str::from_utf8(&f1).unwrap());
        assert_eq!(lines[2], std::str::from_utf8(&end).unwrap());
    }

    #[tokio::test]
    async fn max_file_bytes_zero_means_unlimited() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = DirWriter::new(&cfg_for(dir.path(), false, 0), &meta("unlimited"));
        for i in 0..50 {
            let line = Bytes::from(format!(r#"{{"i":{i}}}"#));
            w.write(&line, "transcript.final").await.unwrap();
        }
        w.close().await;
        let lines = std::fs::read_to_string(dir.path().join("unlimited.ndjson"))
            .unwrap()
            .lines()
            .count();
        assert_eq!(lines, 50);
    }

    #[tokio::test]
    async fn concurrent_writers_sharing_call_id_do_not_clobber() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = cfg_for(dir.path(), false, 0);
        let m = meta("dup");

        let mut a = DirWriter::new(&cfg, &m);
        let mut b = DirWriter::new(&cfg, &m);

        a.write(
            &Bytes::from_static(br#"{"from":"a","n":1}"#),
            "transcript.final",
        )
        .await
        .unwrap();
        b.write(
            &Bytes::from_static(br#"{"from":"b","n":1}"#),
            "transcript.final",
        )
        .await
        .unwrap();
        a.write(
            &Bytes::from_static(br#"{"from":"a","n":2}"#),
            "transcript.final",
        )
        .await
        .unwrap();
        b.write(
            &Bytes::from_static(br#"{"from":"b","n":2}"#),
            "transcript.final",
        )
        .await
        .unwrap();

        a.close().await;
        b.close().await;

        let mut files: Vec<PathBuf> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        files.sort();
        assert_eq!(files.len(), 2, "two distinct published files: {files:?}");
        for f in &files {
            assert_eq!(f.extension().and_then(|e| e.to_str()), Some("ndjson"));
            assert!(!f.to_string_lossy().ends_with(PART_SUFFIX));
        }

        let mut contents: Vec<String> = files
            .iter()
            .map(|f| std::fs::read_to_string(f).unwrap())
            .collect();
        contents.sort();
        assert_eq!(
            contents,
            [
                "{\"from\":\"a\",\"n\":1}\n{\"from\":\"a\",\"n\":2}\n",
                "{\"from\":\"b\",\"n\":1}\n{\"from\":\"b\",\"n\":2}\n",
            ]
        );
    }

    #[tokio::test]
    async fn fsync_true_publishes_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = DirWriter::new(&cfg_for(dir.path(), true, 0), &meta("synced"));
        w.write(
            &Bytes::from_static(br#"{"event":"session.start"}"#),
            "session.start",
        )
        .await
        .unwrap();
        w.write(
            &Bytes::from_static(br#"{"event":"session.end"}"#),
            "session.end",
        )
        .await
        .unwrap();
        w.close().await;

        let final_path = dir.path().join("synced.ndjson");
        assert!(final_path.exists());
        assert!(!dir.path().join("synced.ndjson.part").exists());
        assert_eq!(
            std::fs::read_to_string(&final_path)
                .unwrap()
                .lines()
                .count(),
            2
        );
    }

    #[tokio::test]
    async fn missing_output_dir_returns_write_failed() {
        let missing = tempfile::tempdir().unwrap().path().join("does-not-exist");
        let mut w = DirWriter::new(&cfg_for(&missing, false, 0), &meta("c1"));
        let (reason, err) = w
            .write(
                &Bytes::from_static(br#"{"event":"session.start"}"#),
                "session.start",
            )
            .await
            .unwrap_err();
        assert_eq!(reason, "write_failed");
        assert!(err.to_string().contains("does not exist"), "{err}");
        w.close().await;
        assert!(!missing.exists());
    }

    #[tokio::test]
    async fn dropping_writer_between_writes_publishes_part_via_blocking_pool() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = DirWriter::new(&cfg_for(dir.path(), false, 0), &meta("dropped"));
        w.write(
            &Bytes::from_static(br#"{"event":"session.start"}"#),
            "session.start",
        )
        .await
        .unwrap();
        w.write(
            &Bytes::from_static(br#"{"event":"transcript.final","text":"ok"}"#),
            "transcript.final",
        )
        .await
        .unwrap();
        drop(w);

        let final_path = dir.path().join("dropped.ndjson");
        wait_for_path(&final_path).await;
        assert!(!dir.path().join("dropped.ndjson.part").exists());
        assert_eq!(
            std::fs::read_to_string(&final_path).unwrap(),
            "{\"event\":\"session.start\"}\n{\"event\":\"transcript.final\",\"text\":\"ok\"}\n"
        );
    }

    #[tokio::test]
    async fn aborting_writer_task_mid_writes_still_publishes_valid_ndjson() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = cfg_for(dir.path(), false, 0);
        let task = tokio::spawn(async move {
            let mut w = DirWriter::new(&cfg, &meta("aborted"));
            let mut i = 0u64;
            loop {
                let line = Bytes::from(format!(r#"{{"i":{i}}}"#));
                w.write(&line, "transcript.final").await.unwrap();
                i += 1;
                tokio::task::yield_now().await;
            }
        });

        // Wait until at least one record is on disk before aborting.
        let part_path = dir.path().join("aborted.ndjson.part");
        wait_for_path(&part_path).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        task.abort();
        let _ = task.await;

        let final_path = dir.path().join("aborted.ndjson");
        wait_for_path(&final_path).await;
        let deadline = Instant::now() + Duration::from_secs(5);
        while part_path.exists() {
            assert!(Instant::now() < deadline, ".part was not removed");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        let content = std::fs::read_to_string(&final_path).unwrap();
        let lines: Vec<serde_json::Value> = content
            .lines()
            .map(|l| serde_json::from_str(l).expect("every line must be valid JSON"))
            .collect();
        assert!(!lines.is_empty());
        for (idx, line) in lines.iter().enumerate() {
            assert_eq!(line["i"], idx as u64);
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn write_error_preserves_prior_records_and_reopens_on_next_write() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = DirWriter::new(&cfg_for(dir.path(), false, 0), &meta("recover"));
        w.write(&Bytes::from_static(br#"{"n":1}"#), "transcript.final")
            .await
            .unwrap();

        // Swap the open fd with `/dev/full` to simulate a transient ENOSPC.
        let full = std::fs::OpenOptions::new()
            .write(true)
            .open("/dev/full")
            .unwrap();
        w.part.as_mut().unwrap().file = Some(full);

        let (reason, _) = w
            .write(&Bytes::from_static(br#"{"n":2}"#), "transcript.final")
            .await
            .unwrap_err();
        assert_eq!(reason, "write_failed");
        assert!(
            w.part.as_ref().unwrap().file.is_none(),
            "failed handle is dropped so the next write reopens the .part"
        );

        // Next write reopens the real `.part` for append and succeeds.
        w.write(&Bytes::from_static(br#"{"n":3}"#), "session.end")
            .await
            .unwrap();
        w.close().await;

        let content = std::fs::read_to_string(dir.path().join("recover.ndjson")).unwrap();
        assert_eq!(content, "{\"n\":1}\n{\"n\":3}\n");
    }

    #[tokio::test]
    async fn filename_template_uses_recording_id_and_blocks_traversal() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = DirConfig {
            dir: dir.path().to_str().unwrap().into(),
            filename_template: "{recording_id}.ndjson".into(),
            fsync: false,
            max_file_bytes: 0,
        };
        let m = SessionMeta::from_text(r#"{"call_id":"../../evil","recording_id":"../rec-9"}"#);
        let mut w = DirWriter::new(&cfg, &m);
        w.write(&Bytes::from_static(br#"{"ok":true}"#), "transcript.final")
            .await
            .unwrap();
        w.close().await;

        let files: Vec<PathBuf> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        assert_eq!(files.len(), 1);
        assert!(files[0].starts_with(dir.path()));
        assert_eq!(
            files[0].extension().and_then(|e| e.to_str()),
            Some("ndjson")
        );
    }
}
