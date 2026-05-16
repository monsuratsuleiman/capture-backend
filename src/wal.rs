//! Write-Ahead-Log backend. Captures append to an in-memory segment buffer
//! (~1-5µs hot path, no syscall, no `unsafe`); a background task persists and
//! uploads sealed segments to GCS and indexes them in PostgreSQL.
//!
//! Gated behind the `wal` feature.
//!
//! ## Durability
//!
//! Segments live in a heap buffer while *active*. They are written to disk
//! only when **sealed** (on rotation or `flush()`), then uploaded and removed.
//! Consequences:
//! - Sealed segments survive a process crash (they are on disk) and are
//!   recovered on the next startup.
//! - The current **un-sealed** segment is in memory only: a hard process
//!   crash (panic/SIGKILL/OOM) loses it — bounded by `segment_size`.
//! - `flush()` seals + persists everything, so graceful shutdown loses
//!   nothing.
//!
//! This is the safe (no-`unsafe`) trade vs. a memory-mapped file, which would
//! also recover the un-sealed window. See `openspec/specs/wal/spec.md`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use google_cloud_storage::client::Client as GcsClient;
use parking_lot::{Mutex, RwLock};
use tokio::sync::{mpsc, oneshot};

use crate::backend::CaptureBackend;
use crate::db::{self, DatabaseConnection};
use crate::metadata::CaptureMetadata;
use crate::storage_index as si;
use crate::types::{
    CaptureError, CaptureQuery, CaptureRef, CaptureResult, CaptureStats, ExecutionCapture,
};

/// Entry header: 4-byte little-endian length + 4-byte little-endian CRC32.
const HEADER_LEN: usize = 8;

#[derive(Default)]
struct WalStats {
    total_captured: AtomicU64,
    total_bytes: AtomicU64,
    captures_pending: AtomicU64,
    captures_failed: AtomicU64,
}

/// GCS + PostgreSQL targets. Absent for the local/bench constructor.
#[derive(Clone)]
struct Remote {
    gcs_client: GcsClient,
    gcs_bucket: String,
    gcs_prefix: String,
    db: DatabaseConnection,
}

/// An active segment held entirely in memory until sealed.
struct WalSegment {
    #[allow(dead_code)]
    id: u64,
    path: PathBuf,
    buf: Vec<u8>,
    position: usize,
}

enum UploadMsg {
    Segment(PathBuf),
    /// Flush barrier: the uploader replies once everything queued before it
    /// has been processed (FIFO channel ⇒ ordered).
    Barrier(oneshot::Sender<()>),
}

pub struct WalCapture {
    wal_directory: PathBuf,
    segment_size: usize,
    current_segment: Mutex<WalSegment>,
    segment_counter: AtomicU64,
    remote: Option<Remote>,
    pending_index: Arc<RwLock<HashMap<String, ExecutionCapture>>>,
    upload_tx: mpsc::UnboundedSender<UploadMsg>,
    stats: Arc<WalStats>,
}

fn segment_filename(id: u64) -> String {
    format!("segment_{id:08}.wal")
}

/// Allocate a fresh in-memory segment. No filesystem I/O — the file is only
/// written when the segment is sealed.
fn create_segment(dir: &Path, id: u64, size: usize) -> WalSegment {
    WalSegment {
        id,
        path: dir.join(segment_filename(id)),
        buf: vec![0u8; size],
        position: 0,
    }
}

/// Read a little-endian u32 at `off` (caller guarantees `off + 4 <= len`).
fn read_u32(bytes: &[u8], off: usize) -> u32 {
    let mut b = [0u8; 4];
    b.copy_from_slice(&bytes[off..off + 4]);
    u32::from_le_bytes(b)
}

/// Iterate the valid `(execution_id, raw_bytes, capture)` entries in a sealed
/// segment file. Stops at end-of-data / partial trailing entry; skips CRC
/// mismatches.
fn read_segment_entries(path: &Path) -> Vec<(String, Vec<u8>, ExecutionCapture)> {
    let bytes = match std::fs::read(path) {
        Ok(b) => b,
        Err(e) => {
            eprintln!("warning: WAL cannot read segment {}: {e}", path.display());
            return Vec::new();
        }
    };

    let mut out = Vec::new();
    let mut pos = 0;
    while pos + HEADER_LEN <= bytes.len() {
        let len = read_u32(&bytes, pos) as usize;
        if len == 0 {
            break; // defensive: zero-filled region = no more entries
        }
        let crc = read_u32(&bytes, pos + 4);
        let data_start = pos + HEADER_LEN;
        let data_end = data_start + len;
        if data_end > bytes.len() {
            break; // partial trailing entry (crash mid-write)
        }
        let data = &bytes[data_start..data_end];
        if crc32fast::hash(data) != crc {
            eprintln!(
                "warning: WAL skipping entry with bad CRC in {}",
                path.display()
            );
            pos = data_end;
            continue;
        }
        match bincode::deserialize::<ExecutionCapture>(data) {
            Ok(cap) => out.push((cap.execution_id.clone(), data.to_vec(), cap)),
            Err(e) => eprintln!(
                "warning: WAL skipping undeserializable entry in {}: {e}",
                path.display()
            ),
        }
        pos = data_end;
    }
    out
}

async fn upload_one(remote: &Remote, raw: &[u8], cap: &ExecutionCapture) -> CaptureResult<()> {
    let storage_path = si::build_storage_path(&remote.gcs_prefix, cap.timestamp, &cap.execution_id);
    si::gcs_upload(
        &remote.gcs_client,
        &remote.gcs_bucket,
        &storage_path,
        raw.to_vec(),
    )
    .await?;
    db::pg_insert_index(&remote.db, cap, &storage_path).await
}

async fn process_segment(
    path: &Path,
    remote: &Option<Remote>,
    pending_index: &RwLock<HashMap<String, ExecutionCapture>>,
    stats: &WalStats,
) {
    let entries = read_segment_entries(path);

    for (id, raw, cap) in &entries {
        if let Some(remote) = remote {
            // Retry with exponential backoff; never give up the segment.
            let mut delay = Duration::from_millis(50);
            loop {
                match upload_one(remote, raw, cap).await {
                    Ok(()) => break,
                    Err(e) => {
                        stats.captures_failed.fetch_add(1, Ordering::Relaxed);
                        eprintln!(
                            "warning: WAL upload of {id} failed ({e}); retrying in {delay:?}"
                        );
                        tokio::time::sleep(delay).await;
                        delay = (delay * 2).min(Duration::from_secs(30));
                    }
                }
            }
        }
        // Remove from pending once durable (or immediately if no remote).
        if pending_index.write().remove(id).is_some() {
            stats.captures_pending.fetch_sub(1, Ordering::Relaxed);
        }
    }

    // All entries durable → safe to delete the local segment.
    if let Err(e) = std::fs::remove_file(path) {
        eprintln!(
            "warning: WAL could not delete uploaded segment {}: {e}",
            path.display()
        );
    }
}

async fn uploader_task(
    mut rx: mpsc::UnboundedReceiver<UploadMsg>,
    remote: Option<Remote>,
    pending_index: Arc<RwLock<HashMap<String, ExecutionCapture>>>,
    stats: Arc<WalStats>,
) {
    while let Some(msg) = rx.recv().await {
        match msg {
            UploadMsg::Segment(path) => {
                process_segment(&path, &remote, &pending_index, &stats).await;
            }
            UploadMsg::Barrier(reply) => {
                let _ = reply.send(());
            }
        }
    }
}

impl WalCapture {
    /// `db` is injected — build it via the ecosystem `rust-database` factory
    /// (or [`crate::db::connect`] until that is wired in).
    pub async fn new(
        wal_directory: PathBuf,
        segment_size: usize,
        gcs_bucket: String,
        gcs_prefix: String,
        db: DatabaseConnection,
    ) -> CaptureResult<Self> {
        let remote = Remote {
            gcs_client: si::build_gcs_client().await?,
            gcs_bucket,
            gcs_prefix,
            db,
        };
        Self::build(wal_directory, segment_size, Some(remote))
    }

    /// Local-only constructor (no GCS/PostgreSQL): sealed segments are drained
    /// and deleted, pending entries cleared. Intended for benchmarks/tests
    /// where the hot path (buffer append + pending index) is what matters.
    ///
    /// Must be called within a Tokio runtime context (spawns the uploader
    /// task). `new()` is `async` so this is only a concern for `new_local`.
    pub fn new_local(wal_directory: PathBuf, segment_size: usize) -> CaptureResult<Self> {
        Self::build(wal_directory, segment_size, None)
    }

    fn build(
        wal_directory: PathBuf,
        segment_size: usize,
        remote: Option<Remote>,
    ) -> CaptureResult<Self> {
        std::fs::create_dir_all(&wal_directory)
            .map_err(|e| CaptureError::Storage(format!("create wal dir: {e}")))?;

        // Recover existing (sealed) segment files: queue oldest-first.
        let mut existing: Vec<(u64, PathBuf)> = Vec::new();
        if let Ok(rd) = std::fs::read_dir(&wal_directory) {
            for entry in rd.flatten() {
                let p = entry.path();
                if let Some(num) = p
                    .file_name()
                    .and_then(|n| n.to_str())
                    .and_then(|n| n.strip_prefix("segment_"))
                    .and_then(|s| s.strip_suffix(".wal"))
                {
                    if let Ok(id) = num.parse::<u64>() {
                        existing.push((id, p.clone()));
                    }
                }
            }
        }
        existing.sort_by_key(|(id, _)| *id);
        let next_id = existing.last().map(|(id, _)| id + 1).unwrap_or(0);

        let pending_index = Arc::new(RwLock::new(HashMap::new()));
        let stats = Arc::new(WalStats::default());
        let (upload_tx, upload_rx) = mpsc::unbounded_channel::<UploadMsg>();

        tokio::spawn(uploader_task(
            upload_rx,
            remote.clone(),
            Arc::clone(&pending_index),
            Arc::clone(&stats),
        ));

        for (_, path) in &existing {
            let _ = upload_tx.send(UploadMsg::Segment(path.clone()));
        }

        let current_segment = create_segment(&wal_directory, next_id, segment_size);

        Ok(Self {
            wal_directory,
            segment_size,
            current_segment: Mutex::new(current_segment),
            segment_counter: AtomicU64::new(next_id),
            remote,
            pending_index,
            upload_tx,
            stats,
        })
    }

    /// Persist `seg` to its file and queue it; replace with a fresh segment.
    /// Caller holds the `current_segment` lock. The `std::fs::write` is a
    /// syscall, but rotation is rare (every `segment_size` bytes) — the common
    /// `capture()` path stays syscall-free.
    fn rotate(&self, seg: &mut WalSegment) -> CaptureResult<()> {
        std::fs::write(&seg.path, &seg.buf[..seg.position])
            .map_err(|e| CaptureError::Storage(format!("seal segment: {e}")))?;
        let sealed_path = seg.path.clone();
        let new_id = self.segment_counter.fetch_add(1, Ordering::SeqCst) + 1;
        *seg = create_segment(&self.wal_directory, new_id, self.segment_size);
        let _ = self.upload_tx.send(UploadMsg::Segment(sealed_path));
        Ok(())
    }
}

#[async_trait]
impl CaptureBackend for WalCapture {
    async fn capture(
        &self,
        payload: Vec<u8>,
        metadata: &dyn CaptureMetadata,
    ) -> CaptureResult<String> {
        let execution_id = uuid::Uuid::new_v4().to_string();
        let payload_len = payload.len() as u64;
        let capture = ExecutionCapture {
            execution_id: execution_id.clone(),
            timestamp: Utc::now(),
            operation_type: metadata.operation_type().to_string(),
            version: metadata.version(),
            payload,
            metadata: metadata.to_map(),
        };
        let data =
            bincode::serialize(&capture).map_err(|e| CaptureError::Serialization(e.to_string()))?;
        let crc = crc32fast::hash(&data);
        let entry_len = HEADER_LEN + data.len();

        if entry_len > self.segment_size {
            return Err(CaptureError::Storage(format!(
                "entry ({entry_len} bytes) exceeds segment_size ({})",
                self.segment_size
            )));
        }

        {
            let mut seg = self.current_segment.lock();
            if seg.position + entry_len > self.segment_size {
                self.rotate(&mut seg)?;
            }
            let p = seg.position;
            seg.buf[p..p + 4].copy_from_slice(&(data.len() as u32).to_le_bytes());
            seg.buf[p + 4..p + 8].copy_from_slice(&crc.to_le_bytes());
            seg.buf[p + 8..p + entry_len].copy_from_slice(&data);
            seg.position += entry_len;
        }

        self.pending_index
            .write()
            .insert(execution_id.clone(), capture);
        self.stats.total_captured.fetch_add(1, Ordering::Relaxed);
        self.stats
            .total_bytes
            .fetch_add(payload_len, Ordering::Relaxed);
        self.stats.captures_pending.fetch_add(1, Ordering::Relaxed);

        Ok(execution_id)
    }

    async fn query(&self, filter: CaptureQuery) -> CaptureResult<Vec<CaptureRef>> {
        // Only indexed (uploaded) captures; pending are intentionally excluded.
        match &self.remote {
            Some(r) => db::pg_query(&r.db, &filter).await,
            None => Ok(Vec::new()),
        }
    }

    async fn fetch(&self, execution_id: &str) -> CaptureResult<ExecutionCapture> {
        if let Some(cap) = self.pending_index.read().get(execution_id) {
            return Ok(cap.clone());
        }
        let Some(remote) = &self.remote else {
            return Err(CaptureError::NotFound(execution_id.to_string()));
        };
        let storage_path = db::pg_lookup_storage_path(&remote.db, execution_id)
            .await?
            .ok_or_else(|| CaptureError::NotFound(execution_id.to_string()))?;
        let data = si::gcs_download(&remote.gcs_client, &remote.gcs_bucket, &storage_path).await?;
        bincode::deserialize(&data).map_err(|e| CaptureError::Serialization(e.to_string()))
    }

    fn stats(&self) -> CaptureStats {
        CaptureStats {
            total_captured: self.stats.total_captured.load(Ordering::Relaxed),
            total_bytes: self.stats.total_bytes.load(Ordering::Relaxed),
            captures_pending: self.stats.captures_pending.load(Ordering::Relaxed),
            captures_failed: self.stats.captures_failed.load(Ordering::Relaxed),
        }
    }

    async fn flush(&self) -> CaptureResult<()> {
        // Seal the active segment (persist + queue) if it holds anything.
        {
            let mut seg = self.current_segment.lock();
            if seg.position > 0 {
                self.rotate(&mut seg)?;
            }
        }
        // Wait for the uploader to drain everything queued so far.
        let (tx, rx) = oneshot::channel();
        self.upload_tx
            .send(UploadMsg::Barrier(tx))
            .map_err(|_| CaptureError::Unavailable("uploader stopped".into()))?;
        rx.await
            .map_err(|_| CaptureError::Unavailable("uploader dropped barrier".into()))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp_dir() -> PathBuf {
        let d = std::env::temp_dir().join(format!("wal-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[derive(Default)]
    struct Meta;
    impl CaptureMetadata for Meta {
        fn operation_type(&self) -> &str {
            "test"
        }
        fn version(&self) -> crate::types::Version {
            crate::types::Version {
                lib_version: "1.0".into(),
                orchestrator_version: "1.0".into(),
            }
        }
        fn to_map(&self) -> HashMap<String, String> {
            HashMap::new()
        }
    }

    #[tokio::test]
    async fn capture_then_fetch_from_pending() {
        let dir = tmp_dir();
        let wal = WalCapture::new_local(dir.clone(), 1 << 16).unwrap();
        let id = wal.capture(b"hello".to_vec(), &Meta).await.unwrap();
        let got = wal.fetch(&id).await.unwrap();
        assert_eq!(got.payload, b"hello");
        assert_eq!(wal.stats().captures_pending, 1);
        assert_eq!(wal.stats().total_captured, 1);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn segment_rotates_when_full() {
        let dir = tmp_dir();
        let wal = WalCapture::new_local(dir.clone(), 256).unwrap();
        let mut ids = Vec::new();
        for _ in 0..8 {
            ids.push(wal.capture(vec![7u8; 32], &Meta).await.unwrap());
        }
        assert!(wal.segment_counter.load(Ordering::SeqCst) >= 1);
        let last = ids.last().unwrap();
        assert!(wal.fetch(last).await.is_ok());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn entry_too_big_errors() {
        let dir = tmp_dir();
        let wal = WalCapture::new_local(dir.clone(), 64).unwrap();
        let err = wal.capture(vec![0u8; 1024], &Meta).await.unwrap_err();
        assert!(matches!(err, CaptureError::Storage(_)));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn flush_local_seals_and_clears_pending() {
        let dir = tmp_dir();
        let wal = WalCapture::new_local(dir.clone(), 1 << 16).unwrap();
        wal.capture(b"a".to_vec(), &Meta).await.unwrap();
        wal.capture(b"b".to_vec(), &Meta).await.unwrap();
        wal.flush().await.unwrap();
        assert_eq!(wal.stats().captures_pending, 0);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn segment_filename_is_zero_padded() {
        assert_eq!(segment_filename(0), "segment_00000000.wal");
        assert_eq!(segment_filename(42), "segment_00000042.wal");
    }

    #[test]
    fn read_entries_skips_bad_crc_and_stops_at_zero() {
        let dir = tmp_dir();
        let path = dir.join("segment_00000000.wal");
        let cap = ExecutionCapture {
            execution_id: "x".into(),
            timestamp: Utc::now(),
            operation_type: "t".into(),
            version: crate::types::Version {
                lib_version: "1".into(),
                orchestrator_version: "1".into(),
            },
            payload: vec![1, 2, 3],
            metadata: HashMap::new(),
        };
        let data = bincode::serialize(&cap).unwrap();
        let mut buf = Vec::new();
        buf.extend_from_slice(&(data.len() as u32).to_le_bytes());
        buf.extend_from_slice(&crc32fast::hash(&data).to_le_bytes());
        buf.extend_from_slice(&data);
        // bad entry: correct length, wrong crc
        buf.extend_from_slice(&(data.len() as u32).to_le_bytes());
        buf.extend_from_slice(&0u32.to_le_bytes());
        buf.extend_from_slice(&data);
        // zero tail
        buf.extend_from_slice(&[0u8; 16]);
        std::fs::write(&path, &buf).unwrap();

        let entries = read_segment_entries(&path);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].0, "x");
        std::fs::remove_dir_all(&dir).ok();
    }
}
