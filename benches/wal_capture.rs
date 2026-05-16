//! Capture-latency benchmark for the WAL backend.
//!
//! Target (per the wal spec): ~1-5µs per `capture()` on the hot path
//! (in-memory segment append + pending-index insert). Uses the local
//! constructor so the benchmark needs no GCS/PostgreSQL/Docker.
//!
//! Run: `cargo bench --features wal`

// Benchmarks are a separate crate (not "tests" to clippy); ergonomic
// unwrap/expect is fine in bench scaffolding.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::HashMap;

use capture::{CaptureBackend, CaptureMetadata, WalCapture};
use criterion::{criterion_group, criterion_main, Criterion};

struct BenchMeta;
impl CaptureMetadata for BenchMeta {
    fn operation_type(&self) -> &str {
        "bench"
    }
    fn version(&self) -> capture::Version {
        capture::Version {
            lib_version: "1.0".into(),
            orchestrator_version: "1.0".into(),
        }
    }
    fn to_map(&self) -> HashMap<String, String> {
        HashMap::new()
    }
}

fn bench_capture(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("wal-bench-{nanos}"));

    // new_local spawns the (no-op) uploader task → needs runtime context.
    let _guard = rt.enter();
    // 256 MiB segment so rotation never happens during the run.
    let wal = WalCapture::new_local(dir.clone(), 256 * 1024 * 1024).unwrap();
    let payload = vec![0u8; 64];

    c.bench_function("wal_capture_64b", |b| {
        b.to_async(&rt).iter(|| {
            let p = payload.clone();
            async {
                wal.capture(p, &BenchMeta).await.unwrap();
            }
        });
    });

    drop(wal);
    std::fs::remove_dir_all(&dir).ok();
}

criterion_group!(benches, bench_capture);
criterion_main!(benches);
