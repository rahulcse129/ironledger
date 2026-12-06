//! Criterion micro-benchmarks for `il-storage`.
#![allow(missing_docs)]

use bytes::Bytes;
use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use il_storage::fs::LocalFsStorage;
use il_storage::wal::FsyncPolicy;
use il_storage::{LsmConfig, LsmEngine, WriteOp};

fn bench_put_batch(c: &mut Criterion) {
    let mut group = c.benchmark_group("lsm_write_batch");
    for batch_size in [1usize, 100] {
        group.throughput(Throughput::Elements(batch_size as u64));
        group.bench_with_input(
            BenchmarkId::from_parameter(batch_size),
            &batch_size,
            |b, &sz| {
                let dir = tempfile::tempdir().unwrap();
                let cfg = LsmConfig {
                    fsync_policy: FsyncPolicy::Never,
                    ..LsmConfig::default()
                };
                let mut engine =
                    LsmEngine::open(LocalFsStorage::open(dir.path()).unwrap(), cfg).unwrap();
                let mut counter = 0u64;
                b.iter(|| {
                    let ops: Vec<WriteOp> = (0..sz)
                        .map(|_| {
                            counter += 1;
                            WriteOp::Put {
                                key: Bytes::from(counter.to_be_bytes().to_vec()),
                                value: Bytes::from_static(&[0x42; 128]),
                            }
                        })
                        .collect();
                    engine.write_batch(black_box(&ops)).unwrap();
                });
            },
        );
    }
    group.finish();
}

fn bench_point_get(c: &mut Criterion) {
    let dir = tempfile::tempdir().unwrap();
    let cfg = LsmConfig {
        memtable_flush_bytes: 16 * 1024,
        fsync_policy: FsyncPolicy::Never,
        ..LsmConfig::default()
    };
    let mut engine = LsmEngine::open(LocalFsStorage::open(dir.path()).unwrap(), cfg).unwrap();
    for i in 0..5_000u64 {
        engine
            .put(i.to_be_bytes().to_vec(), vec![0x55; 128])
            .unwrap();
    }
    engine.flush().unwrap();

    c.bench_function("lsm_point_get_hit", |b| {
        let mut i = 0u64;
        b.iter(|| {
            i = (i + 1) % 5_000;
            black_box(engine.get(&i.to_be_bytes()).unwrap());
        });
    });

    c.bench_function("lsm_point_get_miss_bloom", |b| {
        let mut i = 10_000u64;
        b.iter(|| {
            i += 1;
            black_box(engine.get(&i.to_be_bytes()).unwrap());
        });
    });
}

criterion_group!(benches, bench_put_batch, bench_point_get);
criterion_main!(benches);
