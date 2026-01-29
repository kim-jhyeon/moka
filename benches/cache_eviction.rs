//! Benchmarks for cache eviction performance.
//!
//! This module mirrors Caffeine's EvictionBenchmark, measuring throughput when
//! the cache is under constant eviction pressure (100% eviction rate).

mod bench_util;

use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use moka::future::Cache as FutureCache;
use moka::sync::Cache as SyncCache;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;

/// Number of operations per benchmark iteration.
const OPS_PER_ITERATION: u64 = 10_000;

/// Number of threads/tasks for concurrent eviction benchmarks.
const NUM_THREADS: usize = 8;

/// Cache sizes to benchmark.
/// Testing small to large caches to observe eviction overhead scaling.
const CACHE_SIZES: [u64; 4] = [1, 100, 10_000, 1_000_000];

/// Benchmark sync cache eviction at various cache sizes.
/// Inserts sequential keys to force 100% eviction rate.
fn sync_eviction(c: &mut Criterion) {
    let mut group = c.benchmark_group("sync_eviction");
    group.throughput(Throughput::Elements(OPS_PER_ITERATION));

    for cache_size in CACHE_SIZES {
        group.bench_with_input(
            BenchmarkId::new("size", cache_size),
            &cache_size,
            |b, &cache_size| {
                b.iter(|| {
                    let cache: SyncCache<u64, u64> = SyncCache::new(cache_size);
                    let cache = Arc::new(cache);
                    let ops_per_thread = OPS_PER_ITERATION as usize / NUM_THREADS;
                    let counter = Arc::new(AtomicU64::new(0));

                    let handles: Vec<_> = (0..NUM_THREADS)
                        .map(|_| {
                            let cache = Arc::clone(&cache);
                            let counter = Arc::clone(&counter);

                            thread::spawn(move || {
                                for _ in 0..ops_per_thread {
                                    // Use sequential keys to guarantee eviction
                                    let key = counter.fetch_add(1, Ordering::Relaxed);
                                    cache.insert(key, key);
                                }
                            })
                        })
                        .collect();

                    for handle in handles {
                        handle.join().unwrap();
                    }
                });
            },
        );
    }
    group.finish();
}

/// Benchmark sync cache eviction with single thread.
/// Useful for measuring per-operation eviction overhead without contention.
fn sync_eviction_single_thread(c: &mut Criterion) {
    let mut group = c.benchmark_group("sync_eviction_single_thread");
    group.throughput(Throughput::Elements(OPS_PER_ITERATION));

    for cache_size in CACHE_SIZES {
        group.bench_with_input(
            BenchmarkId::new("size", cache_size),
            &cache_size,
            |b, &cache_size| {
                b.iter(|| {
                    let cache: SyncCache<u64, u64> = SyncCache::new(cache_size);

                    for key in 0..OPS_PER_ITERATION {
                        cache.insert(key, key);
                    }
                });
            },
        );
    }
    group.finish();
}

/// Benchmark async cache eviction at various cache sizes.
/// Inserts sequential keys to force 100% eviction rate.
fn future_eviction(c: &mut Criterion) {
    let mut group = c.benchmark_group("future_eviction");
    group.throughput(Throughput::Elements(OPS_PER_ITERATION));

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .build()
        .unwrap();

    for cache_size in CACHE_SIZES {
        group.bench_with_input(
            BenchmarkId::new("size", cache_size),
            &cache_size,
            |b, &cache_size| {
                b.to_async(&rt).iter(|| async {
                    let cache: FutureCache<u64, u64> = FutureCache::new(cache_size);
                    let cache = Arc::new(cache);
                    let ops_per_task = OPS_PER_ITERATION as usize / NUM_THREADS;
                    let counter = Arc::new(AtomicU64::new(0));

                    let mut handles = Vec::with_capacity(NUM_THREADS);

                    for _ in 0..NUM_THREADS {
                        let cache = Arc::clone(&cache);
                        let counter = Arc::clone(&counter);

                        handles.push(tokio::spawn(async move {
                            for _ in 0..ops_per_task {
                                let key = counter.fetch_add(1, Ordering::Relaxed);
                                cache.insert(key, key).await;
                            }
                        }));
                    }

                    for handle in handles {
                        handle.await.unwrap();
                    }
                });
            },
        );
    }
    group.finish();
}

/// Benchmark async cache eviction with single task.
/// Useful for measuring per-operation eviction overhead without contention.
fn future_eviction_single_task(c: &mut Criterion) {
    let mut group = c.benchmark_group("future_eviction_single_task");
    group.throughput(Throughput::Elements(OPS_PER_ITERATION));

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .build()
        .unwrap();

    for cache_size in CACHE_SIZES {
        group.bench_with_input(
            BenchmarkId::new("size", cache_size),
            &cache_size,
            |b, &cache_size| {
                b.to_async(&rt).iter(|| async {
                    let cache: FutureCache<u64, u64> = FutureCache::new(cache_size);

                    for key in 0..OPS_PER_ITERATION {
                        cache.insert(key, key).await;
                    }
                });
            },
        );
    }
    group.finish();
}

/// Benchmark eviction with weighted entries.
/// Each entry has weight 1, but tests the weigher overhead.
fn sync_eviction_weighted(c: &mut Criterion) {
    let mut group = c.benchmark_group("sync_eviction_weighted");
    group.throughput(Throughput::Elements(OPS_PER_ITERATION));

    for cache_size in CACHE_SIZES {
        group.bench_with_input(
            BenchmarkId::new("size", cache_size),
            &cache_size,
            |b, &cache_size| {
                b.iter(|| {
                    let cache: SyncCache<u64, u64> = SyncCache::builder()
                        .max_capacity(cache_size)
                        .weigher(|_k, _v| 1)
                        .build();
                    let cache = Arc::new(cache);
                    let ops_per_thread = OPS_PER_ITERATION as usize / NUM_THREADS;
                    let counter = Arc::new(AtomicU64::new(0));

                    let handles: Vec<_> = (0..NUM_THREADS)
                        .map(|_| {
                            let cache = Arc::clone(&cache);
                            let counter = Arc::clone(&counter);

                            thread::spawn(move || {
                                for _ in 0..ops_per_thread {
                                    let key = counter.fetch_add(1, Ordering::Relaxed);
                                    cache.insert(key, key);
                                }
                            })
                        })
                        .collect();

                    for handle in handles {
                        handle.join().unwrap();
                    }
                });
            },
        );
    }
    group.finish();
}

criterion_group!(
    benches,
    sync_eviction,
    sync_eviction_single_thread,
    sync_eviction_weighted,
    future_eviction,
    future_eviction_single_task,
);

criterion_main!(benches);
