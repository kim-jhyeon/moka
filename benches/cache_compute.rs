//! Benchmarks for cache compute (get_with) operations.
//!
//! This module mirrors Caffeine's ComputeBenchmark, measuring throughput of
//! atomic compute-if-absent operations under various contention levels.

mod bench_util;

use bench_util::{ScrambledZipfianGenerator, CACHE_SIZE, NUM_KEYS};
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use moka::future::Cache as FutureCache;
use moka::sync::Cache as SyncCache;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;

/// Number of operations per benchmark iteration.
const OPS_PER_ITERATION: u64 = 10_000;

/// A single key used for maximum contention benchmarks.
const CONTENTION_KEY: u64 = 42;

/// Benchmark sync cache get_with with all threads accessing the same key.
/// This represents maximum contention scenario.
fn sync_compute_same_key(c: &mut Criterion) {
    let mut group = c.benchmark_group("sync_compute_same_key");
    group.throughput(Throughput::Elements(OPS_PER_ITERATION));

    for num_threads in [1, 4, 8, 16, 32] {
        group.bench_with_input(
            BenchmarkId::new("threads", num_threads),
            &num_threads,
            |b, &num_threads| {
                b.iter(|| {
                    let cache: SyncCache<u64, u64> = SyncCache::new(CACHE_SIZE);
                    let cache = Arc::new(cache);
                    let ops_per_thread = OPS_PER_ITERATION as usize / num_threads;

                    let handles: Vec<_> = (0..num_threads)
                        .map(|_| {
                            let cache = Arc::clone(&cache);

                            thread::spawn(move || {
                                for _ in 0..ops_per_thread {
                                    let _ = cache.get_with(CONTENTION_KEY, || CONTENTION_KEY);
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

/// Benchmark sync cache get_with with Zipfian key distribution.
/// This represents a realistic access pattern with some hot keys.
fn sync_compute_spread(c: &mut Criterion) {
    let mut group = c.benchmark_group("sync_compute_spread");
    group.throughput(Throughput::Elements(OPS_PER_ITERATION));

    for num_threads in [1, 4, 8, 16, 32] {
        group.bench_with_input(
            BenchmarkId::new("threads", num_threads),
            &num_threads,
            |b, &num_threads| {
                let gen = ScrambledZipfianGenerator::new(NUM_KEYS, OPS_PER_ITERATION as usize, 42);
                let keys = Arc::new(gen.keys().to_vec());

                b.iter(|| {
                    let cache: SyncCache<u64, u64> = SyncCache::new(CACHE_SIZE);
                    let cache = Arc::new(cache);
                    let ops_per_thread = OPS_PER_ITERATION as usize / num_threads;
                    let counter = Arc::new(AtomicUsize::new(0));

                    let handles: Vec<_> = (0..num_threads)
                        .map(|_| {
                            let cache = Arc::clone(&cache);
                            let keys = Arc::clone(&keys);
                            let counter = Arc::clone(&counter);

                            thread::spawn(move || {
                                for _ in 0..ops_per_thread {
                                    let idx = counter.fetch_add(1, Ordering::Relaxed) % keys.len();
                                    let key = keys[idx];
                                    let _ = cache.get_with(key, || key);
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

/// Benchmark async cache get_with with all tasks accessing the same key.
/// This represents maximum contention scenario.
fn future_compute_same_key(c: &mut Criterion) {
    let mut group = c.benchmark_group("future_compute_same_key");
    group.throughput(Throughput::Elements(OPS_PER_ITERATION));

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .build()
        .unwrap();

    for num_tasks in [1, 4, 8, 16, 32] {
        group.bench_with_input(
            BenchmarkId::new("tasks", num_tasks),
            &num_tasks,
            |b, &num_tasks| {
                b.to_async(&rt).iter(|| async {
                    let cache: FutureCache<u64, u64> = FutureCache::new(CACHE_SIZE);
                    let cache = Arc::new(cache);
                    let ops_per_task = OPS_PER_ITERATION as usize / num_tasks;

                    let mut handles = Vec::with_capacity(num_tasks);

                    for _ in 0..num_tasks {
                        let cache = Arc::clone(&cache);

                        handles.push(tokio::spawn(async move {
                            for _ in 0..ops_per_task {
                                let _ = cache
                                    .get_with(CONTENTION_KEY, async { CONTENTION_KEY })
                                    .await;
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

/// Benchmark async cache get_with with Zipfian key distribution.
/// This represents a realistic access pattern with some hot keys.
fn future_compute_spread(c: &mut Criterion) {
    let mut group = c.benchmark_group("future_compute_spread");
    group.throughput(Throughput::Elements(OPS_PER_ITERATION));

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .build()
        .unwrap();

    for num_tasks in [1, 4, 8, 16, 32] {
        group.bench_with_input(
            BenchmarkId::new("tasks", num_tasks),
            &num_tasks,
            |b, &num_tasks| {
                let gen = ScrambledZipfianGenerator::new(NUM_KEYS, OPS_PER_ITERATION as usize, 42);
                let keys = Arc::new(gen.keys().to_vec());

                b.to_async(&rt).iter(|| {
                    let keys = Arc::clone(&keys);
                    async move {
                        let cache: FutureCache<u64, u64> = FutureCache::new(CACHE_SIZE);
                        let cache = Arc::new(cache);
                        let ops_per_task = OPS_PER_ITERATION as usize / num_tasks;
                        let counter = Arc::new(AtomicUsize::new(0));

                        let mut handles = Vec::with_capacity(num_tasks);

                        for _ in 0..num_tasks {
                            let cache = Arc::clone(&cache);
                            let keys = Arc::clone(&keys);
                            let counter = Arc::clone(&counter);

                            handles.push(tokio::spawn(async move {
                                for _ in 0..ops_per_task {
                                    let idx = counter.fetch_add(1, Ordering::Relaxed) % keys.len();
                                    let key = keys[idx];
                                    let _ = cache.get_with(key, async move { key }).await;
                                }
                            }));
                        }

                        for handle in handles {
                            handle.await.unwrap();
                        }
                    }
                });
            },
        );
    }
    group.finish();
}

criterion_group!(
    benches,
    sync_compute_same_key,
    sync_compute_spread,
    future_compute_same_key,
    future_compute_spread,
);

criterion_main!(benches);
