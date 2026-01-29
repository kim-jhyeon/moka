//! Benchmarks for cache get and put operations.
//!
//! This module mirrors Caffeine's GetPutBenchmark, measuring throughput of
//! read and write operations under various concurrency levels.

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

/// Benchmark sync cache get operations with multiple threads.
fn sync_cache_get(c: &mut Criterion) {
    let mut group = c.benchmark_group("sync_cache_get");
    group.throughput(Throughput::Elements(OPS_PER_ITERATION));

    for num_threads in [1, 2, 4, 8] {
        group.bench_with_input(
            BenchmarkId::new("threads", num_threads),
            &num_threads,
            |b, &num_threads| {
                // Setup: create and populate cache
                let cache: SyncCache<u64, u64> = SyncCache::new(CACHE_SIZE);
                let gen = ScrambledZipfianGenerator::new(NUM_KEYS, OPS_PER_ITERATION as usize, 42);
                for &key in gen.keys() {
                    cache.insert(key, key);
                }

                let cache = Arc::new(cache);
                let keys = Arc::new(gen.keys().to_vec());

                b.iter(|| {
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
                                    let _ = cache.get(&key);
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

/// Benchmark sync cache put operations with multiple threads.
fn sync_cache_put(c: &mut Criterion) {
    let mut group = c.benchmark_group("sync_cache_put");
    group.throughput(Throughput::Elements(OPS_PER_ITERATION));

    for num_threads in [1, 2, 4, 8] {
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

/// Benchmark sync cache with mixed read/write operations.
/// Uses 6 reader threads and 2 writer threads (75% reads, 25% writes).
fn sync_cache_mixed(c: &mut Criterion) {
    let mut group = c.benchmark_group("sync_cache_mixed");
    group.throughput(Throughput::Elements(OPS_PER_ITERATION));

    let num_readers = 6;
    let num_writers = 2;

    group.bench_function("6r_2w", |b| {
        let gen = ScrambledZipfianGenerator::new(NUM_KEYS, OPS_PER_ITERATION as usize, 42);
        let keys = Arc::new(gen.keys().to_vec());

        // Pre-populate cache
        let cache: SyncCache<u64, u64> = SyncCache::new(CACHE_SIZE);
        for &key in keys.iter().take(CACHE_SIZE as usize) {
            cache.insert(key, key);
        }
        let cache = Arc::new(cache);

        b.iter(|| {
            let total_threads = num_readers + num_writers;
            let ops_per_thread = OPS_PER_ITERATION as usize / total_threads;
            let counter = Arc::new(AtomicUsize::new(0));

            let mut handles = Vec::with_capacity(total_threads);

            // Spawn reader threads
            for _ in 0..num_readers {
                let cache = Arc::clone(&cache);
                let keys = Arc::clone(&keys);
                let counter = Arc::clone(&counter);

                handles.push(thread::spawn(move || {
                    for _ in 0..ops_per_thread {
                        let idx = counter.fetch_add(1, Ordering::Relaxed) % keys.len();
                        let key = keys[idx];
                        let _ = cache.get(&key);
                    }
                }));
            }

            // Spawn writer threads
            for _ in 0..num_writers {
                let cache = Arc::clone(&cache);
                let keys = Arc::clone(&keys);
                let counter = Arc::clone(&counter);

                handles.push(thread::spawn(move || {
                    for _ in 0..ops_per_thread {
                        let idx = counter.fetch_add(1, Ordering::Relaxed) % keys.len();
                        let key = keys[idx];
                        cache.insert(key, key);
                    }
                }));
            }

            for handle in handles {
                handle.join().unwrap();
            }
        });
    });

    group.finish();
}

/// Benchmark async cache get operations with multiple tasks.
fn future_cache_get(c: &mut Criterion) {
    let mut group = c.benchmark_group("future_cache_get");
    group.throughput(Throughput::Elements(OPS_PER_ITERATION));

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .build()
        .unwrap();

    for num_tasks in [1, 2, 4, 8] {
        group.bench_with_input(
            BenchmarkId::new("tasks", num_tasks),
            &num_tasks,
            |b, &num_tasks| {
                b.to_async(&rt).iter(|| async {
                    let cache: FutureCache<u64, u64> = FutureCache::new(CACHE_SIZE);
                    let gen =
                        ScrambledZipfianGenerator::new(NUM_KEYS, OPS_PER_ITERATION as usize, 42);

                    // Populate cache
                    for &key in gen.keys() {
                        cache.insert(key, key).await;
                    }

                    let cache = Arc::new(cache);
                    let keys = Arc::new(gen.keys().to_vec());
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
                                let _ = cache.get(&key).await;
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

/// Benchmark async cache put operations with multiple tasks.
fn future_cache_put(c: &mut Criterion) {
    let mut group = c.benchmark_group("future_cache_put");
    group.throughput(Throughput::Elements(OPS_PER_ITERATION));

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .build()
        .unwrap();

    for num_tasks in [1, 2, 4, 8] {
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
                                    cache.insert(key, key).await;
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

/// Benchmark async cache with mixed read/write operations.
/// Uses 6 reader tasks and 2 writer tasks (75% reads, 25% writes).
fn future_cache_mixed(c: &mut Criterion) {
    let mut group = c.benchmark_group("future_cache_mixed");
    group.throughput(Throughput::Elements(OPS_PER_ITERATION));

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .build()
        .unwrap();

    let num_readers = 6;
    let num_writers = 2;

    group.bench_function("6r_2w", |b| {
        let gen = ScrambledZipfianGenerator::new(NUM_KEYS, OPS_PER_ITERATION as usize, 42);
        let keys = Arc::new(gen.keys().to_vec());

        b.to_async(&rt).iter(|| {
            let keys = Arc::clone(&keys);
            async move {
                let cache: FutureCache<u64, u64> = FutureCache::new(CACHE_SIZE);

                // Pre-populate cache
                for &key in keys.iter().take(CACHE_SIZE as usize) {
                    cache.insert(key, key).await;
                }

                let cache = Arc::new(cache);
                let total_tasks = num_readers + num_writers;
                let ops_per_task = OPS_PER_ITERATION as usize / total_tasks;
                let counter = Arc::new(AtomicUsize::new(0));

                let mut handles = Vec::with_capacity(total_tasks);

                // Spawn reader tasks
                for _ in 0..num_readers {
                    let cache = Arc::clone(&cache);
                    let keys = Arc::clone(&keys);
                    let counter = Arc::clone(&counter);

                    handles.push(tokio::spawn(async move {
                        for _ in 0..ops_per_task {
                            let idx = counter.fetch_add(1, Ordering::Relaxed) % keys.len();
                            let key = keys[idx];
                            let _ = cache.get(&key).await;
                        }
                    }));
                }

                // Spawn writer tasks
                for _ in 0..num_writers {
                    let cache = Arc::clone(&cache);
                    let keys = Arc::clone(&keys);
                    let counter = Arc::clone(&counter);

                    handles.push(tokio::spawn(async move {
                        for _ in 0..ops_per_task {
                            let idx = counter.fetch_add(1, Ordering::Relaxed) % keys.len();
                            let key = keys[idx];
                            cache.insert(key, key).await;
                        }
                    }));
                }

                for handle in handles {
                    handle.await.unwrap();
                }
            }
        });
    });

    group.finish();
}

criterion_group!(
    benches,
    sync_cache_get,
    sync_cache_put,
    sync_cache_mixed,
    future_cache_get,
    future_cache_put,
    future_cache_mixed,
);

criterion_main!(benches);
