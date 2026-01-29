//! Benchmarks for cache put and remove contention.
//!
//! This module mirrors Caffeine's PutRemoveBenchmark, measuring throughput when
//! insert and invalidate operations compete on hot keys.

mod bench_util;

use bench_util::{ScrambledZipfianGenerator, CACHE_SIZE, NUM_KEYS};
use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use moka::sync::Cache as SyncCache;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;

/// Number of operations per benchmark iteration.
const OPS_PER_ITERATION: u64 = 10_000;

/// Number of threads doing insert operations.
const NUM_INSERT_THREADS: usize = 4;

/// Number of threads doing remove operations.
const NUM_REMOVE_THREADS: usize = 4;

/// Benchmark sync cache with concurrent put and remove operations.
/// 4 threads insert entries while 4 threads remove entries.
/// Uses Zipfian distribution to create contention on hot keys.
fn sync_put_remove(c: &mut Criterion) {
    let mut group = c.benchmark_group("sync_put_remove");
    group.throughput(Throughput::Elements(OPS_PER_ITERATION));

    group.bench_function("4_insert_4_remove", |b| {
        let gen = ScrambledZipfianGenerator::new(NUM_KEYS, OPS_PER_ITERATION as usize, 42);
        let keys = Arc::new(gen.keys().to_vec());

        b.iter(|| {
            let cache: SyncCache<u64, u64> = SyncCache::new(CACHE_SIZE);
            let cache = Arc::new(cache);
            let total_threads = NUM_INSERT_THREADS + NUM_REMOVE_THREADS;
            let ops_per_thread = OPS_PER_ITERATION as usize / total_threads;
            let counter = Arc::new(AtomicUsize::new(0));

            let mut handles = Vec::with_capacity(total_threads);

            // Spawn insert threads
            for _ in 0..NUM_INSERT_THREADS {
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

            // Spawn remove threads
            for _ in 0..NUM_REMOVE_THREADS {
                let cache = Arc::clone(&cache);
                let keys = Arc::clone(&keys);
                let counter = Arc::clone(&counter);

                handles.push(thread::spawn(move || {
                    for _ in 0..ops_per_thread {
                        let idx = counter.fetch_add(1, Ordering::Relaxed) % keys.len();
                        let key = keys[idx];
                        cache.invalidate(&key);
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

/// Benchmark sync cache with put and remove on the same key (maximum contention).
/// All threads compete on a single hot key.
fn sync_put_remove_same_key(c: &mut Criterion) {
    let mut group = c.benchmark_group("sync_put_remove_same_key");
    group.throughput(Throughput::Elements(OPS_PER_ITERATION));

    const HOT_KEY: u64 = 42;

    group.bench_function("4_insert_4_remove", |b| {
        b.iter(|| {
            let cache: SyncCache<u64, u64> = SyncCache::new(CACHE_SIZE);
            let cache = Arc::new(cache);
            let total_threads = NUM_INSERT_THREADS + NUM_REMOVE_THREADS;
            let ops_per_thread = OPS_PER_ITERATION as usize / total_threads;

            let mut handles = Vec::with_capacity(total_threads);

            // Spawn insert threads
            for _ in 0..NUM_INSERT_THREADS {
                let cache = Arc::clone(&cache);

                handles.push(thread::spawn(move || {
                    for _ in 0..ops_per_thread {
                        cache.insert(HOT_KEY, HOT_KEY);
                    }
                }));
            }

            // Spawn remove threads
            for _ in 0..NUM_REMOVE_THREADS {
                let cache = Arc::clone(&cache);

                handles.push(thread::spawn(move || {
                    for _ in 0..ops_per_thread {
                        cache.invalidate(&HOT_KEY);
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

/// Benchmark sync cache with varying insert/remove ratios.
fn sync_put_remove_ratios(c: &mut Criterion) {
    let mut group = c.benchmark_group("sync_put_remove_ratios");
    group.throughput(Throughput::Elements(OPS_PER_ITERATION));

    let gen = ScrambledZipfianGenerator::new(NUM_KEYS, OPS_PER_ITERATION as usize, 42);
    let keys = Arc::new(gen.keys().to_vec());

    // Test different ratios: (insert_threads, remove_threads)
    let ratios = [(6, 2), (2, 6), (1, 7), (7, 1)];

    for (num_insert, num_remove) in ratios {
        let name = format!("{}_insert_{}_remove", num_insert, num_remove);
        let keys = Arc::clone(&keys);

        group.bench_function(&name, |b| {
            let keys = Arc::clone(&keys);
            b.iter(|| {
                let cache: SyncCache<u64, u64> = SyncCache::new(CACHE_SIZE);
                let cache = Arc::new(cache);
                let total_threads = num_insert + num_remove;
                let ops_per_thread = OPS_PER_ITERATION as usize / total_threads;
                let counter = Arc::new(AtomicUsize::new(0));

                let mut handles = Vec::with_capacity(total_threads);

                // Spawn insert threads
                for _ in 0..num_insert {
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

                // Spawn remove threads
                for _ in 0..num_remove {
                    let cache = Arc::clone(&cache);
                    let keys = Arc::clone(&keys);
                    let counter = Arc::clone(&counter);

                    handles.push(thread::spawn(move || {
                        for _ in 0..ops_per_thread {
                            let idx = counter.fetch_add(1, Ordering::Relaxed) % keys.len();
                            let key = keys[idx];
                            cache.invalidate(&key);
                        }
                    }));
                }

                for handle in handles {
                    handle.join().unwrap();
                }
            });
        });
    }

    group.finish();
}

criterion_group!(
    benches,
    sync_put_remove,
    sync_put_remove_same_key,
    sync_put_remove_ratios,
);

criterion_main!(benches);
