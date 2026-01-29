//! Benchmarks for cache instantiation.
//!
//! This module mirrors Caffeine's BuilderBenchmark, measuring the overhead of
//! creating cache instances with various configurations.

use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion};
use moka::future::Cache as FutureCache;
use moka::sync::{Cache as SyncCache, SegmentedCache};
use std::time::Duration;

/// Default cache capacity for builder benchmarks.
const DEFAULT_CAPACITY: u64 = 10_000;

/// Benchmark sync cache instantiation with Cache::new().
fn sync_cache_new(c: &mut Criterion) {
    let mut group = c.benchmark_group("sync_cache_new");

    for capacity in [100, 1_000, 10_000, 100_000] {
        group.bench_with_input(
            BenchmarkId::new("capacity", capacity),
            &capacity,
            |b, &capacity| {
                b.iter(|| {
                    let _cache: SyncCache<u64, u64> = SyncCache::new(capacity);
                });
            },
        );
    }

    group.finish();
}

/// Benchmark sync cache instantiation with full builder configuration.
fn sync_cache_builder_full(c: &mut Criterion) {
    let mut group = c.benchmark_group("sync_cache_builder_full");

    group.bench_function("with_ttl_tti", |b| {
        b.iter(|| {
            let _cache: SyncCache<u64, u64> = SyncCache::builder()
                .max_capacity(DEFAULT_CAPACITY)
                .time_to_live(Duration::from_secs(300))
                .time_to_idle(Duration::from_secs(60))
                .build();
        });
    });

    group.bench_function("with_weigher", |b| {
        b.iter(|| {
            let _cache: SyncCache<u64, u64> = SyncCache::builder()
                .max_capacity(DEFAULT_CAPACITY)
                .weigher(|_k, _v| 1)
                .build();
        });
    });

    group.bench_function("with_eviction_listener", |b| {
        b.iter(|| {
            let _cache: SyncCache<u64, u64> = SyncCache::builder()
                .max_capacity(DEFAULT_CAPACITY)
                .eviction_listener(|_k, _v, _cause| {
                    // No-op listener
                })
                .build();
        });
    });

    group.bench_function("full_config", |b| {
        b.iter(|| {
            let _cache: SyncCache<u64, u64> = SyncCache::builder()
                .max_capacity(DEFAULT_CAPACITY)
                .time_to_live(Duration::from_secs(300))
                .time_to_idle(Duration::from_secs(60))
                .weigher(|_k, _v| 1)
                .eviction_listener(|_k, _v, _cause| {})
                .build();
        });
    });

    group.finish();
}

/// Benchmark async cache instantiation with Cache::new().
fn future_cache_new(c: &mut Criterion) {
    let mut group = c.benchmark_group("future_cache_new");

    for capacity in [100, 1_000, 10_000, 100_000] {
        group.bench_with_input(
            BenchmarkId::new("capacity", capacity),
            &capacity,
            |b, &capacity| {
                b.iter(|| {
                    let _cache: FutureCache<u64, u64> = FutureCache::new(capacity);
                });
            },
        );
    }

    group.finish();
}

/// Benchmark async cache instantiation with full builder configuration.
fn future_cache_builder_full(c: &mut Criterion) {
    let mut group = c.benchmark_group("future_cache_builder_full");

    group.bench_function("with_ttl_tti", |b| {
        b.iter(|| {
            let _cache: FutureCache<u64, u64> = FutureCache::builder()
                .max_capacity(DEFAULT_CAPACITY)
                .time_to_live(Duration::from_secs(300))
                .time_to_idle(Duration::from_secs(60))
                .build();
        });
    });

    group.bench_function("with_weigher", |b| {
        b.iter(|| {
            let _cache: FutureCache<u64, u64> = FutureCache::builder()
                .max_capacity(DEFAULT_CAPACITY)
                .weigher(|_k, _v| 1)
                .build();
        });
    });

    group.bench_function("with_eviction_listener", |b| {
        b.iter(|| {
            let _cache: FutureCache<u64, u64> = FutureCache::builder()
                .max_capacity(DEFAULT_CAPACITY)
                .eviction_listener(|_k, _v, _cause| {
                    // No-op listener
                })
                .build();
        });
    });

    group.bench_function("full_config", |b| {
        b.iter(|| {
            let _cache: FutureCache<u64, u64> = FutureCache::builder()
                .max_capacity(DEFAULT_CAPACITY)
                .time_to_live(Duration::from_secs(300))
                .time_to_idle(Duration::from_secs(60))
                .weigher(|_k, _v| 1)
                .eviction_listener(|_k, _v, _cause| {})
                .build();
        });
    });

    group.finish();
}

/// Benchmark SegmentedCache instantiation.
fn segmented_cache_new(c: &mut Criterion) {
    let mut group = c.benchmark_group("segmented_cache_new");

    // Test with different segment counts
    for num_segments in [4, 8, 16, 32] {
        group.bench_with_input(
            BenchmarkId::new("segments", num_segments),
            &num_segments,
            |b, &num_segments| {
                b.iter(|| {
                    let _cache: SegmentedCache<u64, u64> =
                        SegmentedCache::new(DEFAULT_CAPACITY, num_segments);
                });
            },
        );
    }

    group.finish();
}

/// Benchmark SegmentedCache with full builder configuration.
fn segmented_cache_builder_full(c: &mut Criterion) {
    let mut group = c.benchmark_group("segmented_cache_builder_full");

    const NUM_SEGMENTS: usize = 16;

    group.bench_function("with_ttl_tti", |b| {
        b.iter(|| {
            let _cache: SegmentedCache<u64, u64> = SegmentedCache::builder(NUM_SEGMENTS)
                .max_capacity(DEFAULT_CAPACITY)
                .time_to_live(Duration::from_secs(300))
                .time_to_idle(Duration::from_secs(60))
                .build();
        });
    });

    group.bench_function("with_weigher", |b| {
        b.iter(|| {
            let _cache: SegmentedCache<u64, u64> = SegmentedCache::builder(NUM_SEGMENTS)
                .max_capacity(DEFAULT_CAPACITY)
                .weigher(|_k, _v| 1)
                .build();
        });
    });

    group.bench_function("full_config", |b| {
        b.iter(|| {
            let _cache: SegmentedCache<u64, u64> = SegmentedCache::builder(NUM_SEGMENTS)
                .max_capacity(DEFAULT_CAPACITY)
                .time_to_live(Duration::from_secs(300))
                .time_to_idle(Duration::from_secs(60))
                .weigher(|_k, _v| 1)
                .eviction_listener(|_k, _v, _cause| {})
                .build();
        });
    });

    group.finish();
}

criterion_group!(
    benches,
    sync_cache_new,
    sync_cache_builder_full,
    future_cache_new,
    future_cache_builder_full,
    segmented_cache_new,
    segmented_cache_builder_full,
);

criterion_main!(benches);
