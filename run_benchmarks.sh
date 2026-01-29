#!/bin/bash

# Script to run all benchmarks in the moka project
#
# Benchmarks:
#   - cache_get_put: requires sync, future
#   - cache_compute: requires sync, future
#   - cache_eviction: requires sync, future
#   - cache_put_remove: requires sync
#   - cache_builder: requires sync, future

set -e

FEATURES="sync,future"

echo "Running all moka benchmarks with features: $FEATURES"
echo "=============================================="

# Run all benchmarks at once
cargo bench --features "$FEATURES" "$@"
