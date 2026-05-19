#!/usr/bin/env bash

set -e

WORKERS=(1 2 4 8 16)
BATCHES=(8 16 32 64)

for w in "${WORKERS[@]}"; do
  for b in "${BATCHES[@]}"; do

    echo "==================================="
    echo "workers=$w batch=$b"
    echo "==================================="

    pkill -9 runtime || true
    pkill -9 go || true

    sleep 2

    export FLUX_WORKERS=$w
    export FLUX_BATCH=$b

    nohup go run ./cmd/runtime \
      > benchmarks/results/runtime_${w}_${b}.log 2>&1 &

    sleep 10

    curl -s http://localhost:7070/metrics \
      > benchmarks/results/metrics_${w}_${b}.json

    go tool pprof \
      -proto \
      http://localhost:6060/debug/pprof/profile?seconds=10 \
      > benchmarks/profiles/profile_${w}_${b}.pb.gz

    pkill -9 runtime || true
    pkill -9 go || true

    sleep 2

  done
done

echo "BENCHMARK COMPLETE"
