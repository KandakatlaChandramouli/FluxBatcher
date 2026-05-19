# FluxBatcher

High-performance concurrent batching runtime for AI inference workloads.

---

## Throughput Scaling

![Throughput Scaling](docs/benchmarks/throughput_scaling.png)

---

## P99 Latency Scaling

![P99 Scaling](docs/benchmarks/p99_scaling.png)

---

## Features

- shard-based dispatching
- ring-buffer queues
- concurrent workers
- adaptive batching
- profiling with pprof
- throughput benchmarking

---

## Runtime Characteristics

Observed latency:

- p50: ~72us
- p95: ~85us
- p99: workload dependent

---

## Bottlenecks Identified

- dispatcher routing
- enqueue contention
- atomic operations
- batching pressure

---

## Future Work

- NUMA-aware scheduling
- SIMD batching
- GPU dispatch
- io_uring networking

