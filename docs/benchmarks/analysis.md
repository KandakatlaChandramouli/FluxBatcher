# FluxBatcher Benchmark Analysis

## Key Findings

### Throughput Scaling

The runtime scaled efficiently up to moderate worker counts before dispatch overhead and enqueue contention became dominant bottlenecks.

### Queue Performance

Replacing mutex-based queues with ring buffers significantly reduced enqueue overhead and improved p99 latency stability.

### Bottlenecks Identified

pprof analysis identified several dominant hotspots:

- dispatcher shard routing
- atomic contention
- ring buffer enqueue pressure
- synthetic inference execution
- producer loop scheduling

### Latency Characteristics

Observed latency:

- p50: ~72-75us
- p95: ~84-90us
- p99: workload dependent

Large batch sizes occasionally increased tail latency due to batching delays and queue contention.

### Future Optimizations

Potential future work includes:

- lock-free dispatching
- NUMA-aware worker placement
- SIMD batching
- io_uring networking
- GPU-oriented dispatch scheduling
