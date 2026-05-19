package telemetry

import (
	"sort"
	"sync"
	"time"
)

type Recorder struct {
	mu        sync.Mutex
	latencies []int64
}

func NewRecorder(capacity int) *Recorder {
	return &Recorder{
		latencies: make([]int64, 0, capacity),
	}
}

func (r *Recorder) Record(d time.Duration) {

	r.mu.Lock()

	r.latencies = append(r.latencies, d.Microseconds())

	r.mu.Unlock()
}

func (r *Recorder) Snapshot() []int64 {

	r.mu.Lock()
	defer r.mu.Unlock()

	cp := make([]int64, len(r.latencies))

	copy(cp, r.latencies)

	return cp
}

func Percentile(data []int64, p float64) int64 {

	if len(data) == 0 {
		return 0
	}

	cp := make([]int64, len(data))

	copy(cp, data)

	sort.Slice(cp, func(i, j int) bool {
		return cp[i] < cp[j]
	})

	idx := int(float64(len(cp)-1) * p)

	return cp[idx]
}
