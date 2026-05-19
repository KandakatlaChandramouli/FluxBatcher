package telemetry

import (
	"fmt"
	"sync/atomic"
	"time"
)

type RuntimeMetrics struct {
	Completed atomic.Uint64
	Dropped   atomic.Uint64
}

func StartConsoleReporter(
	m *RuntimeMetrics,
	start time.Time,
) {

	ticker := time.NewTicker(1 * time.Second)

	go func() {

		for range ticker.C {

			completed := m.Completed.Load()
			dropped := m.Dropped.Load()

			elapsed := time.Since(start).Seconds()

			rps := float64(completed) / elapsed

			fmt.Printf(
				"[runtime] completed=%d dropped=%d rps=%.2f uptime=%s\n",
				completed,
				dropped,
				rps,
				time.Since(start).Truncate(time.Second),
			)
		}
	}()
}
