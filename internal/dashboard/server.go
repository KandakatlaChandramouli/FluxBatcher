package dashboard

import (
	"encoding/json"
	"net/http"

	"github.com/KandakatlaChandramouli/fluxbatcher/internal/batcher"
	"github.com/KandakatlaChandramouli/fluxbatcher/internal/telemetry"
)

type RuntimeSnapshot struct {
	Completed  uint64 `json:"completed"`
	Dropped    uint64 `json:"dropped"`
	QueueDepth int    `json:"queue_depth"`

	P50 int64 `json:"p50_us"`
	P95 int64 `json:"p95_us"`
	P99 int64 `json:"p99_us"`
}

func Start(
	metrics *telemetry.RuntimeMetrics,
	recorder *telemetry.Recorder,
	dispatcher *batcher.Dispatcher,
	addr string,
) {

	http.HandleFunc(
		"/metrics",
		func(w http.ResponseWriter, r *http.Request) {

			data := recorder.Snapshot()

			p50 := telemetry.Percentile(data, 0.50)
			p95 := telemetry.Percentile(data, 0.95)
			p99 := telemetry.Percentile(data, 0.99)

			totalQueue := 0

			for i := 0; i < dispatcher.NumShards(); i++ {

				queueLen, _ := dispatcher.ShardStats(i)

				totalQueue += queueLen
			}

			resp := RuntimeSnapshot{
				Completed:  metrics.Completed.Load(),
				Dropped:    metrics.Dropped.Load(),
				QueueDepth: totalQueue,

				P50: p50,
				P95: p95,
				P99: p99,
			}

			w.Header().Set(
				"Content-Type",
				"application/json",
			)

			_ = json.NewEncoder(w).Encode(resp)
		},
	)

	go http.ListenAndServe(addr, nil)
}
