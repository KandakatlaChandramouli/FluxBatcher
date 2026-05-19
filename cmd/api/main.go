package main

import (
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"time"

	"github.com/KandakatlaChandramouli/fluxbatcher/internal/batcher"
	"github.com/KandakatlaChandramouli/fluxbatcher/internal/telemetry"
)

func main() {

	workerCount := runtime.NumCPU()

	dispatcher, err := batcher.NewDispatcher(workerCount, batcher.RoutingHash)
	if err != nil {
		panic(err)
	}

	config := batcher.DefaultConfig()

	done := make(chan struct{})

	for i := 0; i < workerCount; i++ {

		worker := batcher.NewWorker(
			dispatcher.Shard(i).Chan(),
			done,
			config,
			nil,
		)

		go worker.Run()
	}

	const totalRequests = 100000

	workloadName := "zipf_p2c"

	metrics := &telemetry.RuntimeMetrics{}

	recorder := telemetry.NewRecorder(totalRequests)

	start := time.Now()

	telemetry.StartConsoleReporter(
		metrics,
		start,
	)

	telemetry.StartShardReporter(
		dispatcher,
	)

	rng := rand.New(rand.NewSource(time.Now().UnixNano()))

	zipf := rand.NewZipf(
		rng,
		1.2,
		3,
		15,
	)

	var wg sync.WaitGroup

	for i := 0; i < totalRequests; i++ {

		wg.Add(1)

		go func(id int) {

			defer wg.Done()

			reqStart := time.Now()

			doneCh := make(batcher.Completion, 1)

			session := uint32(zipf.Uint64())

			req := batcher.Item{
				RequestID: uint64(id + 1),
				ModelID:   1,
				SessionID: session,

				Tokens: []uint32{
					101,
					202,
					303,
					404,
				},

				Done: doneCh,
			}

			if err := dispatcher.Dispatch(req); err != nil {

				metrics.Dropped.Add(1)

				return
			}

			select {

			case <-doneCh:

				recorder.Record(time.Since(reqStart))

				metrics.Completed.Add(1)

			case <-time.After(5 * time.Second):
				return
			}

		}(i)
	}

	wg.Wait()

	elapsed := time.Since(start)

	data := recorder.Snapshot()

	p50 := uint64(telemetry.Percentile(data, 0.50))
	p95 := uint64(telemetry.Percentile(data, 0.95))
	p99 := uint64(telemetry.Percentile(data, 0.99))

	fmt.Println()
	fmt.Println("========== FINAL METRICS ==========")

	fmt.Println("workers:", workerCount)
	fmt.Println("requests:", totalRequests)
	fmt.Println("completed:", metrics.Completed.Load())
	fmt.Println("dropped:", metrics.Dropped.Load())

	fmt.Println("elapsed:", elapsed)

	fmt.Println("p50_us:", p50)
	fmt.Println("p95_us:", p95)
	fmt.Println("p99_us:", p99)

	result := telemetry.NewBenchmarkResult(
		workloadName,
		workerCount,
		totalRequests,
		metrics.Completed.Load(),
		metrics.Dropped.Load(),
		elapsed,
		p50,
		p95,
		p99,
	)

	if err := telemetry.AppendBenchmarkCSV(
		"benchmarks/results.csv",
		result,
	); err != nil {

		fmt.Println("csv export error:", err)

	} else {

		fmt.Println()
		fmt.Println("benchmark exported -> benchmarks/results.csv")
	}

	close(done)
}
