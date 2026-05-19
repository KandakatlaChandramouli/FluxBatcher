package main

import (
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"time"

	"github.com/KandakatlaChandramouli/fluxbatcher/internal/batcher"
	"github.com/KandakatlaChandramouli/fluxbatcher/internal/profiler"
	"github.com/KandakatlaChandramouli/fluxbatcher/internal/telemetry"
)

type Experiment struct {
	Name      string
	Workers   int
	BatchSize int
	Timeout   time.Duration
	Routing   batcher.RoutingStrategy
}

func main() {

	profiler.Start()

	experiments := []Experiment{

		{
			Name:      "hash_w4_b8_t1",
			Workers:   4,
			BatchSize: 8,
			Timeout:   1 * time.Millisecond,
			Routing:   batcher.RoutingHash,
		},

		{
			Name:      "hash_w8_b32_t4",
			Workers:   8,
			BatchSize: 32,
			Timeout:   4 * time.Millisecond,
			Routing:   batcher.RoutingHash,
		},

		{
			Name:      "p2c_w8_b32_t4",
			Workers:   8,
			BatchSize: 32,
			Timeout:   4 * time.Millisecond,
			Routing:   batcher.RoutingHash,
		},

		{
			Name:      "p2c_w16_b32_t4",
			Workers:   16,
			BatchSize: 32,
			Timeout:   4 * time.Millisecond,
			Routing:   batcher.RoutingHash,
		},
	}

	for _, exp := range experiments {

		runExperiment(exp)
	}
}

func runExperiment(exp Experiment) {

	fmt.Println()
	fmt.Println("====================================")
	fmt.Println("RUNNING:", exp.Name)
	fmt.Println("====================================")

	dispatcher, err := batcher.NewDispatcher(
		exp.Workers,
		exp.Routing,
	)
	if err != nil {
		panic(err)
	}

	config := batcher.Config{
		BatchSize:      exp.BatchSize,
		FlushTimeout:   exp.Timeout,
		InferenceDelay: 15 * time.Millisecond,
	}

	done := make(chan struct{})

	for i := 0; i < exp.Workers; i++ {

		worker := batcher.NewWorker(
			dispatcher.Shard(i).Chan(),
			done,
			config,
			nil,
		)

		go worker.Run()
	}

	const totalRequests = 100000

	metrics := &telemetry.RuntimeMetrics{}

	recorder := telemetry.NewRecorder(totalRequests)

	rng := rand.New(rand.NewSource(time.Now().UnixNano()))

	zipf := rand.NewZipf(
		rng,
		1.2,
		3,
		15,
	)

	start := time.Now()

	var wg sync.WaitGroup

	for i := 0; i < totalRequests; i++ {

		wg.Add(1)

		go func(id int) {

			defer wg.Done()

			reqStart := time.Now()

			doneCh := make(batcher.Completion, 1)

			req := batcher.Item{
				RequestID: uint64(id + 1),
				ModelID:   1,
				SessionID: uint32(zipf.Uint64()),

				Tokens: []uint32{
					101,
					202,
					303,
					404,
				},

				Done: nil,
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

	result := telemetry.NewBenchmarkResult(
		exp.Name,
		exp.Workers,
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

		fmt.Println("completed:", metrics.Completed.Load())
		fmt.Println("dropped:", metrics.Dropped.Load())

		fmt.Println("elapsed:", elapsed)

		fmt.Println("p50_us:", p50)
		fmt.Println("p95_us:", p95)
		fmt.Println("p99_us:", p99)

		fmt.Println("benchmark exported")
	}

	close(done)

	runtime.GC()

	time.Sleep(180 * time.Second)
}
