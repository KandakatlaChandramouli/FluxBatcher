package main

import (
	"log"
	"math/rand"
	"runtime"
	"sync/atomic"
	"time"

	"github.com/KandakatlaChandramouli/fluxbatcher/internal/batcher"
	"github.com/KandakatlaChandramouli/fluxbatcher/internal/dashboard"
	"github.com/KandakatlaChandramouli/fluxbatcher/internal/profiler"
	"github.com/KandakatlaChandramouli/fluxbatcher/internal/telemetry"
)

const (
	ProducerCount = 16
)

func main() {

	profiler.Start()

	workerCount := runtime.NumCPU()

	dispatcher, err := batcher.NewDispatcher(
		workerCount,
		batcher.RoutingHash,
	)
	if err != nil {
		panic(err)
	}

	config := batcher.Config{
		BatchSize:      32,
		FlushTimeout:   4 * time.Millisecond,
		InferenceDelay: 0,
	}

	metrics := &telemetry.RuntimeMetrics{}

	recorder := telemetry.NewRecorder(1_000_000)

	dashboard.Start(
		metrics,
		recorder,
		dispatcher,
		":7070",
	)

	done := make(chan struct{})

	for i := 0; i < workerCount; i++ {

		worker := batcher.NewWorker(
			dispatcher.Shard(i),
			done,
			config,
			func(batchSize int, latencyUs uint32) {
				recorder.Record(
					time.Duration(latencyUs) * time.Microsecond,
				)

				metrics.Completed.Add(
					uint64(batchSize),
				)
			},
		)

		go worker.Run()
	}

	log.Println("runtime started")
	log.Println("pprof: http://localhost:6060/debug/pprof")

	var globalID atomic.Uint64

	for producerID := 0; producerID < ProducerCount; producerID++ {

		go producerLoop(
			dispatcher,
			&globalID,
			int64(producerID),
		)
	}

	select {}
}

func producerLoop(
	dispatcher *batcher.Dispatcher,
	globalID *atomic.Uint64,
	seed int64,
) {

	rng := rand.New(rand.NewSource(seed))

	localBatch := make([]batcher.Item, 0, 32)

	doneCh := make(batcher.Completion, 1)

	tokens := []uint32{
		101,
		202,
		303,
		404,
	}

	for {

		id := globalID.Add(1)

		req := batcher.Item{
			RequestID: id,
			ModelID:   1,
			SessionID: uint32(rng.Uint64()),

			Tokens: tokens,

			Done: nil,
		}

		depth := dispatcher.TotalQueueDepth()

		if depth > 24000 {
			if depth > 20000 {
				depth := dispatcher.Shard(0).Len()

				if depth > 7000 {
					time.Sleep(750 * time.Microsecond)
				} else if depth > 5000 {
					time.Sleep(250 * time.Microsecond)
				} else if depth > 2500 {
					time.Sleep(50 * time.Microsecond)
				}
			} else {
				time.Sleep(25 * time.Microsecond)
			}
		}

		if depth > 28000 {
			time.Sleep(50 * time.Microsecond)
		}

		if len(localBatch) > 0 && depth < 12000 {

			for i := range localBatch {
				_ = dispatcher.Dispatch(localBatch[i])
			}

			localBatch = localBatch[:0]
		}

		localBatch = append(localBatch, req)

		if len(localBatch) >= 32 {

			for i := range localBatch {
				_ = dispatcher.Dispatch(localBatch[i])
			}

			localBatch = localBatch[:0]
		}

		select {
		case <-doneCh:
		default:
		}
	}
}
