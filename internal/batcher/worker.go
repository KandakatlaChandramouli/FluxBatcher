package batcher

import (
	"sync"
	"time"

	"github.com/KandakatlaChandramouli/fluxbatcher/internal/engine"
)

type ExecutionStatus uint32

const (
	ExecutionStatusOK      ExecutionStatus = 1
	ExecutionStatusDropped ExecutionStatus = 2
)

type Result struct {
	RequestID    uint64
	OutputTokens []uint32
	Status       ExecutionStatus
	LatencyUs    uint32
}

type Completion chan Result

type batchMatrix struct {
	items []*Item
	count int
}

func (bm *batchMatrix) push(
	it Item,
) {
	bm.items[bm.count] = &it
	bm.count++
}

type Worker struct {
	queue      *Queue
	controller *AdaptiveController

	src <-chan Item

	done <-chan struct{}

	config Config

	onFlush func(
		batchSize int,
		latencyUs uint32,
	)

	pool sync.Pool
}

func NewWorker(
	src <-chan Item,
	done <-chan struct{},
	config Config,
	onFlush func(
		batchSize int,
		latencyUs uint32,
	),
) *Worker {

	w := &Worker{
		controller: NewAdaptiveController(
			uint64(config.BatchSize),
		),

		src:     src,
		done:    done,
		config:  config,
		onFlush: onFlush,
	}

	w.pool.New = func() any {
		return &batchMatrix{
			items: make(
				[]*Item,
				config.BatchSize,
			),
		}
	}

	return w
}

func (bm *batchMatrix) reset() {

	for i := 0; i < bm.count; i++ {
		bm.items[i] = nil
	}

	bm.count = 0
}

func (w *Worker) Run() {

	bm := &batchMatrix{
		items: make([]*Item, w.config.BatchSize),
	}

	flushEvery := w.controller.FlushTimeout()

	queueDepth := len(w.src)

	if queueDepth > 2000 {
		flushEvery = flushEvery * 2
	}

	if queueDepth < 256 {
		flushEvery = flushEvery / 2
		if flushEvery < 50*time.Microsecond {
			flushEvery = 50 * time.Microsecond
		}
	}

	deadline := time.Now().Add(flushEvery)

	for {

		select {

		case <-w.done:
			return

		case it, ok := <-w.src:

			if !ok {
				return
			}

			bm.push(it)

			if bm.count >= w.config.BatchSize {

				w.flush(bm)

				bm.reset()

				deadline = time.Now().Add(flushEvery)
			}

		default:

			if bm.count > 0 &&
				time.Now().After(deadline) {

				w.flush(bm)

				bm.reset()

				deadline = time.Now().Add(flushEvery)
			}
		}
	}
}

func (w *Worker) flush(
	bm *batchMatrix,
) {

	start := time.Now()

	matrixObj := engine.AcquireMatrix(
		bm.count,
	)

	matrix := matrixObj.Rows

	for i := 0; i < bm.count; i++ {
		matrix[i] = bm.items[i].Tokens
	}

	_ = engine.RunSyntheticInference(
		matrix,
	)

	engine.ReleaseMatrix(matrixObj)

	latencyUs := uint32(
		time.Since(start).Microseconds(),
	)

	w.controller.Observe(
		0,
		uint64(latencyUs),
	)

	if w.onFlush != nil {

		w.onFlush(
			bm.count,
			latencyUs,
		)
	}

	for i := 0; i < bm.count; i++ {

		item := bm.items[i]

		outLen := len(item.Tokens)

		if outLen > 64 {
			outLen = 64
		}

		output := make([]uint32, outLen)

		copy(
			output,
			item.Tokens[:outLen],
		)

		res := Result{
			RequestID:    item.RequestID,
			OutputTokens: output,
			Status:       ExecutionStatusOK,
			LatencyUs:    latencyUs,
		}

		if item.Done != nil {

			select {
			case item.Done <- res:
			default:
			}
		}
	}
}

func (w *Worker) drainDropped(
	bm *batchMatrix,
) {

	for i := 0; i < bm.count; i++ {

		item := bm.items[i]

		if item.Done == nil {
			continue
		}

		select {
		case item.Done <- Result{
			RequestID: item.RequestID,
			Status:    ExecutionStatusDropped,
		}:
		default:
		}
	}
}
