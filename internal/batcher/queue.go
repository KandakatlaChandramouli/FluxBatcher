package batcher

import (
	"errors"
	"sync/atomic"
	"time"
)

var ErrQueueSaturated = errors.New(
	"batcher: queue saturated",
)

type Queue struct {
	ring *Ring

	dropped atomic.Uint64
}

func NewQueue() *Queue {
	return &Queue{
		ring: NewRing(),
	}
}

func (q *Queue) Enqueue(it Item) error {

	it.EnqueuedAtUnixNano =
		time.Now().UnixNano()

	ok := q.ring.Enqueue(it)

	if !ok {

		q.dropped.Add(1)

		return ErrQueueSaturated
	}

	return nil
}

func (q *Queue) Dequeue(
	out *Item,
) bool {

	return q.ring.Dequeue(out)
}

func (q *Queue) Len() int {
	return q.ring.Len()
}

func (q *Queue) DroppedTotal() uint64 {
	return q.dropped.Load()
}
