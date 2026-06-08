package batcher

import (
	"sync/atomic"
	"time"
)

type AdaptiveController struct {
	targetLatencyUs  atomic.Uint64
	maxBatchSize     atomic.Uint64
	hardMaxBatchSize uint64
	flushTimeoutNs   atomic.Uint64
}

func NewAdaptiveController(maxBatch uint64) *AdaptiveController {

	c := &AdaptiveController{
		hardMaxBatchSize: maxBatch,
	}

	c.targetLatencyUs.Store(5000)
	c.maxBatchSize.Store(maxBatch)
	c.flushTimeoutNs.Store(
		uint64((4 * time.Millisecond).Nanoseconds()),
	)

	return c
}

func (c *AdaptiveController) MaxBatchSize() int {
	return int(c.maxBatchSize.Load())
}

func (c *AdaptiveController) FlushTimeout() time.Duration {
	return time.Duration(
		c.flushTimeoutNs.Load(),
	)
}

func (c *AdaptiveController) Observe(
	queueDepth int,
	p95LatencyUs uint64,
) {

	if p95LatencyUs > c.targetLatencyUs.Load() {

		if c.maxBatchSize.Load() > 8 {
			c.maxBatchSize.Add(^uint64(0))
		}

		c.flushTimeoutNs.Store(
			uint64((2 * time.Millisecond).Nanoseconds()),
		)

		return
	}

	if queueDepth > 1024 {

		if c.maxBatchSize.Load() < c.hardMaxBatchSize {
			c.maxBatchSize.Add(1)
		}

		c.flushTimeoutNs.Store(
			uint64((8 * time.Millisecond).Nanoseconds()),
		)
	}
}

func (c *AdaptiveController) Snapshot() (
	uint64,
	time.Duration,
) {

	return c.maxBatchSize.Load(),
		time.Duration(c.flushTimeoutNs.Load())
}
