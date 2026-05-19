package batcher

import "sync/atomic"

type RuntimeController struct {
	targetBatch atomic.Uint64
}

func NewRuntimeController() *RuntimeController {

	c := &RuntimeController{}

	c.targetBatch.Store(32)

	return c
}

func (c *RuntimeController) TargetBatch() int {
	return int(c.targetBatch.Load())
}

func (c *RuntimeController) Increase() {
	c.targetBatch.Add(4)
}

func (c *RuntimeController) Decrease() {

	v := c.targetBatch.Load()

	if v > 8 {
		c.targetBatch.Add(^uint64(3))
	}
}
