package batcher

import "sync/atomic"

type AdmissionController struct {
	maxQueueDepth atomic.Uint64
}

func NewAdmissionController() *AdmissionController {

	ac := &AdmissionController{}

	ac.maxQueueDepth.Store(24576)

	return ac
}

func (a *AdmissionController) Allow(
	queueDepth uint64,
) bool {

	return queueDepth < a.maxQueueDepth.Load()
}

func (a *AdmissionController) SetMaxQueueDepth(v uint64) {
	a.maxQueueDepth.Store(v)
}
