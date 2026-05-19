package batcher

import (
	"runtime"
	"sync/atomic"
)

const ringSize = 65536

type ringSlot struct {
	sequence atomic.Uint64
	item     Item
}

type Ring struct {
	mask uint64

	head atomic.Uint64
	tail atomic.Uint64

	slots []ringSlot
}

func NewRing() *Ring {

	r := &Ring{
		mask:  ringSize - 1,
		slots: make([]ringSlot, ringSize),
	}

	for i := range r.slots {
		r.slots[i].sequence.Store(uint64(i))
	}

	return r
}

func (r *Ring) Enqueue(item Item) bool {

	for {

		pos := r.tail.Load()

		slot := &r.slots[pos&r.mask]

		seq := slot.sequence.Load()

		diff := int64(seq) - int64(pos)

		if diff == 0 {

			if r.tail.CompareAndSwap(pos, pos+1) {

				slot.item = item

				slot.sequence.Store(pos + 1)

				return true
			}

		} else if diff < 0 {

			return false

		} else {

			runtime.Gosched()
		}
	}
}

func (r *Ring) Dequeue(out *Item) bool {

	for {

		pos := r.head.Load()

		slot := &r.slots[pos&r.mask]

		seq := slot.sequence.Load()

		diff := int64(seq) - int64(pos+1)

		if diff == 0 {

			if r.head.CompareAndSwap(pos, pos+1) {

				*out = slot.item

				slot.sequence.Store(
					pos + ringSize,
				)

				return true
			}

		} else if diff < 0 {

			return false

		} else {

			runtime.Gosched()
		}
	}
}

func (r *Ring) Len() int {

	head := r.head.Load()
	tail := r.tail.Load()

	return int(tail - head)
}
