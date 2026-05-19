package batcher

import (
	"sync/atomic"
)

const ringMask = 8192 - 1

type ringSlot struct {
	sequence uint64
	item     Item
}

type RingBuffer struct {
	enqueuePos atomic.Uint64
	dequeuePos atomic.Uint64

	dropped atomic.Uint64

	slots [8192]ringSlot
}

func NewRingBuffer() *RingBuffer {

	r := &RingBuffer{}

	for i := range r.slots {
		r.slots[i].sequence = uint64(i)
	}

	return r
}

func (r *RingBuffer) Enqueue(it Item) bool {

	for {

		pos := r.enqueuePos.Load()

		slot := &r.slots[pos&ringMask]

		seq := atomic.LoadUint64(&slot.sequence)

		diff := int64(seq) - int64(pos)

		if diff == 0 {

			if r.enqueuePos.CompareAndSwap(
				pos,
				pos+1,
			) {

				slot.item = it

				atomic.StoreUint64(
					&slot.sequence,
					pos+1,
				)

				return true
			}

		} else if diff < 0 {

			r.dropped.Add(1)
			return false
		}
	}
}

func (r *RingBuffer) Dequeue(out *Item) bool {

	for {

		pos := r.dequeuePos.Load()

		slot := &r.slots[pos&ringMask]

		seq := atomic.LoadUint64(&slot.sequence)

		diff := int64(seq) - int64(pos+1)

		if diff == 0 {

			if r.dequeuePos.CompareAndSwap(
				pos,
				pos+1,
			) {

				*out = slot.item

				atomic.StoreUint64(
					&slot.sequence,
					pos+8192,
				)

				return true
			}

		} else if diff < 0 {

			return false
		}
	}
}

func (r *RingBuffer) Len() int {

	enq := r.enqueuePos.Load()
	deq := r.dequeuePos.Load()

	return int(enq - deq)
}

func (r *RingBuffer) DroppedTotal() uint64 {
	return r.dropped.Load()
}
