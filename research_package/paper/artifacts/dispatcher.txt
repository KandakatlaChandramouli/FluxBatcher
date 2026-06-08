package batcher

import (
	"errors"
	"sync/atomic"
)

var ErrQueueFull = errors.New(
	"queue full",
)

type Dispatcher struct {
	globalDepth atomic.Int64
	shards      []*RingBuffer

	mask uint64

	strategy RoutingStrategy
}

func NewDispatcher(
	nShards int,
	strategy RoutingStrategy,
) (*Dispatcher, error) {

	if nShards <= 0 {
		return nil, errors.New(
			"invalid shard count",
		)
	}

	if nShards&(nShards-1) != 0 {
		return nil, errors.New(
			"shard count must be power of two",
		)
	}

	shards := make(
		[]*RingBuffer,
		nShards,
	)

	for i := 0; i < nShards; i++ {
		shards[i] = NewRingBuffer()
	}

	d := &Dispatcher{
		shards:   shards,
		mask:     uint64(nShards - 1),
		strategy: strategy,
	}

	return d, nil
}

func (d *Dispatcher) hashShard(
	key uint64,
) int {

	key ^= key >> 33
	key *= 0xff51afd7ed558ccd
	key ^= key >> 33
	key *= 0xc4ceb9fe1a85ec53
	key ^= key >> 33

	return int(key & uint64(len(d.shards)-1))
}

func (d *Dispatcher) shardIndex(req Item) int {

	switch d.strategy {

	case RoutingP2C:

		a := d.hashShard(
			uint64(req.SessionID),
		)

		b := d.hashShard(
			uint64(req.SessionID) ^
				0x9e3779b97f4a7c15,
		)

		if d.shards[a].Len() <= d.shards[b].Len() {
			return a
		}

		return b

	default:

		return d.hashShard(
			uint64(req.SessionID),
		)
	}
}

func (d *Dispatcher) Dispatch(
	req Item,
) error {

	idx := d.shardIndex(req)

	ok := d.shards[idx].Enqueue(req)

	if !ok {
		return ErrQueueFull
	}

	return nil
}

func (d *Dispatcher) Shard(
	i int,
) *RingBuffer {

	return d.shards[i]
}

func (d *Dispatcher) TotalQueueDepth() int {
	return int(d.globalDepth.Load())
}

func (d *Dispatcher) NumShards() int {
	return len(d.shards)
}

func (d *Dispatcher) ShardStats(
	i int,
) (int, uint64) {

	q := d.shards[i]

	return q.Len(), q.DroppedTotal()
}
