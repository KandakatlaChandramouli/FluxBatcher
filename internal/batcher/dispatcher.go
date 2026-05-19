package batcher

import (
	"errors"
	"hash/fnv"
	"sync/atomic"
)

var ErrQueueFull = errors.New(
	"queue full",
)

type Dispatcher struct {
	globalDepth atomic.Int64
	shards      []*Queue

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
		[]*Queue,
		nShards,
	)

	for i := 0; i < nShards; i++ {
		shards[i] = NewQueue()
	}

	d := &Dispatcher{
		shards:   shards,
		mask:     uint64(nShards - 1),
		strategy: strategy,
	}

	return d, nil
}

func (d *Dispatcher) hashShard(
	sessionID uint64,
) uint64 {

	h := fnv.New64a()

	var b [8]byte

	b[0] = byte(sessionID)
	b[1] = byte(sessionID >> 8)
	b[2] = byte(sessionID >> 16)
	b[3] = byte(sessionID >> 24)
	b[4] = byte(sessionID >> 32)
	b[5] = byte(sessionID >> 40)
	b[6] = byte(sessionID >> 48)
	b[7] = byte(sessionID >> 56)

	_, _ = h.Write(b[:])

	return h.Sum64() & d.mask
}

func (d *Dispatcher) shardIndex(
	req *Item,
) uint64 {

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

	idx := d.shardIndex(&req)

	err := d.shards[idx].Enqueue(req)

	if err == nil {
		d.globalDepth.Add(1)
	}

	return err
}

func (d *Dispatcher) Shard(
	i int,
) *Queue {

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
