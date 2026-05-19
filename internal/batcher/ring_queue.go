package batcher

type RingQueue struct {
	rb *RingBuffer
}

func NewRingQueue(capacity uint64) (*RingQueue, error) {

	rb, err := NewRingBuffer(capacity)

	if err != nil {
		return nil, err
	}

	return &RingQueue{
		rb: rb,
	}, nil
}

func (q *RingQueue) Enqueue(item Item) bool {
	return q.rb.Enqueue(item)
}

func (q *RingQueue) Dequeue(dst *Item) bool {
	return q.rb.Dequeue(dst)
}
