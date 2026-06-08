package batcher

import (
	"sync"
	"testing"
)

func BenchmarkRingBuffer(b *testing.B) {

	q := NewRingBuffer()

	var wg sync.WaitGroup

	wg.Add(1)

	go func() {

		defer wg.Done()

		var item Item

		for {
			q.Dequeue(&item)
		}
	}()

	b.ResetTimer()

	for i := 0; i < b.N; i++ {

		item := Item{
			RequestID: uint64(i),
		}

		for !q.Enqueue(item) {
		}
	}
}
