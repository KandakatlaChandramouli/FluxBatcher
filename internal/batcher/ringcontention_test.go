package batcher

import (
	"sync"
	"testing"
)

func BenchmarkRingBufferContention(b *testing.B) {

	q, err := NewRingQueue(1024)

	if err != nil {
		b.Fatal(err)
	}

	const producers = 16

	var wg sync.WaitGroup

	wg.Add(producers)

	for p := 0; p < producers; p++ {

		go func(id int) {

			defer wg.Done()

			for {

				item := Item{
					RequestID: uint64(id),
				}

				for !q.Enqueue(item) {
				}
			}
		}(p)
	}

	var item Item

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		q.Dequeue(&item)
	}
}
