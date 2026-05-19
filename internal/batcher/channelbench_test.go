package batcher

import (
	"sync"
	"testing"
)

func BenchmarkChannelQueue(b *testing.B) {

	ch := make(chan Item, 4096)

	var wg sync.WaitGroup

	wg.Add(1)

	go func() {

		defer wg.Done()

		for {
			<-ch
		}
	}()

	b.ResetTimer()

	for i := 0; i < b.N; i++ {

		item := Item{
			RequestID: uint64(i),
		}

		ch <- item
	}
}
