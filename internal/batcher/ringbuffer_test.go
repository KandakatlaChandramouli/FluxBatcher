package batcher

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestRingBufferBasic(t *testing.T) {

	rb, err := NewRingBuffer(1024)

	if err != nil {
		t.Fatal(err)
	}

	const total = 10000

	var produced atomic.Uint64
	var consumed atomic.Uint64

	var wg sync.WaitGroup

	wg.Add(4)

	for p := 0; p < 4; p++ {

		go func(id uint64) {

			defer wg.Done()

			for i := 0; i < total; i++ {

				item := Item{
					RequestID: produced.Add(1),
				}

				for !rb.Enqueue(item) {
				}
			}

		}(uint64(p))
	}

	seen := make(map[uint64]struct{})

	for consumed.Load() < total*4 {

		var item Item

		if rb.Dequeue(&item) {

			if _, exists := seen[item.RequestID]; exists {
				t.Fatalf(
					"duplicate request id: %d",
					item.RequestID,
				)
			}

			seen[item.RequestID] = struct{}{}

			consumed.Add(1)
		}
	}

	wg.Wait()

	if consumed.Load() != total*4 {
		t.Fatalf(
			"consumed mismatch: got=%d expected=%d",
			consumed.Load(),
			total*4,
		)
	}

	if uint64(len(seen)) != total*4 {
		t.Fatalf(
			"seen mismatch: got=%d expected=%d",
			len(seen),
			total*4,
		)
	}
}

func TestRingBufferWraparound(t *testing.T) {

	rb, err := NewRingBuffer(8)

	if err != nil {
		t.Fatal(err)
	}

	const total = 200000

	var produced atomic.Uint64
	var consumed atomic.Uint64

	var wg sync.WaitGroup

	wg.Add(4)

	for p := 0; p < 4; p++ {

		go func() {

			defer wg.Done()

			for i := 0; i < total; i++ {

				id := produced.Add(1)

				item := Item{
					RequestID: id,
				}

				for !rb.Enqueue(item) {
				}
			}
		}()
	}

	seen := make(map[uint64]struct{})

	for consumed.Load() < total*4 {

		var item Item

		if rb.Dequeue(&item) {

			if _, exists := seen[item.RequestID]; exists {

				t.Fatalf(
					"duplicate item detected: %d",
					item.RequestID,
				)
			}

			seen[item.RequestID] = struct{}{}

			consumed.Add(1)
		}
	}

	wg.Wait()

	expected := uint64(total * 4)

	if consumed.Load() != expected {

		t.Fatalf(
			"consumed mismatch: got=%d expected=%d",
			consumed.Load(),
			expected,
		)
	}

	if uint64(len(seen)) != expected {

		t.Fatalf(
			"seen mismatch: got=%d expected=%d",
			len(seen),
			expected,
		)
	}
}
