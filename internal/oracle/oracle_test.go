//we test sequential allocation, custom initial timestamps, and concurrent allocation

package oracle

import (
	"sync"
	"testing"
)

func TestNext(t *testing.T) {
	o := New(100)

	tests := []uint64{101, 102, 103}

	for _, want := range tests {
		got := o.Next()

		if got != want {
			t.Fatalf("expected timestamp %d, got %d", want, got)
		}
	}
}

func TestCustomInitialTimestamp(t *testing.T) {
	o := New(500)

	got := o.Next()
	want := uint64(501)

	if got != want {
		t.Fatalf("expected timestamp %d, got %d", want, got)
	}
}

func TestConcurrentAllocation(t *testing.T) {
	const goroutines = 1000

	o := New(0)

	timestamps := make([]uint64, goroutines)

	var wg sync.WaitGroup

	for i := 0; i < goroutines; i++ {
		wg.Add(1)

		go func(index int) {
			defer wg.Done()
			timestamps[index] = o.Next()
		}(i)
	}

	wg.Wait()

	seen := make(map[uint64]bool, goroutines)

	for _, ts := range timestamps {
		if seen[ts] {
			t.Fatalf("duplicate timestamp allocated: %d", ts)
		}

		seen[ts] = true
	}

	if len(seen) != goroutines {
		t.Fatalf("expected %d unique timestamps, got %d", goroutines, len(seen))
	}
}
