// for v1, we're implementing this as a thread safe, in memory counter .
// google's actual implementation uses a timestamp allocation service, mine is a delibarate single process simplification
package oracle

import "sync"

type Oracle struct {
	mu      sync.Mutex
	current uint64
}

func New(initialTimestamp uint64) *Oracle {
	return &Oracle{
		current: initialTimestamp,
	}
}

func (o *Oracle) Next() uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.current++
	return o.current
}
