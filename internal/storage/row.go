// Row: user_123
// │
// ├── Column: balance
// │   ├── TS 150 → 350
// │   ├── TS 120 → 400
// │   └── TS 100 → 500
// │
// └── Column: name
//     ├── TS 150 → "Amaan"
//     └── TS 100 → "A"

package storage

import "sync"

type Row struct {
	mu      sync.RWMutex
	columns map[string][]Version
}

func newRow() *Row {
	return &Row{
		columns: make(map[string][]Version),
	}
}
