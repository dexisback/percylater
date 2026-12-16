// central storage that owns our data for bigtable
// owns :
// - all rows in our storage
// - synchronisation for accessing the row collection
// - the lifecycle for storage instance
package storage

import "sync"

type Store struct {
	mu   sync.RWMutex
	rows map[string]*Row
}

func NewStore() *Store {
	return &Store{
		rows: make(map[string]*Row),
	}
}

//our storage engine will be conceptually implemented like this:
// Store
//  ├── row_1
//  │    ├── column_1
//  │    └── column_2
//  │
//  ├── row_2
//  │    ├── column_1
//  │    └── column_2
//  │
//  └── row_3
//       └── column_1

//NOTE: We use *Row rather than Row because each row will eventually contain its own mutex. We don't want to copy mutexes when working with rows
//- Store.mu: protects the rows map itself.
//- Row.mu: protects the contents of an individual row
