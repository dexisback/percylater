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

func (s *Store) Put(rowKey, column string, timestamp uint64, value []byte) error {
	row := s.getRow(rowKey) //put calls getRow, which creates the row if it doesnt exist (unlike Read())

	return row.putVersion(column, Version{
		Timestamp: timestamp,
		Value:     value,
	})
}

func (s *Store) Read(rowKey, column string, snapshotTS uint64) (Version, bool) {
	s.mu.RLock()
	row, exists := s.rows[rowKey]
	s.mu.RUnlock()
	if !exists {
		return Version{}, false
	}
	//else:
	return row.getVersion(column, snapshotTS)
}

// ApplyMutations automatically applies multiple mutations to one row
func (s *Store) ApplyMutations(rowKey string, mutations []Mutation) error {
	row := s.getRow(rowKey)
	return row.applyMutations(mutations)
}

func (s *Store) ApplyMutationsIf(
	rowKey string,
	mutations []Mutation,
	check RowCheck,
) error {
	row := s.getRow(rowKey)
	return row.applyMutationsIf(mutations, check)
}

func (s *Store) DeleteVersions(rowKey string, versions []VersionRef) {
	s.mu.RLock()
	row := s.rows[rowKey]
	s.mu.RUnlock()

	if row == nil {
		return
	}

	row.deleteVersions(versions)
}
