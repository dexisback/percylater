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

func (s *Store) ApplyMutationsAndDeleteIf(
	rowKey string,
	mutations []Mutation,
	deletions []VersionRef,
	check RowCheck,
) error {
	row := s.getRow(rowKey)
	return row.applyMutationsAndDeleteIf(mutations, deletions, check)
}

func (s *Store) getRow(key string) *Row {
	// First, check under a read lock.
	s.mu.RLock()
	row, exists := s.rows[key]
	s.mu.RUnlock()

	if exists {
		return row
	}

	// Row doesn't exist, acquire the write lock to create it.
	s.mu.Lock()
	defer s.mu.Unlock()

	// Another goroutine might have created this row while
	// we were waiting for the write lock. Check again.
	row, exists = s.rows[key]
	if exists {
		return row
	}

	// Nobody created it we can safely register a new row
	row = newRow()
	s.rows[key] = row

	return row
}

// Versions returns all versions of a column, newest first.
func (s *Store) Versions(rowKey, column string) []Version {
	row := s.getRow(rowKey)
	if row == nil {
		return nil
	}

	return row.getVersions(column)
}
