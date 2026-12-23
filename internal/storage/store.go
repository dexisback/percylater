// central storage that owns our data for bigtable
// owns :
// - all rows in our storage
// - synchronisation for accessing the row collection
// - the lifecycle for storage instance
package storage

import (
	"slices"
	"strings"
	"sync"
)

// CellVersion represents the latest stored version of a matching cell.
type CellVersion struct {
	RowKey    string
	Column    string
	Timestamp uint64
	Value     []byte
}

type Store struct {
	mu   sync.RWMutex
	rows map[string]*Row
	wal  *WAL
}

func NewStore() *Store {
	return newStore(nil)
}

func NewStoreWithWAL(wal *WAL) *Store {
	return newStore(wal)
}

func newStore(wal *WAL) *Store {
	return &Store{
		rows: make(map[string]*Row),
		wal:  wal,
	}
}

func (s *Store) Put(rowKey, column string, timestamp uint64, value []byte) error {
	row := s.getRow(rowKey)
	mutation := Mutation{
		Column:    column,
		Timestamp: timestamp,
		Value:     value,
	}

	persist := s.persistFunc(WALRecord{
		RowKey:    rowKey,
		Mutations: []Mutation{mutation},
	})

	return row.putVersion(column, Version{
		Timestamp: timestamp,
		Value:     value,
	}, persist)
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

func (s *Store) ApplyMutations(
	rowKey string,
	mutations []Mutation,
) error {
	row := s.getRow(rowKey)

	persist := s.persistFunc(WALRecord{
		RowKey:    rowKey,
		Mutations: mutations,
	})

	return row.applyMutations(mutations, persist)
}

func (s *Store) ApplyMutationsIf(
	rowKey string,
	mutations []Mutation,
	check RowCheck,
) error {
	row := s.getRow(rowKey)

	persist := s.persistFunc(WALRecord{
		RowKey:    rowKey,
		Mutations: mutations,
	})

	return row.applyMutationsIf(mutations, check, persist)
}

//
// func (s *Store) DeleteVersions(rowKey string, versions []VersionRef) {
// 	s.mu.RLock()
// 	row := s.rows[rowKey]
// 	s.mu.RUnlock()
//
// 	if row == nil {
// 		return
// 	}
//
// 	row.deleteVersions(versions)
// }

func (s *Store) DeleteVersions(
	rowKey string,
	versions []VersionRef,
) error {
	s.mu.RLock()
	row := s.rows[rowKey]
	s.mu.RUnlock()

	if row == nil {
		return nil
	}

	persist := s.persistFunc(WALRecord{
		RowKey:    rowKey,
		Deletions: versions,
	})

	return row.deleteVersions(versions, persist)
}

func (s *Store) ApplyMutationsAndDeleteIf(
	rowKey string,
	mutations []Mutation,
	deletions []VersionRef,
	check RowCheck,
) error {
	row := s.getRow(rowKey)

	persist := s.persistFunc(WALRecord{
		RowKey:    rowKey,
		Mutations: mutations,
		Deletions: deletions,
	})

	return row.applyMutationsAndDeleteIf(
		mutations,
		deletions,
		check,
		persist,
	)
}

func (s *Store) persistFunc(record WALRecord) func() error {
	if s.wal == nil {
		return nil
	}

	return func() error {
		return s.wal.Append(record)
	}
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
	s.mu.RLock()
	row := s.rows[rowKey]
	s.mu.RUnlock()

	if row == nil {
		return nil
	}

	return row.getVersions(column)
}

func (s *Store) MaxTimestamp() uint64 {
	s.mu.RLock()

	rows := make([]*Row, 0, len(s.rows))
	for _, row := range s.rows {
		rows = append(rows, row) //we're copying the pointers to the existing rows, not copying the actual row data in itself!
	}

	s.mu.RUnlock()

	var max uint64

	for _, row := range rows {
		if timestamp := row.maxTimestamp(); timestamp > max {
			max = timestamp
		}
	}

	return max
}

//the store contains a map of rows. each row contains multiple columns, and each column contains multiple versions
//we need to find the highest timestamp across all rows and all columns

// ScanColumnPrefix returns the latest version of every cell whose column starts
// with prefix, sorted deterministically by (RowKey, Column).
func (s *Store) ScanColumnPrefix(prefix string) []CellVersion {
	return s.ScanRowPrefix("", prefix)
}

// ScanRowPrefix returns the latest version of every cell whose rowKey starts with
// rowPrefix and whose column starts with colPrefix, sorted deterministically.
func (s *Store) ScanRowPrefix(rowPrefix, colPrefix string) []CellVersion {
	type rowRef struct {
		key string
		row *Row
	}

	s.mu.RLock()
	refs := make([]rowRef, 0)
	for key, row := range s.rows {
		if rowPrefix == "" || strings.HasPrefix(key, rowPrefix) {
			refs = append(refs, rowRef{key: key, row: row})
		}
	}
	s.mu.RUnlock()

	var results []CellVersion
	for _, ref := range refs {
		results = ref.row.collectColumnPrefix(ref.key, colPrefix, results)
	}

	slices.SortFunc(results, func(a, b CellVersion) int {
		if c := strings.Compare(a.RowKey, b.RowKey); c != 0 {
			return c
		}
		return strings.Compare(a.Column, b.Column)
	})

	return results
}

func (s *Store) SetWALSync(enabled bool) {
	if s.wal != nil {
		s.wal.SetSync(enabled)
	}
}

func (s *Store) SyncWAL() error {
	if s.wal != nil {
		return s.wal.Sync()
	}
	return nil
}
