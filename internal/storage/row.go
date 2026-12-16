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

import (
	"slices"
	"sync"
)

type Row struct {
	mu      sync.RWMutex
	columns map[string][]Version
}

func newRow() *Row {
	return &Row{
		columns: make(map[string][]Version),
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

//TODO: make row deletion possible 🥰🥰🥰🥰🥰

func (r *Row) putVersion(column string, version Version) {
	r.mu.Lock()
	defer r.mu.Unlock()

	// Copy the value so the caller cannot mutate our stored data.
	version.Value = slices.Clone(version.Value)

	versions := r.columns[column]

	//insert the version at the current index
	index := 0
	for index < len(versions) &&
		versions[index].Timestamp > version.Timestamp {
		index++
	}

	versions = append(versions, Version{})
	copy(versions[index+1:], versions[index:])
	versions[index] = version

	r.columns[column] = versions
}

func (r *Row) getVersion(column string, snapshotTS uint64) (Version, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	versions, exists := r.columns[column]
	if !exists {
		return Version{}, false
	}

	//since versions are sorted newest first, the first visible version is the one we need
	for _, version := range versions {
		if version.Timestamp <= snapshotTS {
			version.Value = slices.Clone(version.Value) //return a copy to protect internal storage
			return version, true
		}
	}

	return Version{}, false
}

//TODO 🥰🥰: duplicate versions are not rejected yet.

func (s *Store) Put(rowKey, column string, timestamp uint64, value []byte) {
	row := s.getRow(rowKey) //put calls getRow, which creates the row if it doesnt exist (unlike Read())

	row.putVersion(column, Version{
		Timestamp: int64(timestamp),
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
