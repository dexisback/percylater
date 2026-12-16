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
	"fmt"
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

func (r *Row) putVersion(column string, version Version) error {
	return r.applyMutations([]Mutation{
		{
			Column:    column,
			Timestamp: version.Timestamp,
			Value:     version.Value,
		},
	})
}

func (r *Row) getVersion(column string, snapshotTS uint64) (Version, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	return r.getVersionLocked(column, snapshotTS) //refactor getVersion() so we can also read a version when the row lock is already held

}

func (r *Row) getVersionLocked(column string, snapshotTS uint64) (Version, bool) {
	versions, exists := r.columns[column]
	if !exists {
		return Version{}, false
	}

	for _, version := range versions {
		if version.Timestamp <= snapshotTS {
			version.Value = slices.Clone(version.Value)
			return version, true
		}
	}

	return Version{}, false
}

//TODO 🥰🥰: duplicate versions are not rejected yet.

type Mutation struct {
	Column    string
	Timestamp uint64
	Value     []byte
}

// rowcheck inspects the row when the lock is alr held:
type RowCheck func(
	read func(column string, snapshotTS uint64) (Version, bool),
) error

func (r *Row) applyMutationsIf(mutations []Mutation, check RowCheck) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	// Reads performed by the condition use the lock we already hold.
	read := func(column string, snapshotTS uint64) (Version, bool) {
		return r.getVersionLocked(column, snapshotTS)
	}

	if check != nil {
		if err := check(read); err != nil {
			return err
		}
	}

	// Validate the entire batch before applying anything.
	for i, mutation := range mutations {
		if mutation.Column == "" {
			return fmt.Errorf("mutation %d: column cannot be empty", i)
		}

		for j := 0; j < i; j++ {
			previous := mutations[j]
			if previous.Column == mutation.Column &&
				previous.Timestamp == mutation.Timestamp {
				return fmt.Errorf(
					"mutation %d: duplicate timestamp %d for column %s",
					i, mutation.Timestamp, mutation.Column,
				)
			}
		}

		for _, existing := range r.columns[mutation.Column] {
			if existing.Timestamp == mutation.Timestamp {
				return fmt.Errorf(
					"mutation %d: timestamp %d already exists for column %s",
					i, mutation.Timestamp, mutation.Column,
				)
			}
		}
	}

	for _, mutation := range mutations {
		r.insertVersionLocked(mutation.Column, Version{
			Timestamp: mutation.Timestamp,
			Value:     slices.Clone(mutation.Value),
		})
	}

	return nil
}

func (r *Row) applyMutations(mutations []Mutation) error {
	return r.applyMutationsIf(mutations, nil)

}

func (r *Row) insertVersionLocked(column string, version Version) {
	versions := r.columns[column]

	//sort by descending timestamp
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

type VersionRef struct {
	Column    string
	Timestamp uint64
}

func (r *Row) deleteVersions(versions []VersionRef) {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, target := range versions {
		existing := r.columns[target.Column]

		for i, version := range existing {
			if version.Timestamp == target.Timestamp {
				existing = append(existing[:i], existing[i+1:]...)
				break
			}
		}

		if len(existing) == 0 {
			delete(r.columns, target.Column)
		} else {
			r.columns[target.Column] = existing
		}
	}
}
