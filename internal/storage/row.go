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
	"strings"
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

func (r *Row) putVersion(column string, version Version, persist func() error) error {
	return r.applyMutations([]Mutation{
		{
			Column:    column,
			Timestamp: version.Timestamp,
			Value:     version.Value,
		},
	}, persist)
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

type Mutation struct {
	Column    string
	Timestamp uint64
	Value     []byte
}

// rowcheck inspects the row when the lock is alr held:
type RowCheck func(
	read func(column string, snapshotTS uint64) (Version, bool),
) error

func (r *Row) applyMutationsIf(mutations []Mutation, check RowCheck, persist func() error) error {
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
	// Persist the operation before making it visible in memory.
	if persist != nil {
		if err := persist(); err != nil {
			return fmt.Errorf("persist mutations: %w", err)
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

func (r *Row) applyMutations(mutations []Mutation, persist func() error) error {
	return r.applyMutationsIf(mutations, nil, persist)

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

func (r *Row) deleteVersions(versions []VersionRef, persist func() error) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if persist != nil {
		if err := persist(); err != nil {
			return fmt.Errorf("persist deletions: %w", err)
		}
	}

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

	return nil
}

// performs multiple changes to a single row automatically
// acquire Lock -> run condition check -> ensure incoming versions are valid and dont conflict with existing versions -> insert versions -> delete versions
func (r *Row) applyMutationsAndDeleteIf(
	mutations []Mutation,
	deletions []VersionRef,
	check RowCheck,
	persist func() error,
) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if check != nil {
		read := func(column string, snapshotTS uint64) (Version, bool) {
			return r.getVersionLocked(column, snapshotTS)
		}
		if err := check(read); err != nil {
			return err
		}
	}

	// Validate every insertion before modifying anything.
	seen := make(map[string]map[uint64]bool)

	for _, mutation := range mutations {
		if mutation.Column == "" {
			return fmt.Errorf("column cannot be empty")
		}

		if seen[mutation.Column] == nil {
			seen[mutation.Column] = make(map[uint64]bool)
		}

		if seen[mutation.Column][mutation.Timestamp] {
			return fmt.Errorf("duplicate timestamp in mutation batch")
		}
		seen[mutation.Column][mutation.Timestamp] = true

		for _, version := range r.columns[mutation.Column] {
			if version.Timestamp == mutation.Timestamp {
				return fmt.Errorf("version already exists")
			}
		}
	}
	if persist != nil {
		if err := persist(); err != nil {
			return fmt.Errorf("persist row operation: %w", err)
		}
	}
	// Insert all new versions.
	for _, mutation := range mutations {
		r.insertVersionLocked(mutation.Column, Version{
			Timestamp: mutation.Timestamp,
			Value:     append([]byte(nil), mutation.Value...),
		})
	}

	// Delete the requested exact versions.
	for _, ref := range deletions {
		versions := r.columns[ref.Column]

		for i, version := range versions {
			if version.Timestamp == ref.Timestamp {
				versions = append(versions[:i], versions[i+1:]...)
				break
			}
		}

		if len(versions) == 0 {
			delete(r.columns, ref.Column)
		} else {
			r.columns[ref.Column] = versions
		}
	}

	return nil
}

func (r *Row) getVersions(column string) []Version {
	r.mu.RLock()
	defer r.mu.RUnlock()

	versions := r.columns[column]
	result := make([]Version, len(versions))

	for i, version := range versions {
		result[i] = Version{
			Timestamp: version.Timestamp,
			Value:     slices.Clone(version.Value),
		}
	}

	return result
}

// jus a helper nvm:
func (r *Row) maxTimestamp() uint64 {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var max uint64

	for _, versions := range r.columns {
		for _, version := range versions {
			if version.Timestamp > max {
				max = version.Timestamp
			}
		}
	}

	return max
}

// collectColumnPrefix appends the newest version of each column starting with prefix.
func (r *Row) collectColumnPrefix(rowKey, prefix string, out []CellVersion) []CellVersion {
	r.mu.RLock()
	defer r.mu.RUnlock()

	for col, versions := range r.columns {
		if len(versions) == 0 || !strings.HasPrefix(col, prefix) {
			continue
		}
		out = append(out, CellVersion{
			RowKey:    rowKey,
			Column:    col,
			Timestamp: versions[0].Timestamp,
			Value:     slices.Clone(versions[0].Value),
		})
	}

	return out
}

// persist is a callback that lets Row ask Store to write an operation to the WAL before modifying memory.
// Why a callback instead of directly calling WAL.Append() inside Row?
// Because Row shouldn't know about the WAL. Its responsibility is managing row data and synchronization. Store owns the storage lifecycle, including the WAL.
