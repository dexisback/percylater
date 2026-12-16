// implements snapshot reads inside a transaction
package percolator

import (
	"encoding/binary"
	"fmt"
	"strings"

	"github.com/dexisback/percylater/internal/storage"
)

func (tx *Transaction) Read(rowKey, column string) ([]byte, bool, error) {
	//inspect the latest lock, including locks newer than our snapshot
	lockVersion, locked := tx.client.store.Read(rowKey, lockColumn(column), ^uint64(0))

	if locked && lockVersion.Timestamp <= tx.startTS {
		if err := tx.resolveLock(rowKey, column, lockVersion); err != nil {
			return nil, false, err
		}
	}

	writeVersion, exists := tx.client.store.Read(
		rowKey,
		writeColumn(column),
		tx.startTS,
	)
	if !exists {
		return nil, false, nil
	}

	if len(writeVersion.Value) != 8 {
		return nil, false, fmt.Errorf("invalid write record for %s/%s", rowKey, column)
	}

	dataTS := binary.BigEndian.Uint64(writeVersion.Value)
	dataVersion, exists := tx.client.store.Read(
		rowKey,
		dataColumn(column),
		dataTS,
	)
	if !exists || dataVersion.Timestamp != dataTS {
		return nil, false, fmt.Errorf("missing data for %s/%s at timestamp %d", rowKey, column, dataTS)
	}

	return dataVersion.Value, true, nil
}

// resolveLock determines whether the tx owning this lock ever commited
func (tx *Transaction) resolveLock(rowKey, column string, lockVersion storage.Version) error {
	lock, err := DecodeLock(lockVersion.Value)
	if err != nil {
		return fmt.Errorf("decode lock: %w", err)
	}
	if lock.StartTS != lockVersion.Timestamp {
		return fmt.Errorf("lock timestamp mismatch: expected %d, got %d", lockVersion.Timestamp, lock.StartTS)

	}

	separator := strings.IndexByte(lock.Primary, '\x00')
	if separator < 0 {
		return fmt.Errorf("Invalid primary cell identifier")
	}

	primaryRow := lock.Primary[:separator]
	primaryColumn := lock.Primary[separator+1:]

	//search the primary's historical write records for this tx :
	var primaryCommit storage.Version
	found := false

	for _, version := range tx.client.store.Versions(
		primaryRow,
		writeColumn(primaryColumn),
	) {
		if len(version.Value) != 8 {
			continue
		}

		if binary.BigEndian.Uint64(version.Value) == lock.StartTS {
			primaryCommit = version
			found = true
			break
		}
	}

	if !found {
		//the primary has not commited. dont expose provisional data
		return fmt.Errorf("transaction starting at %d is still locked", lock.StartTS)
	}
	// The primary's commit timestamp is the commit timestamp for every cell.
	commitTS := primaryCommit.Timestamp
	writeValue := make([]byte, 8)
	binary.BigEndian.PutUint64(writeValue, lock.StartTS)

	// finish committing this secondary and remove its lock atomically
	err = tx.client.store.ApplyMutationsAndDeleteIf(
		rowKey,
		[]storage.Mutation{
			{
				Column:    writeColumn(column),
				Timestamp: commitTS,
				Value:     writeValue,
			},
		},
		[]storage.VersionRef{
			{
				Column:    lockColumn(column),
				Timestamp: lock.StartTS,
			},
		},
		func(read func(string, uint64) (storage.Version, bool)) error {
			current, exists := read(lockColumn(column), ^uint64(0))
			if !exists || current.Timestamp != lock.StartTS {
				return fmt.Errorf("secondary lock no longer exists")
			}

			currentLock, err := DecodeLock(current.Value)
			if err != nil {
				return fmt.Errorf("decode secondary lock: %w", err)
			}

			if currentLock.StartTS != lock.StartTS ||
				currentLock.Primary != lock.Primary {
				return fmt.Errorf("secondary lock ownership mismatch")
			}

			return nil
		},
	)
	if err != nil {
		return fmt.Errorf("resolve secondary lock: %w", err)
	}

	return nil

}
