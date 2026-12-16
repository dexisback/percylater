// implements snapshot reads inside a transaction
package percolator

import (
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/dexisback/percylater/internal/storage"
)

var writeVersion storage.Version

func (tx *Transaction) Read(rowKey, column string) ([]byte, bool, error) {
	//inspect the latest lock, including locks newer than our snapshot
	// lockVersion, locked := tx.client.store.Read(rowKey, lockColumn(column), ^uint64(0))
	if err := tx.resolveLockWithWait(rowKey, column); err != nil {
		return nil, false, err
	}
	// if locked && lockVersion.Timestamp <= tx.startTS {
	// 	if err := tx.resolveLock(rowKey, column, lockVersion); err != nil {
	// 		return nil, false, err
	// 	}
	// }
	var writeRecord WriteRecord
	exists := false

	for _, version := range tx.client.store.Versions(
		rowKey,
		writeColumn(column),
	) {
		if version.Timestamp > tx.startTS {
			continue
		}

		record, err := DecodeWriteRecord(version.Value)
		if err != nil {
			return nil, false, err
		}

		if record.Type == WritePut {
			writeVersion = version
			writeRecord = record
			exists = true
			break
		}
	}

	if !exists {
		return nil, false, nil
	}

	dataTS := writeRecord.StartTS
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

	// for _, version := range tx.client.store.Versions(
	//
	//	primaryRow,
	//	writeColumn(primaryColumn),
	//
	//	) {
	//		if len(version.Value) != 8 {
	//			continue
	//		}
	//
	//		if binary.BigEndian.Uint64(version.Value) == lock.StartTS {
	//			primaryCommit = version
	//			found = true
	//			break
	//		}
	//	}
	for _, version := range tx.client.store.Versions(
		primaryRow,
		writeColumn(primaryColumn),
	) {
		record, err := DecodeWriteRecord(version.Value)
		if err != nil {
			return fmt.Errorf("decode primary write record: %w", err)
		}

		if record.Type == WritePut && record.StartTS == lock.StartTS {
			primaryCommit = version
			found = true
			break
		}
	}

	if !found {
		//the primary has not commited. dont expose provisional data
		// return fmt.Errorf("transaction starting at %d is still locked", lock.StartTS)
		return fmt.Errorf(
			"%w: transaction starting at %d",
			errLockUnresolved,
			lock.StartTS,
		)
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

// helper. repeatedly inspect the lock until: the lock disappears, the lock gets resolved, the configured timeout expires
var errLockUnresolved = errors.New("lock is unresolved")

func (tx *Transaction) resolveLockWithWait(rowKey, column string) error {
	timeout := tx.client.config.LockWaitTimeout
	retryInterval := tx.client.config.LockRetryInterval

	if timeout <= 0 {
		return fmt.Errorf("lock wait timeout must be positive")
	}
	if retryInterval <= 0 {
		return fmt.Errorf("lock retry interval must be positive")
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	ticker := time.NewTicker(retryInterval)
	defer ticker.Stop()

	for {
		lockVersion, locked := tx.client.store.Read(
			rowKey,
			lockColumn(column),
			^uint64(0),
		)

		// No lock, or a lock newer than our snapshot: continue reading.
		if !locked || lockVersion.Timestamp > tx.startTS {
			return nil
		}

		err := tx.resolveLock(rowKey, column, lockVersion)
		if err == nil {
			return nil
		}

		// Only retry unresolved locks. Malformed metadata and other
		// errors should be returned immediately.
		if !errors.Is(err, errLockUnresolved) {
			return err
		}

		select {
		case <-timer.C:
			return fmt.Errorf(
				"timed out waiting for lock on %s/%s",
				rowKey,
				column,
			)
		case <-ticker.C:
		}
	}
}
