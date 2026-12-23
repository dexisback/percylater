//rollback removes the provisional data and lock versions belonging to that transaciton.
// it obviously doesnt touch commited writes though

package percolator

import (
	"errors"
	"fmt"

	"github.com/dexisback/percylater/internal/storage"
)

var errPrimaryLockMissing = errors.New("primary lock missing")

// rollback removes this transaction's provisional writes.
// The primary rollback record acts as the authoritative abort marker.
func (tx *Transaction) rollback() error {
	if len(tx.writes) == 0 {
		return nil
	}

	primary := tx.writes[0]
	primaryID := primary.RowKey + "\x00" + primary.Column

	// Atomically mark the transaction as rolled back and remove
	// the primary's provisional data and lock.
	err := tx.client.store.ApplyMutationsAndDeleteIf(
		primary.RowKey,
		[]storage.Mutation{
			{
				Column:    writeColumn(primary.Column),
				Timestamp: tx.startTS,
				Value: (WriteRecord{
					Type:    WriteRollback,
					StartTS: tx.startTS,
				}).Encode(),
			},
		},
		[]storage.VersionRef{
			{Column: dataColumn(primary.Column), Timestamp: tx.startTS},
			{Column: lockColumn(primary.Column), Timestamp: tx.startTS},
		},
		func(read func(string, uint64) (storage.Version, bool)) error {
			version, exists := read(lockColumn(primary.Column), ^uint64(0))
			if !exists {
				return errPrimaryLockMissing
			}

			lock, err := DecodeLock(version.Value)
			if err != nil {
				return fmt.Errorf("decode primary lock: %w", err)
			}

			if lock.StartTS != tx.startTS ||
				lock.Primary != primaryID ||
				version.Timestamp != tx.startTS {
				return fmt.Errorf("primary lock is not owned by transaction %d", tx.startTS)
			}

			return nil
		},
	)

	if errors.Is(err, errPrimaryLockMissing) {
		// A missing lock may mean the primary was already committed.
		// Never clean up secondary locks if that happened.
		for _, version := range tx.client.store.Versions(
			primary.RowKey,
			writeColumn(primary.Column),
		) {
			record, decodeErr := DecodeWriteRecord(version.Value)
			if decodeErr != nil {
				return fmt.Errorf("decode primary write record: %w", decodeErr)
			}

			if (record.Type == WritePut || record.Type == WriteDelete) && record.StartTS == tx.startTS {
				return fmt.Errorf("transaction %d is already committed", tx.startTS)
			}
		}

		// No primary lock and no commit record: the primary was
		// never successfully prewritten, or was already cleaned up.
	} else if err != nil {
		return fmt.Errorf("rollback primary: %w", err)
	}

	// The primary is authoritative. Once its rollback marker exists,
	// remove provisional data and locks from the secondary cells.
	for _, write := range tx.writes[1:] {
		tx.client.store.DeleteVersions(write.RowKey, []storage.VersionRef{
			{Column: dataColumn(write.Column), Timestamp: tx.startTS},
			{Column: lockColumn(write.Column), Timestamp: tx.startTS},
		})
	}

	return nil
}
