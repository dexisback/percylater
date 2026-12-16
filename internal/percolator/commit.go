// gonna implement commit()
package percolator

import (
	"encoding/binary"
	"fmt"

	"github.com/dexisback/percylater/internal/storage"
)

//this does:
//obtains a fresh commitTS from the timestamp oracle
// write the primary's commit record and remove its lock atomically
// commit secondary cells afterwards by writing their commit records and removing their locks

//NOTE: the primary cell is tx.writes[0]

// this only implements the primary commit
func (tx *Transaction) commitPrimary() error {
	if len(tx.writes) == 0 {
		return fmt.Errorf("cannot commit transaction with no writes")
	}

	primary := tx.writes[0]
	primaryID := primary.RowKey + "\x00" + primary.Column

	commitTS := tx.client.oracle.Next() //allocate a fresh timestamp for this commit

	writeValue := make([]byte, 8) //the write record stores the fresh timestamp for this commit
	binary.BigEndian.PutUint64(writeValue, tx.startTS)

	err := tx.client.store.ApplyMutationsAndDeleteIf(
		primary.RowKey,
		[]storage.Mutation{ //inserting a new entry into the write: column
			{
				Column:    writeColumn(primary.Column),
				Timestamp: commitTS,
				Value:     writeValue,
			},
		},
		[]storage.VersionRef{ //this is what we're deleting (deleting the primary lock created during prewrite). note that we're deleting a specific version of the lock, not the entire column
			{
				Column:    lockColumn(primary.Column),
				Timestamp: tx.startTS,
			},
		},
		func(read func(string, uint64) (storage.Version, bool)) error { //"before commiting, check that the primary lock still exists, if not, abort"
			lockVersion, exists := read(
				lockColumn(primary.Column),
				^uint64(0), //latest version of the lock, regardless of the timestamp (biggest version of the lock)

			)

			if !exists || lockVersion.Timestamp != tx.startTS {
				return fmt.Errorf("primary lock not found")
			}

			lock, err := DecodeLock(lockVersion.Value)
			if err != nil {
				return fmt.Errorf("decode primary lock: %w", err)
			}

			if lock.StartTS != tx.startTS || lock.Primary != primaryID {
				return fmt.Errorf("primary lock does not belong to this transaction")
			}

			return nil
		},
	)

	if err != nil {
		return fmt.Errorf("primary commit failed: %w", err)
	}

	tx.commitTS = commitTS
	return nil
}

//note: storing the start timestamp because when reading later, percolator needs to know which data version was commited
