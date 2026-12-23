// gonna implement commit()
package percolator

import (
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

	writeType := WritePut
	if primary.Delete {
		writeType = WriteDelete
	}

	mutations, err := tx.client.buildCommitMutations(
		primary.RowKey,
		primary.Column,
		writeType,
		tx.startTS,
		commitTS,
		tx.observerChain,
	)
	if err != nil {
		return fmt.Errorf("primary commit failed: %w", err)
	}

	deletions := []storage.VersionRef{ //deleting the specific lock version created during prewrite
		{
			Column:    lockColumn(primary.Column),
			Timestamp: tx.startTS,
		},
	}
	if tx.ack != nil && primary.RowKey == tx.ack.RowKey && primary.Column == tx.ack.AckColumn {
		deletions = append(deletions, tx.client.acknowledgedNotifyRefs(
			tx.ack.ObserverID,
			tx.ack.RowKey,
			tx.ack.WatchedColumn,
			tx.startTS,
		)...)
	}

	err = tx.client.store.ApplyMutationsAndDeleteIf(
		primary.RowKey,
		mutations,
		deletions,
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

//---------------------------------

//atp, primary is commited, once primary is commited, the $tx  is commited, even if some secondary locks have not been removed yet
//for every secondary cell, we :
//insert its write record using the same commitTS
// remove its lock
// verify that the lock belongs to this tx

func (tx *Transaction) commitSecondaries() error {
	primary := tx.writes[0]
	primaryID := primary.RowKey + "\x00" + primary.Column

	for _, write := range tx.writes[1:] {
		writeType := WritePut
		if write.Delete {
			writeType = WriteDelete
		}
		mutations, err := tx.client.buildCommitMutations(
			write.RowKey,
			write.Column,
			writeType,
			tx.startTS,
			tx.commitTS,
			tx.observerChain,
		)
		if err != nil {
			return fmt.Errorf("commit secondary %s/%s: %w", write.RowKey, write.Column, err)
		}

		err = tx.client.store.ApplyMutationsAndDeleteIf(
			write.RowKey,
			mutations,
			[]storage.VersionRef{
				{
					Column:    lockColumn(write.Column),
					Timestamp: tx.startTS,
				},
			},
			func(read func(string, uint64) (storage.Version, bool)) error {
				lockVersion, exists := read(
					lockColumn(write.Column),
					^uint64(0),
				)

				if !exists || lockVersion.Timestamp != tx.startTS {
					return fmt.Errorf("secondary lock not found")
				}

				lock, err := DecodeLock(lockVersion.Value)
				if err != nil {
					return fmt.Errorf("decode secondary lock: %w", err)
				}

				if lock.StartTS != tx.startTS || lock.Primary != primaryID {
					return fmt.Errorf("secondary lock does not belong to this transaction")
				}

				return nil
			},
		)

		if err != nil {
			return fmt.Errorf(
				"commit secondary %s/%s: %w",
				write.RowKey,
				write.Column,
				err,
			)
		}
	}

	return nil
}

//TODO: 🥰 add recovery/ cleanup for secondary locks, right now the cleanup(rollback()) rollsback everything. but the primary might be alr commited, so we need a secondary ke liye special cleanup kinda

func (tx *Transaction) Commit() error {
	if len(tx.writes) == 0 {
		return fmt.Errorf("transaction is empty")
	}

	if tx.commitTS != 0 {
		return fmt.Errorf("transaction is already committed")
	}

	//phase 1: acquire locks and provisional data
	if err := tx.prewrite(); err != nil {
		return fmt.Errorf("prewrite failed: %w", err)
	}
	//phase 2a: commit the primary , this is the global commit point
	if err := tx.commitPrimary(); err != nil {
		tx.rollback()
		return fmt.Errorf("primary commit failed: %w", err)
	}
	//phase 2b: commit the remaining cells. never rollback after the primary has commited
	if err := tx.commitSecondaries(); err != nil {
		tx.client.signalWorkers()
		return fmt.Errorf("secondary commit failed: %w", err)
	}
	tx.client.signalWorkers()
	return nil
}

//TODO 2: 🥰 address idempotency for secondary commit, if secondary commit fails, calling Commit() again wont retry it.
