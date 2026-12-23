package percolator

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/dexisback/percylater/internal/storage"
)

var errTxConflict = errors.New("transaction conflict")

type txConflictError struct {
	msg string
}

func (e txConflictError) Error() string { return e.msg }
func (e txConflictError) Unwrap() error { return errTxConflict }

//this is where the first phase happens of 2pc
//flow: for every cell in a transaction's write cell:
// 1:check whether another transaction already holds a lock
//2:check for a commited write newer than our startTS
//3:if either 1/2 => reject the prewrite
//4: if not -> write provisional data and acquire the lock

const (
	dataPrefix  = "data:"
	lockPrefix  = "lock:"
	writePrefix = "write:"
)

type Lock struct {
	Primary       string   `json:"primary"`
	StartTS       uint64   `json:"start_ts"`
	Delete        bool     `json:"delete,omitempty"`
	ObserverChain []string `json:"observer_chain,omitempty"`
}

func (l Lock) Encode() ([]byte, error) {
	data, err := json.Marshal(l)
	if err != nil {
		return nil, fmt.Errorf("encode lock: %w", err)
	}
	return data, nil
}

func DecodeLock(value []byte) (Lock, error) {
	var lock Lock

	if err := json.Unmarshal(value, &lock); err != nil {
		return Lock{}, fmt.Errorf("decode lock: %w", err)
	}

	return lock, nil
}

func dataColumn(column string) string {
	return dataPrefix + column
}
func lockColumn(column string) string {
	return lockPrefix + column
}
func writeColumn(column string) string {
	return writePrefix + column
}

// NOTE: write record's timestamp is the commit timestamp, while its value identifies the transaction's start timestamp.
func (tx *Transaction) prewrite() error {
	if len(tx.writes) == 0 {
		return nil
	}

	//the first write is the transaction's primary cell
	primary := tx.writes[0].RowKey + "\x00" + tx.writes[0].Column

	for i, write := range tx.writes {
		isInternalAck := i == 0 && tx.ack != nil && write.RowKey == tx.ack.RowKey && write.Column == tx.ack.AckColumn
		if !isInternalAck && isReservedColumn(write.Column) {
			err := fmt.Errorf("cannot write to reserved column %q", write.Column)
			if i > 0 {
				if rollbackErr := tx.rollback(); rollbackErr != nil {
					return fmt.Errorf("%w (rollback also failed: %v)", err, rollbackErr)
				}
			}
			return err
		}

		lockValue, err := (Lock{
			Primary:       primary,
			StartTS:       tx.startTS,
			Delete:        write.Delete,
			ObserverChain: tx.observerChain,
		}).Encode()
		if err != nil {
			if i > 0 {
				rollbacErr := tx.rollback()
				if rollbacErr != nil {
					return fmt.Errorf("encode lock: %w, (rollback also failed: %w ) ", err, rollbacErr)
				}
			}
			return err
		}

		mutations := make([]storage.Mutation, 0, 2)
		if !write.Delete {
			mutations = append(mutations, storage.Mutation{
				Column:    dataColumn(write.Column),
				Timestamp: tx.startTS,
				Value:     write.Value,
			})
		}
		mutations = append(mutations, storage.Mutation{
			Column:    lockColumn(write.Column),
			Timestamp: tx.startTS,
			Value:     lockValue,
		})

		err = tx.client.store.ApplyMutationsIf(
			write.RowKey,
			mutations,
			func(read func(string, uint64) (storage.Version, bool)) error {
				// Any existing lock means another transaction owns this cell.
				if _, exists := read(lockColumn(write.Column), ^uint64(0)); exists {
					return txConflictError{msg: fmt.Sprintf("cell %s/%s is locked", write.RowKey, write.Column)}
				}

				//reject a tx whose startTS alr has a rollback marker:
				previous, exists := read(writeColumn(write.Column), tx.startTS)
				if exists && previous.Timestamp == tx.startTS {
					record, err := DecodeWriteRecord(previous.Value)
					if err != nil {
						return fmt.Errorf("decode rollback record: %w", err)
					}
					if record.Type == WriteRollback && record.StartTS == tx.startTS {
						return fmt.Errorf("transaction starting at %d is already rolled back", tx.startTS)
					}
				}

				// A newer committed write means this transaction has a conflict.
				latest, exists := read(writeColumn(write.Column), ^uint64(0))
				if exists && latest.Timestamp > tx.startTS {
					return txConflictError{msg: fmt.Sprintf("write conflict on %s/%s", write.RowKey, write.Column)}
				}

				return nil
			},
		)

		if err != nil {
			if i > 0 {
				rollbackErr := tx.rollback()
				if rollbackErr != nil {
					return fmt.Errorf("prewrite failed: %w (rollback also failed: %v)", err, rollbackErr)
				}
			}
			return fmt.Errorf("prewrite failed: %w", err)
		}
	}

	return nil
}

//uint64(0) is the maximum possible uint64. We use it to read the latest version, rather than restricting the read to the transaction's snapshot.
