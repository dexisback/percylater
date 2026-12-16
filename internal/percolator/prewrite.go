package percolator

import (
	"encoding/json"
	"fmt"
)

//this is where the first phase happens of 2pc
//flow: for every cell in a transaction's write cell:
// 1:check whether another transaction already holds a lock
//2:check for a commited write newer than our startTS
//3:if either 1/2 => reject the prewrite
//4: if not -> write provisional data and acquire the lock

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

//NOTE: write record's timestamp is the commit timestamp, while its value identifies the transaction's start timestamp.
