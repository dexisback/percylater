// implements snapshot reads inside a transaction
package percolator

import (
	"encoding/binary"
	"fmt"
)

func (tx *Transaction) Read(rowKey, column string) ([]byte, bool, error) {
	// if _, locked := tx.client.store.Read(rowKey, lockColumn(column), tx.startTS); locked {
	// 	return nil, false, fmt.Errorf("cell %s/%s is locked", rowKey, column)
	// }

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

//
