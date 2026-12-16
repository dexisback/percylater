// implements snapshot reads inside a transaction
package percolator

func (tx *Transaction) Read(rowKey, column string) ([]byte, bool) {
	version, exists := tx.client.store.Read(
		rowKey,
		column,
		tx.startTS,
	)

	if !exists {
		return nil, false
	}

	return version.Value, true
}
