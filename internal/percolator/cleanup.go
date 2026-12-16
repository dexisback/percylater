//rollback removes the provisional data and lock versions belonging to that transaciton.
// it obviously doesnt touch commited writes though

package percolator

import "github.com/dexisback/percylater/internal/storage"

func (tx *Transaction) rollback() {
	for _, write := range tx.writes {
		tx.client.store.DeleteVersions(write.RowKey, []storage.VersionRef{{Column: dataColumn(write.Column), Timestamp: tx.startTS}, {Column: lockColumn(write.Column), Timestamp: tx.startTS}})

	}
}
