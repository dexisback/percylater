package storage

import (
	"fmt"
	"path/filepath"
)

// openstore opens the wal and reconstructs the in memory store
func OpenStore(dataDir string) (*Store, error) {
	walPath := filepath.Join(dataDir, "wal.log") //construct the wal path

	wal, err := OpenWAL(walPath) //wal file
	if err != nil {
		return nil, fmt.Errorf("open WAL: %w", err)
	}
	store := NewStoreWithWAL(wal) //create a new store with the wal

	if err := wal.Replay(store.applyWALRecord); err != nil { //replay the wal to construct the store
		wal.Close()
		return nil, fmt.Errorf("recover store: %w", err)
	}
	return store, nil

}

// applyWALRecord reconstructs one previously persisted row operation:
func (s *Store) applyWALRecord(record WALRecord) error {
	if len(record.Mutations) == 0 && len(record.Deletions) == 0 {
		return nil
	}

	// A deletion against a row that doesn't exist is already satisfied.
	if len(record.Mutations) == 0 {
		s.mu.RLock()
		row := s.rows[record.RowKey]
		s.mu.RUnlock()

		if row == nil {
			return nil
		}

		return row.applyMutationsAndDeleteIf(
			nil,
			record.Deletions,
			nil,
			nil,
		)
	}

	row := s.getRow(record.RowKey)

	// No persistence callback here: we're replaying an existing WAL record.
	return row.applyMutationsAndDeleteIf(
		record.Mutations,
		record.Deletions,
		nil,
		nil,
	)
}

func (s *Store) Close() error {
	if s.wal == nil {
		return nil
	}

	return s.wal.Close()
}

//expected directory structure :
// percolator/
// ├── data/
// │   └── wal.log
// └── internal/
//     └── storage/
//         ├── store.go
//         ├── row.go
//         ├── wal.go
//         └── recovery.go

//notes: applyWalRecord() reconstructs one operation from the wal into our in-memory store
//after a restart, the ram is empty. the wal contains the history of the mutations, so we replay those mutations to build ram
//in short, In short: WAL.Replay() reads the history; applyWALRecord() applies that history to rebuild our database in memory.
