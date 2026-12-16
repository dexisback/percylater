//verifies that the primary commit:
// 1: inserts the write record
// 2: removes the primary lock
// 3: preserves the actual data
// 4: rejects the commit if the primary lock is missing

package percolator

import (
	"testing"

	"github.com/dexisback/percylater/internal/oracle"
	"github.com/dexisback/percylater/internal/storage"
)

func TestCommitPrimary(t *testing.T) {
	store := storage.NewStore()
	client := NewClient(store, oracle.New(0))

	tx := client.Begin()
	tx.Set("accounts", "balance", []byte("500"))

	if err := tx.prewrite(); err != nil {
		t.Fatalf("prewrite failed: %v", err)
	}

	if err := tx.commitPrimary(); err != nil {
		t.Fatalf("commitPrimary failed: %v", err)
	}

	// The transaction should have received a commit timestamp.
	if tx.commitTS == 0 {
		t.Fatal("expected a non-zero commit timestamp")
	}

	// The write record should exist and point to our start timestamp.
	writeVersion, exists := store.Read(
		"accounts",
		writeColumn("balance"),
		^uint64(0),
	)
	if !exists {
		t.Fatal("expected write record to exist")
	}

	record, err := DecodeWriteRecord(writeVersion.Value)
	if err != nil {
		t.Fatalf("decode write record: %v", err)
	}
	if record.Type != WritePut {
		t.Fatalf("expected WritePut (%d), got %d", WritePut, record.Type)
	}
	if record.StartTS != tx.startTS {
		t.Fatalf("expected startTS %d, got %d", tx.startTS, record.StartTS)
	}

	if writeVersion.Timestamp != tx.commitTS {
		t.Fatalf("expected commitTS %d, got %d", tx.commitTS, writeVersion.Timestamp)
	}

	// The primary lock should have been removed.
	_, exists = store.Read(
		"accounts",
		lockColumn("balance"),
		^uint64(0),
	)
	if exists {
		t.Fatal("expected primary lock to be removed")
	}

	// The actual data should remain untouched.
	dataVersion, exists := store.Read(
		"accounts",
		dataColumn("balance"),
		^uint64(0),
	)
	if !exists {
		t.Fatal("expected data version to remain")
	}

	if string(dataVersion.Value) != "500" {
		t.Fatalf("expected data value 500, got %s", dataVersion.Value)
	}
}

func TestCommitPrimaryFailsWithoutLock(t *testing.T) {
	store := storage.NewStore()
	client := NewClient(store, oracle.New(0))

	tx := client.Begin()
	tx.Set("accounts", "balance", []byte("500"))

	if err := tx.prewrite(); err != nil {
		t.Fatalf("prewrite failed: %v", err)
	}

	// Simulate the primary lock disappearing before commit.
	store.DeleteVersions("accounts", []storage.VersionRef{
		{
			Column:    lockColumn("balance"),
			Timestamp: tx.startTS,
		},
	})

	if err := tx.commitPrimary(); err == nil {
		t.Fatal("expected commit to fail without primary lock")
	}

	// No commit record should have been written.
	_, exists := store.Read(
		"accounts",
		writeColumn("balance"),
		^uint64(0),
	)
	if exists {
		t.Fatal("write record should not exist after failed commit")
	}
}

func TestCommitMultipleCells(t *testing.T) {
	store := storage.NewStore()
	client := NewClient(store, oracle.New(0))

	tx := client.Begin()
	tx.Set("accounts", "balance", []byte("500"))
	tx.Set("accounts", "status", []byte("active"))
	tx.Set("users", "name", []byte("Amaan"))

	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}

	if tx.commitTS == 0 {
		t.Fatal("expected commit timestamp")
	}

	writes := []struct {
		row    string
		column string
		value  string
	}{
		{"accounts", "balance", "500"},
		{"accounts", "status", "active"},
		{"users", "name", "Amaan"},
	}

	for _, w := range writes {
		writeVersion, exists := store.Read(
			w.row,
			writeColumn(w.column),
			^uint64(0),
		)
		if !exists {
			t.Fatalf("missing write record for %s/%s", w.row, w.column)
		}

		if writeVersion.Timestamp != tx.commitTS {
			t.Errorf(
				"%s/%s: expected commitTS %d, got %d",
				w.row, w.column, tx.commitTS, writeVersion.Timestamp,
			)
		}

		record, err := DecodeWriteRecord(writeVersion.Value)
		if err != nil {
			t.Fatalf("%s/%s: decode write record: %v", w.row, w.column, err)
		}
		if record.Type != WritePut {
			t.Errorf("%s/%s: expected WritePut (%d), got %d", w.row, w.column, WritePut, record.Type)
		}
		if record.StartTS != tx.startTS {
			t.Errorf(
				"%s/%s: expected startTS %d, got %d",
				w.row, w.column, tx.startTS, record.StartTS,
			)
		}

		dataVersion, exists := store.Read(
			w.row,
			dataColumn(w.column),
			^uint64(0),
		)
		if !exists || string(dataVersion.Value) != w.value {
			t.Errorf("incorrect data for %s/%s", w.row, w.column)
		}

		_, exists = store.Read(
			w.row,
			lockColumn(w.column),
			^uint64(0),
		)
		if exists {
			t.Errorf("lock still exists for %s/%s", w.row, w.column)
		}
	}
}
