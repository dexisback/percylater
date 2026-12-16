package percolator

import (
	"strings"
	"testing"

	"github.com/dexisback/percylater/internal/oracle"
	"github.com/dexisback/percylater/internal/storage"
)

func newTestClient() *Client {
	return NewClient(storage.NewStore(), oracle.New(0))
}

func TestPrewriteSuccess(t *testing.T) {
	client := newTestClient()
	tx := client.Begin()

	tx.Set("row1", "balance", []byte("300"))

	if err := tx.prewrite(); err != nil {
		t.Fatalf("prewrite failed: %v", err)
	}

	// Provisional data should exist at startTS.
	data, ok := client.store.Read("row1", dataColumn("balance"), tx.startTS)
	if !ok {
		t.Fatal("expected provisional data")
	}
	if string(data.Value) != "300" {
		t.Fatalf("expected 300, got %s", data.Value)
	}

	// Lock should also exist.
	_, ok = client.store.Read("row1", lockColumn("balance"), tx.startTS)
	if !ok {
		t.Fatal("expected lock")
	}
}

func TestPrewriteExistingLock(t *testing.T) {
	client := newTestClient()

	if err := client.store.Put(
		"row1",
		lockColumn("balance"),
		10,
		[]byte("existing-lock"),
	); err != nil {
		t.Fatal(err)
	}

	tx := client.Begin()
	tx.Set("row1", "balance", []byte("300"))

	if err := tx.prewrite(); err == nil {
		t.Fatal("expected lock conflict")
	}

	// The transaction must not leave provisional data behind.
	if _, ok := client.store.Read("row1", dataColumn("balance"), tx.startTS); ok {
		t.Fatal("unexpected provisional data")
	}
}

func TestPrewriteNewerCommittedWrite(t *testing.T) {
	client := newTestClient()

	// Transaction starts at timestamp 1.
	tx := client.Begin()
	tx.Set("row1", "balance", []byte("300"))

	// Simulate a committed write at timestamp 5.
	if err := client.store.Put(
		"row1",
		writeColumn("balance"),
		5,
		[]byte("1"),
	); err != nil {
		t.Fatal(err)
	}

	if err := tx.prewrite(); err == nil {
		t.Fatal("expected write conflict")
	}
}

func TestPrewriteFailureRollsBackEarlierWrites(t *testing.T) {
	client := newTestClient()

	// Make the second cell unavailable.
	if err := client.store.Put(
		"row2",
		lockColumn("balance"),
		10,
		[]byte("existing-lock"),
	); err != nil {
		t.Fatal(err)
	}

	tx := client.Begin()
	tx.Set("row1", "balance", []byte("300"))
	tx.Set("row2", "balance", []byte("400"))

	if err := tx.prewrite(); err == nil {
		t.Fatal("expected prewrite failure")
	}

	// First cell's provisional data and lock must be rolled back.
	if _, ok := client.store.Read("row1", dataColumn("balance"), tx.startTS); ok {
		t.Fatal("first cell's data was not rolled back")
	}

	if _, ok := client.store.Read("row1", lockColumn("balance"), tx.startTS); ok {
		t.Fatal("first cell's lock was not rolled back")
	}
}

func TestPrewriteRejectsRolledBackTransaction(t *testing.T) {
	store := storage.NewStore()
	client := NewClient(store, oracle.New(0))

	tx := client.Begin()
	tx.Set("accounts", "balance", []byte("500"))

	// Simulate an existing rollback marker for this startTS.
	err := store.Put(
		"accounts",
		writeColumn("balance"),
		tx.startTS,
		(WriteRecord{
			Type:    WriteRollback,
			StartTS: tx.startTS,
		}).Encode(),
	)
	if err != nil {
		t.Fatalf("failed to insert rollback marker: %v", err)
	}

	err = tx.prewrite()
	if err == nil {
		t.Fatal("expected prewrite to reject rolled-back transaction")
	}

	if !strings.Contains(err.Error(), "already rolled back") {
		t.Fatalf("unexpected error: %v", err)
	}

	// No provisional data or lock should remain.
	if _, exists := store.Read("accounts", dataColumn("balance"), tx.startTS); exists {
		t.Fatal("unexpected provisional data")
	}

	if _, exists := store.Read("accounts", lockColumn("balance"), tx.startTS); exists {
		t.Fatal("unexpected lock")
	}
}
