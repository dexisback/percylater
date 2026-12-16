package tests

import (
	"testing"

	"github.com/dexisback/percylater/internal/oracle"
	"github.com/dexisback/percylater/internal/percolator"
	"github.com/dexisback/percylater/internal/storage"
)

func TestTransactionCommitMultipleCells(t *testing.T) {
	store := storage.NewStore()
	client := percolator.NewClient(store, oracle.New(0))

	tx := client.Begin()

	tx.Set("accounts", "balance", []byte("500"))
	tx.Set("accounts", "status", []byte("active"))
	tx.Set("users", "name", []byte("Amaan"))

	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}

	// Start a new transaction to verify committed writes through public APIs.
	readTx := client.Begin()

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
		got, ok, err := readTx.Read(w.row, w.column)
		if err != nil {
			t.Fatalf("Read(%s/%s) failed: %v", w.row, w.column, err)
		}
		if !ok {
			t.Fatalf("expected %s/%s to exist", w.row, w.column)
		}
		if string(got) != w.value {
			t.Errorf("%s/%s: expected %q, got %q", w.row, w.column, w.value, got)
		}
	}
}

func TestCommitEmptyTransaction(t *testing.T) {
	store := storage.NewStore()
	client := percolator.NewClient(store, oracle.New(0))

	tx := client.Begin()

	if err := tx.Commit(); err == nil {
		t.Fatal("expected empty transaction commit to fail")
	}
}
