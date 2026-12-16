package percolator

import "testing"

func TestReadMissingCell(t *testing.T) {
	client := newTestClient()
	tx := client.Begin()

	val, ok, err := tx.Read("accounts", "balance")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ok || val != nil {
		t.Fatalf("expected missing cell, got (%q, %v)", val, ok)
	}
}

func TestReadSnapshotIsolation(t *testing.T) {
	client := newTestClient()

	tx1 := client.Begin()
	tx1.Set("accounts", "balance", []byte("500"))
	if err := tx1.Commit(); err != nil {
		t.Fatalf("tx1 commit failed: %v", err)
	}

	// Start snapshot reader before tx2 commits an update.
	reader := client.Begin()

	tx2 := client.Begin()
	tx2.Set("accounts", "balance", []byte("900"))
	if err := tx2.Commit(); err != nil {
		t.Fatalf("tx2 commit failed: %v", err)
	}

	val, ok, err := reader.Read("accounts", "balance")
	if err != nil {
		t.Fatalf("reader failed: %v", err)
	}
	if !ok || string(val) != "500" {
		t.Fatalf("expected snapshot value 500, got (%q, %v)", val, ok)
	}
}

func TestReadRespectsLocksByTimestamp(t *testing.T) {
	client := newTestClient()

	// Earlier transaction holds an uncommitted lock.
	tx1 := client.Begin()
	tx1.Set("accounts", "balance", []byte("500"))
	if err := tx1.prewrite(); err != nil {
		t.Fatalf("tx1 prewrite failed: %v", err)
	}

	// Reader started after tx1 must encounter tx1's lock.
	readerAfter := client.Begin()
	if _, _, err := readerAfter.Read("accounts", "balance"); err == nil {
		t.Fatal("expected lock error for lock with startTS <= reader.startTS")
	}

	// Reader started before a newer lock ignores locks with startTS > reader.startTS.
	readerBefore := client.Begin()
	tx2 := client.Begin()
	tx2.Set("users", "name", []byte("Amaan"))
	if err := tx2.prewrite(); err != nil {
		t.Fatalf("tx2 prewrite failed: %v", err)
	}

	val, ok, err := readerBefore.Read("users", "name")
	if err != nil {
		t.Fatalf("unexpected error reading cell locked after snapshot: %v", err)
	}
	if ok || val != nil {
		t.Fatalf("expected uncommitted newer write to be invisible, got (%q, %v)", val, ok)
	}
}
