package percolator

import (
	"fmt"
	"testing"

	"github.com/dexisback/percylater/internal/oracle"
	"github.com/dexisback/percylater/internal/storage"
)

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

func TestReadResolvesCommittedSecondaryLock(t *testing.T) {
	store := storage.NewStore()
	client := NewClient(store, oracle.New(0))

	// T1 writes a primary and a secondary cell.
	t1 := client.Begin()
	t1.Set("accounts", "balance", []byte("500"))
	t1.Set("accounts", "status", []byte("active"))

	if err := t1.prewrite(); err != nil {
		t.Fatalf("prewrite failed: %v", err)
	}

	// Commit only the primary, simulating a crash before secondary commit.
	if err := t1.commitPrimary(); err != nil {
		t.Fatalf("primary commit failed: %v", err)
	}

	// T2 reads the secondary after T1's commit.
	t2 := client.Begin()
	value, exists, err := t2.Read("accounts", "status")
	if err != nil {
		t.Fatalf("read failed: %v", err)
	}

	if !exists {
		t.Fatal("expected value to exist")
	}

	if string(value) != "active" {
		t.Fatalf("expected active, got %s", value)
	}

	// Lazy resolution should have removed T1's secondary lock.
	_, locked := store.Read(
		"accounts",
		lockColumn("status"),
		^uint64(0),
	)
	if locked {
		t.Fatal("expected secondary lock to be resolved")
	}
}

func TestReadDoesNotExposeUncommittedSecondary(t *testing.T) {
	store := storage.NewStore()
	client := NewClient(store, oracle.New(0))

	t1 := client.Begin()
	t1.Set("accounts", "balance", []byte("500"))
	t1.Set("accounts", "status", []byte("active"))

	if err := t1.prewrite(); err != nil {
		t.Fatalf("prewrite failed: %v", err)
	}

	// T1 has not committed its primary.
	t2 := client.Begin()
	_, _, err := t2.Read("accounts", "status")
	if err == nil {
		t.Fatal("expected read to fail on an unresolved lock")
	}

	// The lock must remain; T2 must not roll back another active transaction.
	_, locked := store.Read(
		"accounts",
		lockColumn("status"),
		^uint64(0),
	)
	if !locked {
		t.Fatal("expected unresolved secondary lock to remain")
	}
}

var _ = storage.VersionRef{}

func TestReadResolvesRolledBackSecondaryLock(t *testing.T) {
	store := storage.NewStore()
	client := NewClient(store, oracle.New(0))

	// T1 prewrites a primary and secondary.
	t1 := client.Begin()
	t1.Set("accounts", "balance", []byte("500"))
	t1.Set("accounts", "status", []byte("active"))

	if err := t1.prewrite(); err != nil {
		t.Fatalf("prewrite failed: %v", err)
	}

	primary := t1.writes[0]

	// Simulate the primary rollback being recorded, but secondary
	// cleanup not yet having happened.
	err := store.ApplyMutationsAndDeleteIf(
		primary.RowKey,
		[]storage.Mutation{
			{
				Column:    writeColumn(primary.Column),
				Timestamp: t1.startTS,
				Value: (WriteRecord{
					Type:    WriteRollback,
					StartTS: t1.startTS,
				}).Encode(),
			},
		},
		[]storage.VersionRef{
			{Column: dataColumn(primary.Column), Timestamp: t1.startTS},
			{Column: lockColumn(primary.Column), Timestamp: t1.startTS},
		},
		func(read func(string, uint64) (storage.Version, bool)) error {
			version, exists := read(lockColumn(primary.Column), ^uint64(0))
			if !exists {
				return fmt.Errorf("primary lock missing")
			}

			lock, err := DecodeLock(version.Value)
			if err != nil {
				return err
			}
			if lock.StartTS != t1.startTS {
				return fmt.Errorf("unexpected lock owner")
			}
			return nil
		},
	)
	if err != nil {
		t.Fatalf("simulate primary rollback: %v", err)
	}

	// T2 reads the secondary. It should discover the rollback
	// marker and clean up the secondary's provisional state.
	t2 := client.Begin()
	value, exists, err := t2.Read("accounts", "status")
	if err != nil {
		t.Fatalf("read failed: %v", err)
	}
	if exists || value != nil {
		t.Fatalf("expected missing value, got (%q, %v)", value, exists)
	}

	// Verify secondary lock was removed.
	_, locked := store.Read("accounts", lockColumn("status"), ^uint64(0))
	if locked {
		t.Fatal("expected secondary lock to be removed")
	}

	// Verify secondary provisional data was removed.
	_, exists = store.Read("accounts", dataColumn("status"), t1.startTS)
	if exists {
		t.Fatal("expected secondary provisional data to be removed")
	}
}
