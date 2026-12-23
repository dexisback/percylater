package percolator

import (
	"context"
	"testing"
)

func TestTransactionDeleteTombstoneAndSnapshotIsolation(t *testing.T) {
	client := newTestClient()

	tx1 := client.Begin()
	tx1.Set("idx:inc:alpha", "000001", []byte("1"))
	if err := tx1.Commit(); err != nil {
		t.Fatalf("tx1 commit: %v", err)
	}

	// Snapshot reader taken before deletion must still observe the posting.
	beforeDelete := client.Begin()

	tx2 := client.Begin()
	tx2.Delete("idx:inc:alpha", "000001")
	if err := tx2.Commit(); err != nil {
		t.Fatalf("tx2 delete commit: %v", err)
	}

	// Snapshot before delete still sees "1".
	val, ok, err := beforeDelete.Read("idx:inc:alpha", "000001")
	if err != nil || !ok || string(val) != "1" {
		t.Fatalf("beforeDelete Read = (%q, %v, %v), want (1, true, nil)", val, ok, err)
	}

	// New snapshot after delete must see missing.
	afterDelete := client.Begin()
	val, ok, err = afterDelete.Read("idx:inc:alpha", "000001")
	if err != nil || ok || val != nil {
		t.Fatalf("afterDelete Read = (%q, %v, %v), want (nil, false, nil)", val, ok, err)
	}

	// Re-inserting after a tombstone makes the cell visible again.
	tx3 := client.Begin()
	tx3.Set("idx:inc:alpha", "000001", []byte("2"))
	if err := tx3.Commit(); err != nil {
		t.Fatalf("tx3 re-insert commit: %v", err)
	}

	val, ok, err = client.Begin().Read("idx:inc:alpha", "000001")
	if err != nil || !ok || string(val) != "2" {
		t.Fatalf("re-insert Read = (%q, %v, %v), want (2, true, nil)", val, ok, err)
	}
}

func TestDeleteLazySecondaryResolutionAndRollback(t *testing.T) {
	client := newTestClient()

	// Seed two cells.
	seed := client.Begin()
	seed.Set("r1", "c1", []byte("v1"))
	seed.Set("r2", "c2", []byte("v2"))
	if err := seed.Commit(); err != nil {
		t.Fatal(err)
	}

	// Primary delete + secondary delete, crashing before commitSecondaries.
	delTx := client.Begin()
	delTx.Delete("r1", "c1")
	delTx.Delete("r2", "c2")
	if err := delTx.prewrite(); err != nil {
		t.Fatal(err)
	}
	if err := delTx.commitPrimary(); err != nil {
		t.Fatal(err)
	}

	// Rolling back after primary WriteDelete must be refused.
	if err := delTx.rollback(); err == nil {
		t.Fatal("expected rollback after primary WriteDelete to fail")
	}

	// Reading r2/c2 lazily resolves the secondary WriteDelete tombstone.
	val, ok, err := client.Begin().Read("r2", "c2")
	if err != nil || ok || val != nil {
		t.Fatalf("lazy resolved delete Read = (%q, %v, %v), want (nil, false, nil)", val, ok, err)
	}

	// Aborted delete must leave existing data intact.
	if err := client.store.Put("blocker", lockColumn("x"), 1, []byte("locked")); err != nil {
		t.Fatal(err)
	}
	aborted := client.Begin()
	aborted.Set("r3", "c3", []byte("keep"))
	if err := aborted.Commit(); err != nil {
		t.Fatal(err)
	}

	failDel := client.Begin()
	failDel.Delete("r3", "c3")
	failDel.Set("blocker", "x", []byte("fail"))
	if err := failDel.Commit(); err == nil {
		t.Fatal("expected failDel to abort")
	}

	val, ok, err = client.Begin().Read("r3", "c3")
	if err != nil || !ok || string(val) != "keep" {
		t.Fatalf("aborted delete modified value: (%q, %v, %v)", val, ok, err)
	}
}

func TestDeleteTriggersObserver(t *testing.T) {
	client := newTestClient()
	var observed []string

	if err := client.RegisterObserver(ObserverSpec{
		ID:     "watch-del",
		Column: "item",
		Handler: func(tx *Transaction, note Notification) error {
			_, ok, err := tx.Read(note.RowKey, note.Column)
			if err != nil {
				return err
			}
			if ok {
				observed = append(observed, "present")
			} else {
				observed = append(observed, "deleted")
			}
			return nil
		},
	}); err != nil {
		t.Fatal(err)
	}

	tx1 := client.Begin()
	tx1.Set("row1", "item", []byte("x"))
	if err := tx1.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := client.RunUntilIdle(context.Background()); err != nil {
		t.Fatal(err)
	}

	tx2 := client.Begin()
	tx2.Delete("row1", "item")
	if err := tx2.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := client.RunUntilIdle(context.Background()); err != nil {
		t.Fatal(err)
	}

	if len(observed) != 2 || observed[0] != "present" || observed[1] != "deleted" {
		t.Fatalf("observed = %v, want [present deleted]", observed)
	}
}
