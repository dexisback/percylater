package storage

import (
	"bytes"
	"fmt"
	"testing"
)

func TestPutAndRead(t *testing.T) {
	store := NewStore()

	if err := store.Put("user_1", "balance", 100, []byte("500")); err != nil {
		t.Fatal(err)
	}

	version, ok := store.Read("user_1", "balance", 100)
	if !ok {
		t.Fatal("expected version to exist")
	}

	if version.Timestamp != 100 {
		t.Fatalf("expected timestamp 100, got %d", version.Timestamp)
	}

	if string(version.Value) != "500" {
		t.Fatalf("expected value 500, got %s", version.Value)
	}
}

func TestReadRespectsSnapshotTimestamp(t *testing.T) {
	store := NewStore()

	for _, version := range []struct {
		timestamp uint64
		value     string
	}{
		{100, "500"},
		{120, "400"},
		{150, "350"},
	} {
		if err := store.Put(
			"user_1",
			"balance",
			version.timestamp,
			[]byte(version.value),
		); err != nil {
			t.Fatal(err)
		}
	}

	tests := []struct {
		snapshotTS uint64
		want       string
		wantOK     bool
	}{
		{90, "", false},
		{100, "500", true},
		{130, "400", true},
		{150, "350", true},
	}

	for _, tt := range tests {
		got, ok := store.Read("user_1", "balance", tt.snapshotTS)

		if ok != tt.wantOK {
			t.Errorf(
				"snapshot %d: expected ok=%v, got %v",
				tt.snapshotTS,
				tt.wantOK,
				ok,
			)
			continue
		}

		if ok && string(got.Value) != tt.want {
			t.Errorf(
				"snapshot %d: expected %s, got %s",
				tt.snapshotTS,
				tt.want,
				got.Value,
			)
		}
	}
}

func TestApplyMutations(t *testing.T) {
	store := NewStore()

	err := store.ApplyMutations("user_1", []Mutation{
		{Column: "balance", Timestamp: 100, Value: []byte("500")},
		{Column: "name", Timestamp: 100, Value: []byte("Amaan")},
	})

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	balance, ok := store.Read("user_1", "balance", 100)
	if !ok || string(balance.Value) != "500" {
		t.Fatal("balance mutation was not applied correctly")
	}

	name, ok := store.Read("user_1", "name", 100)
	if !ok || string(name.Value) != "Amaan" {
		t.Fatal("name mutation was not applied correctly")
	}
}

func TestApplyMutationsRejectsDuplicateTimestampInBatch(t *testing.T) {
	store := NewStore()

	err := store.ApplyMutations("user_1", []Mutation{
		{Column: "balance", Timestamp: 100, Value: []byte("500")},
		{Column: "balance", Timestamp: 100, Value: []byte("400")},
	})

	if err == nil {
		t.Fatal("expected duplicate timestamp error")
	}

	// Neither mutation should have been applied.
	_, ok := store.Read("user_1", "balance", 100)
	if ok {
		t.Fatal("batch partially applied despite validation failure")
	}
}

func TestApplyMutationsRejectsExistingTimestamp(t *testing.T) {
	store := NewStore()

	if err := store.Put("user_1", "balance", 100, []byte("500")); err != nil {
		t.Fatal(err)
	}

	err := store.ApplyMutations("user_1", []Mutation{
		{Column: "name", Timestamp: 200, Value: []byte("Amaan")},
		{Column: "balance", Timestamp: 100, Value: []byte("400")},
	})

	if err == nil {
		t.Fatal("expected error for existing timestamp")
	}

	// The first mutation must not have been applied either.
	_, ok := store.Read("user_1", "name", 200)
	if ok {
		t.Fatal("batch partially applied despite validation failure")
	}

	// The original version must remain unchanged.
	balance, ok := store.Read("user_1", "balance", 100)
	if !ok || string(balance.Value) != "500" {
		t.Fatal("existing version was unexpectedly modified")
	}
}

func TestApplyMutationsRejectsEmptyColumn(t *testing.T) {
	store := NewStore()

	err := store.ApplyMutations("user_1", []Mutation{
		{Column: "", Timestamp: 100, Value: []byte("500")},
	})

	if err == nil {
		t.Fatal("expected error for empty column")
	}
}

func TestValuesAreCloned(t *testing.T) {
	store := NewStore()

	input := []byte("500")

	if err := store.Put("user_1", "balance", 100, input); err != nil {
		t.Fatal(err)
	}

	// Mutating the original input must not affect stored data.
	input[0] = '9'

	version, ok := store.Read("user_1", "balance", 100)
	if !ok {
		t.Fatal("expected version to exist")
	}

	if !bytes.Equal(version.Value, []byte("500")) {
		t.Fatalf("stored value changed through input alias: %s", version.Value)
	}

	// Mutating the returned value must not affect stored data.
	version.Value[0] = '9'

	again, ok := store.Read("user_1", "balance", 100)
	if !ok {
		t.Fatal("expected version to exist")
	}

	if !bytes.Equal(again.Value, []byte("500")) {
		t.Fatalf("stored value changed through returned alias: %s", again.Value)
	}
}

func TestReadMissingRow(t *testing.T) {
	store := NewStore()

	_, ok := store.Read("missing", "balance", 100)
	if ok {
		t.Fatal("expected missing row to return false")
	}
}

func TestApplyMutationsIfConditionPasses(t *testing.T) {
	store := NewStore()

	err := store.ApplyMutationsIf(
		"user_1",
		[]Mutation{
			{Column: "lock", Timestamp: 100, Value: []byte("tx_1")},
			{Column: "data", Timestamp: 100, Value: []byte("500")},
		},
		func(read func(string, uint64) (Version, bool)) error {
			_, exists := read("lock", 100)
			if exists {
				return fmt.Errorf("row is locked")
			}
			return nil
		},
	)

	if err != nil {
		t.Fatalf("expected operation to succeed: %v", err)
	}

	lock, ok := store.Read("user_1", "lock", 100)
	if !ok || string(lock.Value) != "tx_1" {
		t.Fatal("expected lock mutation to be applied")
	}
}

func TestApplyMutationsIfConditionFails(t *testing.T) {
	store := NewStore()

	if err := store.Put("user_1", "lock", 100, []byte("tx_1")); err != nil {
		t.Fatal(err)
	}

	err := store.ApplyMutationsIf(
		"user_1",
		[]Mutation{
			{Column: "data", Timestamp: 200, Value: []byte("500")},
		},
		func(read func(string, uint64) (Version, bool)) error {
			_, exists := read("lock", 200)
			if exists {
				return fmt.Errorf("row is locked")
			}
			return nil
		},
	)

	if err == nil {
		t.Fatal("expected condition to reject operation")
	}

	_, exists := store.Read("user_1", "data", 200)
	if exists {
		t.Fatal("mutation was applied despite failed condition")
	}
}

func TestApplyMutationsIfRejectsInvalidBatch(t *testing.T) {
	store := NewStore()

	err := store.ApplyMutationsIf(
		"user_1",
		[]Mutation{
			{Column: "data", Timestamp: 100, Value: []byte("500")},
			{Column: "data", Timestamp: 100, Value: []byte("400")},
		},
		nil,
	)

	if err == nil {
		t.Fatal("expected duplicate timestamp error")
	}

	_, exists := store.Read("user_1", "data", 100)
	if exists {
		t.Fatal("invalid batch was partially applied")
	}
}

func TestStoreMaxTimestamp(t *testing.T) {
	store := NewStore()

	_ = store.Put("row1", "data", 100, []byte("a"))
	_ = store.Put("row1", "lock", 150, []byte("b"))
	_ = store.Put("row2", "write", 120, []byte("c"))

	got := store.MaxTimestamp()

	if got != 150 {
		t.Fatalf("MaxTimestamp() = %d, want 150", got)
	}
}

func TestStoreScanColumnPrefix(t *testing.T) {
	store := NewStore()

	_ = store.Put("row2", "notify:b", 20, []byte("v20"))
	_ = store.Put("row2", "notify:b", 30, []byte("v30"))
	_ = store.Put("row1", "notify:a", 10, []byte("v10"))
	_ = store.Put("row1", "data:a", 15, []byte("ignore"))

	got := store.ScanColumnPrefix("notify:")
	if len(got) != 2 {
		t.Fatalf("ScanColumnPrefix returned %d cells, want 2", len(got))
	}

	if got[0].RowKey != "row1" || got[0].Column != "notify:a" || got[0].Timestamp != 10 || string(got[0].Value) != "v10" {
		t.Fatalf("unexpected first result: %+v", got[0])
	}
	if got[1].RowKey != "row2" || got[1].Column != "notify:b" || got[1].Timestamp != 30 || string(got[1].Value) != "v30" {
		t.Fatalf("unexpected second result: %+v", got[1])
	}

	// Ensure returned value slices are cloned.
	got[0].Value[0] = 'X'
	again := store.ScanColumnPrefix("notify:")
	if string(again[0].Value) != "v10" {
		t.Fatalf("mutating scanned value affected store: got %q", again[0].Value)
	}
}
