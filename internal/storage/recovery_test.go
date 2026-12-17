//this does:
//1: opens a store by wal.log
//2: write data
//3: closes the store
//4: opens it again using the same data dir
//5: verify the data was reconstructed from the wal

package storage

import "testing"

func TestOpenStoreRecoversWAL(t *testing.T) {
	dataDir := t.TempDir()

	// First run: write data to the Store and its WAL.
	store, err := OpenStore(dataDir)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}

	writes := []struct {
		timestamp uint64
		value     string
	}{
		{100, "500"},
		{120, "400"},
		{150, "350"},
	}

	for _, write := range writes {
		if err := store.Put(
			"user_123",
			"balance",
			write.timestamp,
			[]byte(write.value),
		); err != nil {
			t.Fatalf("put at timestamp %d: %v", write.timestamp, err)
		}
	}

	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	// Simulate a restart: create a fresh Store from the same WAL.
	recovered, err := OpenStore(dataDir)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer recovered.Close()

	versions := recovered.Versions("user_123", "balance")

	if len(versions) != 3 {
		t.Fatalf("expected 3 recovered versions, got %d", len(versions))
	}

	// Versions should remain ordered newest first.
	expected := []Version{
		{Timestamp: 150, Value: []byte("350")},
		{Timestamp: 120, Value: []byte("400")},
		{Timestamp: 100, Value: []byte("500")},
	}

	for i, want := range expected {
		if versions[i].Timestamp != want.Timestamp {
			t.Errorf(
				"version %d: expected timestamp %d, got %d",
				i, want.Timestamp, versions[i].Timestamp,
			)
		}

		if string(versions[i].Value) != string(want.Value) {
			t.Errorf(
				"version %d: expected value %q, got %q",
				i, want.Value, versions[i].Value,
			)
		}
	}
}

func TestOpenStoreRecoversDeletions(t *testing.T) {
	dataDir := t.TempDir()

	store, err := OpenStore(dataDir)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}

	// First, insert an older version.
	if err := store.Put(
		"user_123", "balance", 100, []byte("500"),
	); err != nil {
		t.Fatalf("initial put: %v", err)
	}

	// Atomically insert a new version and delete the old one.
	err = store.ApplyMutationsAndDeleteIf(
		"user_123",
		[]Mutation{
			{
				Column:    "balance",
				Timestamp: 200,
				Value:     []byte("350"),
			},
		},
		[]VersionRef{
			{
				Column:    "balance",
				Timestamp: 100,
			},
		},
		nil,
	)
	if err != nil {
		t.Fatalf("apply mutations and deletions: %v", err)
	}

	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	// Reopen and verify both sides of the operation were replayed.
	recovered, err := OpenStore(dataDir)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer recovered.Close()

	versions := recovered.Versions("user_123", "balance")

	if len(versions) != 1 {
		t.Fatalf("expected 1 version after recovery, got %d", len(versions))
	}

	if versions[0].Timestamp != 200 {
		t.Errorf("expected timestamp 200, got %d", versions[0].Timestamp)
	}

	if string(versions[0].Value) != "350" {
		t.Errorf("expected value 350, got %s", versions[0].Value)
	}
}
