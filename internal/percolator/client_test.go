package percolator

//we verify that the oracle doesnt re-use timestamps after a restart

import (
	"testing"

	"github.com/dexisback/percylater/internal/config"
)

func TestOpenClientRestoresOracleTimestamp(t *testing.T) {
	dir := t.TempDir()
	cfg := config.Config{DataDir: dir}

	// First startup.
	client, err := OpenClient(cfg)
	if err != nil {
		t.Fatal(err)
	}

	// Persist a version with timestamp 100.
	if err := client.store.Put("row1", "data", 100, []byte("value")); err != nil {
		t.Fatal(err)
	}

	if err := client.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate restarting the application.
	client, err = OpenClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	// The next transaction must receive timestamp 101.
	tx := client.Begin()

	if tx.startTS != 101 {
		t.Fatalf("startTS = %d, want 101", tx.startTS)
	}
}
