package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/dexisback/percylater/internal/config"
	"github.com/dexisback/percylater/internal/indexer"
	"github.com/dexisback/percylater/internal/percolator"
)

func TestCLISeedUpdateRebuildVerify(t *testing.T) {
	dir := t.TempDir()
	rebuildDir := t.TempDir()

	var out, errBuf bytes.Buffer
	if err := run([]string{"seed", "-data-dir", dir, "-docs", "30", "-seed", "11", "-clean"}, &out, &errBuf); err != nil {
		t.Fatalf("seed failed: %v (stderr=%s)", err, errBuf.String())
	}
	if !strings.Contains(out.String(), "Documents:    30") {
		t.Fatalf("unexpected seed output:\n%s", out.String())
	}

	// Running seed again without -clean must refuse to mix old WAL state.
	out.Reset()
	errBuf.Reset()
	if err := run([]string{"seed", "-data-dir", dir, "-docs", "30"}, &out, &errBuf); err == nil {
		t.Fatal("expected seed without -clean to reject existing WAL")
	}

	out.Reset()
	errBuf.Reset()
	if err := run([]string{"update", "-data-dir", dir, "-updates", "5", "-seed", "11"}, &out, &errBuf); err != nil {
		t.Fatalf("update failed: %v (stderr=%s)", err, errBuf.String())
	}
	if !strings.Contains(out.String(), "Changed documents:   5") || !strings.Contains(out.String(), "Observer executions: 5") {
		t.Fatalf("unexpected update output:\n%s", out.String())
	}

	out.Reset()
	errBuf.Reset()
	if err := run([]string{"rebuild", "-data-dir", dir, "-rebuild-dir", rebuildDir}, &out, &errBuf); err != nil {
		t.Fatalf("rebuild failed: %v (stderr=%s)", err, errBuf.String())
	}
	if !strings.Contains(out.String(), "Documents read:   30") {
		t.Fatalf("unexpected rebuild output:\n%s", out.String())
	}

	out.Reset()
	errBuf.Reset()
	if err := run([]string{"verify", "-data-dir", dir}, &out, &errBuf); err != nil {
		t.Fatalf("verify failed: %v (stderr=%s)", err, errBuf.String())
	}
	if !strings.Contains(out.String(), "Index verification: PASS") {
		t.Fatalf("unexpected verify output:\n%s", out.String())
	}

	// Inject a stale posting and verify that 'verify' returns an error (non-zero CLI exit).
	cfg := config.TestConfig()
	cfg.DataDir = dir
	c, err := percolator.OpenClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	tx := c.Begin()
	tx.Set(indexer.IndexRowKey(indexer.IncrementalNamespace, "staleword"), "000000", []byte("1"))
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}

	out.Reset()
	errBuf.Reset()
	if err := run([]string{"verify", "-data-dir", dir}, &out, &errBuf); err == nil {
		t.Fatalf("expected verify to fail on mismatched index; stdout=%s", out.String())
	}
}
