package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"reflect"
	"testing"

	"github.com/dexisback/percylater/internal/config"
	"github.com/dexisback/percylater/internal/indexer"
	"github.com/dexisback/percylater/internal/percolator"
)

const (
	idxRestartStepEnv = "PERCOLATOR_INDEX_RESTART_STEP"
	idxRestartDirEnv  = "PERCOLATOR_INDEX_RESTART_DIR"
)

func TestIncrementalIndexMatchesFullRebuildAndPersistsAcrossRestart(t *testing.T) {
	if step := os.Getenv(idxRestartStepEnv); step != "" {
		runIndexerRestartChild(os.Getenv(idxRestartDirEnv), step)
		os.Exit(0)
	}

	dir := t.TempDir()
	runIndexerChild(t, dir, "seed")
	runIndexerChild(t, dir, "update")

	// Third process: reopen WAL, compare incremental index against full rebuild and expected index.
	cfg := config.TestConfig()
	cfg.DataDir = dir
	client, err := percolator.OpenClient(cfg)
	if err != nil {
		t.Fatalf("OpenClient after restart: %v", err)
	}
	defer client.Close()

	verifyReport, err := indexer.VerifyIndex(client, indexer.IncrementalNamespace)
	if err != nil {
		t.Fatalf("VerifyIndex: %v", err)
	}
	if !verifyReport.OK || verifyReport.Documents != 100 {
		t.Fatalf("expected clean verification of 100 docs after restart, got %+v", verifyReport)
	}

	// Build a full-rebuild baseline into a clean store and verify exact equivalence.
	rebuildCfg := config.TestConfig()
	rebuildCfg.DataDir = t.TempDir()
	rebuildClient, err := percolator.OpenClient(rebuildCfg)
	if err != nil {
		t.Fatalf("OpenClient rebuild: %v", err)
	}
	defer rebuildClient.Close()

	rebuildReport, err := indexer.FullRebuild(client, rebuildClient, indexer.RebuildNamespace)
	if err != nil {
		t.Fatalf("FullRebuild: %v", err)
	}
	if rebuildReport.DocumentsRead != 100 {
		t.Fatalf("DocumentsRead = %d, want 100", rebuildReport.DocumentsRead)
	}

	incIdx, err := indexer.LoadIndex(client, indexer.IncrementalNamespace)
	if err != nil {
		t.Fatal(err)
	}
	rebuiltIdx, err := indexer.LoadIndex(rebuildClient, indexer.RebuildNamespace)
	if err != nil {
		t.Fatal(err)
	}
	cmp := indexer.CompareIndexes(100, rebuiltIdx, incIdx)
	if !cmp.OK {
		t.Fatalf("incremental index diverged from full rebuild: %+v", cmp)
	}

	// Also ensure a third in-process update only touches the updated docs and matches rebuild.
	up2, err := indexer.UpdateCorpus(context.Background(), client, indexer.UpdateOptions{
		Seed:        2026,
		UpdateCount: 5,
		Revision:    2,
		Namespace:   indexer.IncrementalNamespace,
	})
	if err != nil {
		t.Fatalf("second UpdateCorpus: %v", err)
	}
	if up2.ObserverExecutions != 5 || !reflect.DeepEqual(up2.ProcessedDocIDs, up2.ChangedDocIDs) {
		t.Fatalf("expected only 5 docs processed on update 2, got %+v", up2)
	}

	verify2, err := indexer.VerifyIndex(client, indexer.IncrementalNamespace)
	if err != nil || !verify2.OK {
		t.Fatalf("VerifyIndex after second update: %+v err=%v", verify2, err)
	}
}

func runIndexerChild(t *testing.T, dir, step string) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestIncrementalIndexMatchesFullRebuildAndPersistsAcrossRestart$")
	cmd.Env = append(os.Environ(), idxRestartStepEnv+"="+step, idxRestartDirEnv+"="+dir)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("indexer child (%s) failed: %v\n%s", step, err, out)
	}
}

func runIndexerRestartChild(dir, step string) {
	cfg := config.TestConfig()
	cfg.DataDir = dir
	cfg.DisableWALSync = true

	client, err := percolator.OpenClient(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	switch step {
	case "seed":
		if _, err := indexer.SeedCorpus(client, indexer.SeedOptions{
			NumDocs:   100,
			Seed:      2026,
			Namespace: indexer.IncrementalNamespace,
		}); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	case "update":
		rep, err := indexer.UpdateCorpus(context.Background(), client, indexer.UpdateOptions{
			Seed:        2026,
			UpdateCount: 10,
			Revision:    1,
			Namespace:   indexer.IncrementalNamespace,
		})
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if rep.ObserverExecutions != 10 {
			fmt.Fprintf(os.Stderr, "expected 10 observer executions, got %d\n", rep.ObserverExecutions)
			os.Exit(1)
		}
	default:
		fmt.Fprintf(os.Stderr, "unknown step %q\n", step)
		os.Exit(1)
	}

	if err := client.Close(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func TestRepeatedUpdatesToSameDocumentNoDuplicates(t *testing.T) {
	dir := t.TempDir()
	cfg := config.TestConfig()
	cfg.DataDir = dir

	client, err := percolator.OpenClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	if _, err := indexer.SeedCorpus(client, indexer.SeedOptions{
		NumDocs:   10,
		Seed:      55,
		Namespace: indexer.IncrementalNamespace,
	}); err != nil {
		t.Fatal(err)
	}

	if err := indexer.EnsureIndexObserver(client, indexer.IncrementalNamespace, nil, nil); err != nil {
		t.Fatal(err)
	}

	// Update doc 000003 three times with overlapping and distinct terms.
	revisions := []indexer.Document{
		{ID: "000003", Title: "Overlap One", Content: "Shared Alpha"},
		{ID: "000003", Title: "Overlap Two", Content: "Shared Beta"},
		{ID: "000003", Title: "Overlap Three", Content: "Shared Alpha"},
	}

	for _, doc := range revisions {
		raw, _ := json.Marshal(doc)
		tx := client.Begin()
		tx.Set(indexer.DocRowKey(doc.ID), indexer.DocColumn, raw)
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if _, err := client.RunUntilIdle(context.Background()); err != nil {
			t.Fatal(err)
		}
	}

	rep, err := indexer.VerifyIndex(client, indexer.IncrementalNamespace)
	if err != nil || !rep.OK {
		t.Fatalf("VerifyIndex failed after repeated updates: %+v err=%v", rep, err)
	}

	snap := client.Begin()
	if _, ok, _ := snap.Read(indexer.IndexRowKey(indexer.IncrementalNamespace, "beta"), "000003"); ok {
		t.Fatal("expected obsolete posting 'beta' to be removed")
	}
	if _, ok, _ := snap.Read(indexer.IndexRowKey(indexer.IncrementalNamespace, "alpha"), "000003"); !ok {
		t.Fatal("expected re-added posting 'alpha' to be present")
	}
}
