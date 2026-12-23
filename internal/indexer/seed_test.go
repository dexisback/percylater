package indexer

import (
	"testing"

	"github.com/dexisback/percylater/internal/config"
	"github.com/dexisback/percylater/internal/oracle"
	"github.com/dexisback/percylater/internal/percolator"
	"github.com/dexisback/percylater/internal/storage"
)

func newTestIndexerClient() *percolator.Client {
	return percolator.NewClient(storage.NewStore(), oracle.New(0), config.TestConfig())
}

func TestSeedRebuildAndVerifySmallFixture(t *testing.T) {
	client := newTestIndexerClient()

	seedReport, err := SeedCorpus(client, SeedOptions{
		NumDocs:   25,
		Seed:      7,
		Namespace: IncrementalNamespace,
	})
	if err != nil {
		t.Fatalf("SeedCorpus: %v", err)
	}
	if seedReport.Documents != 25 || seedReport.UniqueTerms == 0 || seedReport.Postings == 0 {
		t.Fatalf("unexpected seed report: %+v", seedReport)
	}

	verifyReport, err := VerifyIndex(client, IncrementalNamespace)
	if err != nil {
		t.Fatalf("VerifyIndex: %v", err)
	}
	if !verifyReport.OK || verifyReport.Documents != 25 || verifyReport.MissingPostings != 0 || verifyReport.ExtraPostings != 0 {
		t.Fatalf("expected clean verification, got %+v", verifyReport)
	}

	// Full rebuild into a separate clean client must produce an identical index.
	rebuildClient := newTestIndexerClient()
	rebuildReport, err := FullRebuild(client, rebuildClient, RebuildNamespace)
	if err != nil {
		t.Fatalf("FullRebuild: %v", err)
	}
	if rebuildReport.DocumentsRead != 25 || rebuildReport.PostingsWritten != seedReport.Postings {
		t.Fatalf("rebuild report mismatch: %+v vs seed=%+v", rebuildReport, seedReport)
	}

	expected, docCount, err := ComputeExpectedIndex(client)
	if err != nil {
		t.Fatal(err)
	}
	rebuilt, err := LoadIndex(rebuildClient, RebuildNamespace)
	if err != nil {
		t.Fatal(err)
	}
	cmp := CompareIndexes(docCount, expected, rebuilt)
	if !cmp.OK {
		t.Fatalf("rebuilt index mismatched expected: %+v", cmp)
	}
}

func TestVerifyDetectsMissingAndStalePostings(t *testing.T) {
	client := newTestIndexerClient()
	if _, err := SeedCorpus(client, SeedOptions{NumDocs: 5, Seed: 1, Namespace: IncrementalNamespace}); err != nil {
		t.Fatal(err)
	}

	// Inject a stale extra posting.
	tx := client.Begin()
	tx.Set(IndexRowKey(IncrementalNamespace, "phantomterm"), "000000", []byte("1"))
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	rep, err := VerifyIndex(client, IncrementalNamespace)
	if err != nil {
		t.Fatal(err)
	}
	if rep.OK || rep.ExtraPostings != 1 || rep.MissingPostings != 0 {
		t.Fatalf("expected 1 extra posting, got %+v", rep)
	}

	// Remove the stale posting and delete a real posting to trigger MissingPostings.
	docs, err := LoadAllDocuments(client)
	if err != nil {
		t.Fatal(err)
	}
	firstTerm := TokenizeDocument(docs[0])[0]

	fixTx := client.Begin()
	fixTx.Delete(IndexRowKey(IncrementalNamespace, "phantomterm"), "000000")
	fixTx.Delete(IndexRowKey(IncrementalNamespace, firstTerm), docs[0].ID)
	if err := fixTx.Commit(); err != nil {
		t.Fatal(err)
	}

	rep2, err := VerifyIndex(client, IncrementalNamespace)
	if err != nil {
		t.Fatal(err)
	}
	if rep2.OK || rep2.MissingPostings != 1 || rep2.ExtraPostings != 0 {
		t.Fatalf("expected 1 missing posting, got %+v", rep2)
	}
}

func TestPrepareSeedDirCleanGuard(t *testing.T) {
	dir := t.TempDir()
	if err := PrepareSeedDir(dir, false); err != nil {
		t.Fatalf("PrepareSeedDir initial: %v", err)
	}

	cfg := config.TestConfig()
	cfg.DataDir = dir
	c, err := percolator.OpenClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	tx := c.Begin()
	tx.Set("r1", "c1", []byte("v1"))
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}

	// Without clean=true, PrepareSeedDir must refuse to overwrite existing WAL.
	if err := PrepareSeedDir(dir, false); err == nil {
		t.Fatal("expected PrepareSeedDir(clean=false) to reject existing wal.log")
	}

	// With clean=true, existing wal.log is cleared.
	if err := PrepareSeedDir(dir, true); err != nil {
		t.Fatalf("PrepareSeedDir(clean=true): %v", err)
	}
}
