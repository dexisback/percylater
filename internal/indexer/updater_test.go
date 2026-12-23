package indexer

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"
)

func TestIncrementalUpdateAddsAndRemovesPostingsAndVerifies(t *testing.T) {
	client := newTestIndexerClient()

	// Seed a deterministic 20-doc corpus and initial index.
	if _, err := SeedCorpus(client, SeedOptions{
		NumDocs:   20,
		Seed:      99,
		Namespace: IncrementalNamespace,
	}); err != nil {
		t.Fatal(err)
	}

	report, err := UpdateCorpus(context.Background(), client, UpdateOptions{
		Seed:        99,
		UpdateCount: 4,
		Revision:    1,
		Namespace:   IncrementalNamespace,
	})
	if err != nil {
		t.Fatalf("UpdateCorpus failed: %v", err)
	}

	// Prove only the 4 changed documents ran through the observer.
	if report.TotalDocuments != 20 || report.ChangedDocuments != 4 || report.ObserverExecutions != 4 {
		t.Fatalf("unexpected counts: %+v", report)
	}
	if !reflect.DeepEqual(report.ProcessedDocIDs, report.ChangedDocIDs) {
		t.Fatalf("ProcessedDocIDs = %v, want %v", report.ProcessedDocIDs, report.ChangedDocIDs)
	}
	if report.PostingsAdded == 0 || report.PostingsRemoved == 0 {
		t.Fatalf("expected both additions and removals, got added=%d removed=%d", report.PostingsAdded, report.PostingsRemoved)
	}

	verify, err := VerifyIndex(client, IncrementalNamespace)
	if err != nil {
		t.Fatal(err)
	}
	if !verify.OK {
		t.Fatalf("incremental index mismatched expected: %+v", verify)
	}

	// Repeated update on the same subset must not leave duplicates or stale postings.
	report2, err := UpdateCorpus(context.Background(), client, UpdateOptions{
		Seed:        99,
		UpdateCount: 4,
		Revision:    2,
		Namespace:   IncrementalNamespace,
	})
	if err != nil {
		t.Fatalf("second UpdateCorpus failed: %v", err)
	}
	if report2.ObserverExecutions != 4 {
		t.Fatalf("expected 4 observer executions on second update, got %d", report2.ObserverExecutions)
	}

	verify2, err := VerifyIndex(client, IncrementalNamespace)
	if err != nil {
		t.Fatal(err)
	}
	if !verify2.OK {
		t.Fatalf("index mismatched after repeated update: %+v", verify2)
	}
}

func TestIncrementalUpdateDirectDocEditAndRetrySafety(t *testing.T) {
	client := newTestIndexerClient()

	// Seed 2 docs manually with explicit known terms.
	doc0 := Document{ID: "000000", Title: "Alpha Beta", Content: "Gamma"}
	doc1 := Document{ID: "000001", Title: "Shared", Content: "Keep"}

	for _, d := range []Document{doc0, doc1} {
		raw, _ := json.Marshal(d)
		terms := TokenizeDocument(d)
		tx := client.Begin()
		tx.Set(DocRowKey(d.ID), DocColumn, raw)
		tx.Set(DocRowKey(d.ID), IndexedTermsColumn, EncodeTerms(terms))
		for _, term := range terms {
			tx.Set(IndexRowKey(IncrementalNamespace, term), d.ID, []byte("1"))
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}

	var failOnce atomic.Bool
	failOnce.Store(true)
	tracker := NewExecutionTracker()

	if err := EnsureIndexObserver(client, IncrementalNamespace, tracker, func(docID string, attempt int) error {
		if failOnce.CompareAndSwap(true, false) {
			return errors.New("simulated transient observer failure")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Update ONLY doc0: drop "beta", "gamma"; keep "alpha"; add "delta".
	updated := Document{ID: "000000", Title: "Alpha", Content: "Delta"}
	rawUpdated, _ := json.Marshal(updated)
	tx := client.Begin()
	tx.Set(DocRowKey("000000"), DocColumn, rawUpdated)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	// First run fails inside handler before commit -> old index must remain untouched.
	rep1, err := client.RunUntilIdle(context.Background())
	if err == nil || rep1.Failed != 1 || rep1.Processed != 0 {
		t.Fatalf("expected failed attempt before retry, got rep=%+v err=%v", rep1, err)
	}

	snapBeforeRetry := client.Begin()
	if _, ok, err := snapBeforeRetry.Read(IndexRowKey(IncrementalNamespace, "delta"), "000000"); err != nil || ok {
		t.Fatalf("failed observer leaked new posting delta: ok=%v err=%v", ok, err)
	}
	if _, ok, err := snapBeforeRetry.Read(IndexRowKey(IncrementalNamespace, "beta"), "000000"); err != nil || !ok {
		t.Fatalf("failed observer prematurely removed old posting beta: ok=%v err=%v", ok, err)
	}

	// Retry succeeds and brings incremental index into exact agreement with expected index.
	rep2, err := client.RunUntilIdle(context.Background())
	if err != nil || rep2.Processed != 1 {
		t.Fatalf("expected retry to succeed, got rep=%+v err=%v", rep2, err)
	}

	// Only doc0 was ever touched by the observer.
	if got := tracker.AttemptedDocIDs(); !reflect.DeepEqual(got, []string{"000000"}) {
		t.Fatalf("AttemptedDocIDs = %v, want [000000]", got)
	}

	// Verify exact posting additions and removals.
	snap := client.Begin()
	for _, wantPresent := range []string{"alpha", "delta"} {
		if _, ok, err := snap.Read(IndexRowKey(IncrementalNamespace, wantPresent), "000000"); err != nil || !ok {
			t.Fatalf("expected posting (%s, 000000) to exist (ok=%v err=%v)", wantPresent, ok, err)
		}
	}
	for _, wantGone := range []string{"beta", "gamma"} {
		if _, ok, err := snap.Read(IndexRowKey(IncrementalNamespace, wantGone), "000000"); err != nil || ok {
			t.Fatalf("expected obsolete posting (%s, 000000) to be deleted (ok=%v err=%v)", wantGone, ok, err)
		}
	}
	// doc1 postings remain intact.
	if _, ok, err := snap.Read(IndexRowKey(IncrementalNamespace, "shared"), "000001"); err != nil || !ok {
		t.Fatalf("doc1 posting missing: ok=%v err=%v", ok, err)
	}

	verify, err := VerifyIndex(client, IncrementalNamespace)
	if err != nil || !verify.OK {
		t.Fatalf("VerifyIndex failed after retry: %+v err=%v", verify, err)
	}
}
