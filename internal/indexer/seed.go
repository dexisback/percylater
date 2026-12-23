package indexer

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/dexisback/percylater/internal/percolator"
)

const defaultSeedBatchDocs = 50

// SeedOptions configures deterministic corpus and initial index seeding.
type SeedOptions struct {
	NumDocs   int
	Seed      int64
	Namespace string
	BatchSize int
}

// SeedReport summarizes the seeded corpus and initial inverted index.
type SeedReport struct {
	Documents   int
	UniqueTerms int
	Postings    int
	Duration    time.Duration
}

// PrepareSeedDir validates dataDir before seeding so a fresh seed run never
// accidentally mixes with leftover WAL state.
func PrepareSeedDir(dataDir string, clean bool) error {
	if dataDir == "" {
		return fmt.Errorf("data directory cannot be empty")
	}

	walPath := filepath.Join(dataDir, "wal.log")
	if _, err := os.Stat(walPath); err == nil {
		if !clean {
			return fmt.Errorf("existing WAL found at %s; pass --clean to reset or choose a fresh directory", walPath)
		}
		if err := os.Remove(walPath); err != nil {
			return fmt.Errorf("remove existing WAL %s: %w", walPath, err)
		}
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("stat WAL %s: %w", walPath, err)
	}

	return os.MkdirAll(dataDir, 0755)
}

// SeedCorpus generates NumDocs deterministic documents and writes both the
// documents and the initial inverted index through Percolator transactions.
func SeedCorpus(client *percolator.Client, opts SeedOptions) (SeedReport, error) {
	if opts.NumDocs <= 0 {
		return SeedReport{}, fmt.Errorf("document count must be positive, got %d", opts.NumDocs)
	}
	ns := opts.Namespace
	if ns == "" {
		ns = IncrementalNamespace
	}
	batchSize := opts.BatchSize
	if batchSize <= 0 {
		batchSize = defaultSeedBatchDocs
	}

	start := time.Now()
	uniqueTerms := make(map[string]struct{})
	postings := 0

	for base := 0; base < opts.NumDocs; base += batchSize {
		end := base + batchSize
		if end > opts.NumDocs {
			end = opts.NumDocs
		}

		tx := client.Begin()
		for idx := base; idx < end; idx++ {
			doc := GenerateDocument(opts.Seed, idx, 0)
			docBytes, err := json.Marshal(doc)
			if err != nil {
				return SeedReport{}, fmt.Errorf("marshal doc %s: %w", doc.ID, err)
			}

			terms := TokenizeDocument(doc)
			rowKey := DocRowKey(doc.ID)
			tx.Set(rowKey, DocColumn, docBytes)
			tx.Set(rowKey, IndexedTermsColumn, EncodeTerms(terms))

			for _, term := range terms {
				uniqueTerms[term] = struct{}{}
				tx.Set(IndexRowKey(ns, term), doc.ID, []byte("1"))
				postings++
			}
		}

		if err := tx.Commit(); err != nil {
			return SeedReport{}, fmt.Errorf("commit seed batch [%d..%d): %w", base, end, err)
		}
	}

	if err := client.SyncWAL(); err != nil {
		return SeedReport{}, fmt.Errorf("sync WAL after seed: %w", err)
	}

	return SeedReport{
		Documents:   opts.NumDocs,
		UniqueTerms: len(uniqueTerms),
		Postings:    postings,
		Duration:    time.Since(start),
	}, nil
}
