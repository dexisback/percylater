package indexer

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/dexisback/percylater/internal/percolator"
)

const defaultRebuildBatchDocs = 50

// InvertedIndex represents term -> set of document IDs.
type InvertedIndex map[string]map[string]struct{}

// IndexStats counts unique terms and total postings in an InvertedIndex.
func IndexStats(idx InvertedIndex) (uniqueTerms, postings int) {
	uniqueTerms = len(idx)
	for _, docs := range idx {
		postings += len(docs)
	}
	return uniqueTerms, postings
}

// RebuildReport captures work performed by a full non-observer index rebuild.
type RebuildReport struct {
	DocumentsRead   int
	UniqueTerms     int
	PostingsWritten int
	Duration        time.Duration
}

// VerifyReport compares the incrementally maintained index against an independently
// computed expected index from all current documents.
type VerifyReport struct {
	OK               bool
	Documents        int
	ExpectedTerms    int
	ActualTerms      int
	ExpectedPostings int
	ActualPostings   int
	MissingPostings  int
	ExtraPostings    int
	SampleMismatches []string
}

// LoadAllDocuments reads every committed document from sourceClient using a single
// Percolator snapshot transaction.
func LoadAllDocuments(client *percolator.Client) ([]Document, error) {
	cells := client.ScanRowPrefix(DocRowPrefix, "write:"+DocColumn)
	if len(cells) == 0 {
		return nil, nil
	}

	tx := client.Begin()
	docs := make([]Document, 0, len(cells))

	for _, cell := range cells {
		docID, ok := DocIDFromRowKey(cell.RowKey)
		if !ok {
			continue
		}
		raw, exists, err := tx.Read(cell.RowKey, DocColumn)
		if err != nil {
			return nil, fmt.Errorf("read document %s: %w", docID, err)
		}
		if !exists {
			continue
		}
		var doc Document
		if err := json.Unmarshal(raw, &doc); err != nil {
			return nil, fmt.Errorf("decode document %s: %w", docID, err)
		}
		docs = append(docs, doc)
	}

	slices.SortFunc(docs, func(a, b Document) int {
		return strings.Compare(a.ID, b.ID)
	})
	return docs, nil
}

// ComputeExpectedIndex independently builds term -> docID set from all committed documents.
func ComputeExpectedIndex(client *percolator.Client) (InvertedIndex, int, error) {
	docs, err := LoadAllDocuments(client)
	if err != nil {
		return nil, 0, err
	}

	expected := make(InvertedIndex)
	for _, doc := range docs {
		for _, term := range TokenizeDocument(doc) {
			set := expected[term]
			if set == nil {
				set = make(map[string]struct{})
				expected[term] = set
			}
			set[doc.ID] = struct{}{}
		}
	}

	return expected, len(docs), nil
}

// LoadIndex reads the committed inverted index under namespace via snapshot reads,
// filtering out deleted/tombstoned postings.
func LoadIndex(client *percolator.Client, namespace string) (InvertedIndex, error) {
	if namespace == "" {
		namespace = IncrementalNamespace
	}

	cells := client.ScanRowPrefix(IndexRowPrefix(namespace), "write:")
	if len(cells) == 0 {
		return make(InvertedIndex), nil
	}

	tx := client.Begin()
	idx := make(InvertedIndex)

	for _, cell := range cells {
		term, ok := TermFromIndexRowKey(namespace, cell.RowKey)
		if !ok || !strings.HasPrefix(cell.Column, "write:") {
			continue
		}
		docID := strings.TrimPrefix(cell.Column, "write:")
		_, exists, err := tx.Read(cell.RowKey, docID)
		if err != nil {
			return nil, fmt.Errorf("read posting (%s, %s): %w", term, docID, err)
		}
		if !exists {
			continue
		}
		set := idx[term]
		if set == nil {
			set = make(map[string]struct{})
			idx[term] = set
		}
		set[docID] = struct{}{}
	}

	return idx, nil
}

// FullRebuild reads all documents from sourceClient and builds a complete inverted
// index into targetClient under targetNamespace without using observers.
func FullRebuild(sourceClient, targetClient *percolator.Client, targetNamespace string) (RebuildReport, error) {
	if targetNamespace == "" {
		targetNamespace = RebuildNamespace
	}

	start := time.Now()
	docs, err := LoadAllDocuments(sourceClient)
	if err != nil {
		return RebuildReport{}, err
	}

	uniqueTerms := make(map[string]struct{})
	postingsWritten := 0

	for base := 0; base < len(docs); base += defaultRebuildBatchDocs {
		end := base + defaultRebuildBatchDocs
		if end > len(docs) {
			end = len(docs)
		}

		tx := targetClient.Begin()
		for _, doc := range docs[base:end] {
			for _, term := range TokenizeDocument(doc) {
				uniqueTerms[term] = struct{}{}
				tx.Set(IndexRowKey(targetNamespace, term), doc.ID, []byte("1"))
				postingsWritten++
			}
		}
		if err := tx.Commit(); err != nil {
			return RebuildReport{}, fmt.Errorf("commit rebuild batch [%d..%d): %w", base, end, err)
		}
	}

	if err := targetClient.SyncWAL(); err != nil {
		return RebuildReport{}, fmt.Errorf("sync WAL after rebuild: %w", err)
	}

	return RebuildReport{
		DocumentsRead:   len(docs),
		UniqueTerms:     len(uniqueTerms),
		PostingsWritten: postingsWritten,
		Duration:        time.Since(start),
	}, nil
}

// VerifyIndex compares the maintained inverted index in namespace against an
// independent rebuild computed directly from the committed corpus.
func VerifyIndex(client *percolator.Client, namespace string) (VerifyReport, error) {
	if namespace == "" {
		namespace = IncrementalNamespace
	}

	expected, docCount, err := ComputeExpectedIndex(client)
	if err != nil {
		return VerifyReport{}, err
	}
	actual, err := LoadIndex(client, namespace)
	if err != nil {
		return VerifyReport{}, err
	}

	return CompareIndexes(docCount, expected, actual), nil
}

// CompareIndexes compares two InvertedIndex maps and reports missing/extra postings.
func CompareIndexes(docCount int, expected, actual InvertedIndex) VerifyReport {
	expTerms, expPostings := IndexStats(expected)
	actTerms, actPostings := IndexStats(actual)

	report := VerifyReport{
		Documents:        docCount,
		ExpectedTerms:    expTerms,
		ActualTerms:      actTerms,
		ExpectedPostings: expPostings,
		ActualPostings:   actPostings,
	}

	const maxSamples = 20

	allTerms := make([]string, 0, len(expected)+len(actual))
	seenTerms := make(map[string]struct{}, len(expected)+len(actual))
	for term := range expected {
		seenTerms[term] = struct{}{}
		allTerms = append(allTerms, term)
	}
	for term := range actual {
		if _, ok := seenTerms[term]; !ok {
			seenTerms[term] = struct{}{}
			allTerms = append(allTerms, term)
		}
	}
	slices.Sort(allTerms)

	for _, term := range allTerms {
		expSet := expected[term]
		actSet := actual[term]

		for docID := range expSet {
			if _, ok := actSet[docID]; !ok {
				report.MissingPostings++
				if len(report.SampleMismatches) < maxSamples {
					report.SampleMismatches = append(report.SampleMismatches, fmt.Sprintf("missing (%s, %s)", term, docID))
				}
			}
		}

		for docID := range actSet {
			if _, ok := expSet[docID]; !ok {
				report.ExtraPostings++
				if len(report.SampleMismatches) < maxSamples {
					report.SampleMismatches = append(report.SampleMismatches, fmt.Sprintf("extra/stale (%s, %s)", term, docID))
				}
			}
		}
	}

	report.OK = report.MissingPostings == 0 && report.ExtraPostings == 0
	return report
}
