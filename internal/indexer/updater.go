package indexer

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/dexisback/percylater/internal/percolator"
)

// UpdateOptions configures deterministic document updates and observer processing.
type UpdateOptions struct {
	Seed        int64
	UpdateCount int
	Revision    int
	Namespace   string
	// SkipIndexStats skips before/after full index counting when only update metrics are needed.
	SkipIndexStats bool
	// BeforeCommitHook is an optional test hook run inside the observer handler before committing.
	BeforeCommitHook func(docID string, attempt int) error
}

// UpdateReport captures incremental work, observer executions, and posting deltas.
type UpdateReport struct {
	TotalDocuments     int
	ChangedDocuments   int
	ChangedDocIDs      []string
	ObserverExecutions int
	HandlerAttempts    int
	ProcessedDocIDs    []string
	Conflicts          int
	PostingsAdded      int
	PostingsRemoved    int
	UniqueTermsBefore  int
	PostingsBefore     int
	UniqueTermsAfter   int
	PostingsAfter      int
	Duration           time.Duration
}

// ExecutionTracker records which document IDs the index observer processed.
type ExecutionTracker struct {
	mu       sync.Mutex
	attempts map[string]int
	total    int
}

func NewExecutionTracker() *ExecutionTracker {
	return &ExecutionTracker{
		attempts: make(map[string]int),
	}
}

func (et *ExecutionTracker) recordAttempt(docID string) int {
	et.mu.Lock()
	defer et.mu.Unlock()
	et.total++
	et.attempts[docID]++
	return et.attempts[docID]
}

func (et *ExecutionTracker) TotalAttempts() int {
	et.mu.Lock()
	defer et.mu.Unlock()
	return et.total
}

func (et *ExecutionTracker) AttemptedDocIDs() []string {
	et.mu.Lock()
	defer et.mu.Unlock()
	ids := make([]string, 0, len(et.attempts))
	for id := range et.attempts {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// DiffSortedTerms computes added and removed terms between two sorted unique term slices.
func DiffSortedTerms(oldTerms, newTerms []string) (added, removed []string) {
	i, j := 0, 0
	for i < len(oldTerms) && j < len(newTerms) {
		switch {
		case oldTerms[i] == newTerms[j]:
			i++
			j++
		case oldTerms[i] < newTerms[j]:
			removed = append(removed, oldTerms[i])
			i++
		default:
			added = append(added, newTerms[j])
			j++
		}
	}
	for ; i < len(oldTerms); i++ {
		removed = append(removed, oldTerms[i])
	}
	for ; j < len(newTerms); j++ {
		added = append(added, newTerms[j])
	}
	return added, removed
}

// EnsureIndexObserver registers the incremental indexing observer on client if not already present.
func EnsureIndexObserver(
	client *percolator.Client,
	namespace string,
	tracker *ExecutionTracker,
	beforeCommitHook func(docID string, attempt int) error,
) error {
	if namespace == "" {
		namespace = IncrementalNamespace
	}

	for _, existing := range client.Observers() {
		if existing.ID == IndexerObserverID {
			if err := client.UnregisterObserver(IndexerObserverID); err != nil {
				return err
			}
			break
		}
	}

	return client.RegisterObserver(percolator.ObserverSpec{
		ID:        IndexerObserverID,
		Column:    DocColumn,
		RowPrefix: DocRowPrefix,
		Handler: func(tx *percolator.Transaction, note percolator.Notification) error {
			docID, ok := DocIDFromRowKey(note.RowKey)
			if !ok {
				return fmt.Errorf("unexpected non-doc row key %q", note.RowKey)
			}

			attempt := 1
			if tracker != nil {
				attempt = tracker.recordAttempt(docID)
			}

			rawDoc, docExists, err := tx.Read(note.RowKey, DocColumn)
			if err != nil {
				return fmt.Errorf("read doc %s: %w", docID, err)
			}

			var newTerms []string
			if docExists {
				var doc Document
				if err := json.Unmarshal(rawDoc, &doc); err != nil {
					return fmt.Errorf("decode doc %s: %w", docID, err)
				}
				newTerms = TokenizeDocument(doc)
			}

			rawOld, oldExists, err := tx.Read(note.RowKey, IndexedTermsColumn)
			if err != nil {
				return fmt.Errorf("read indexed_terms %s: %w", docID, err)
			}
			var oldTerms []string
			if oldExists {
				oldTerms = DecodeTerms(rawOld)
			}

			added, removed := DiffSortedTerms(oldTerms, newTerms)
			for _, term := range added {
				tx.Set(IndexRowKey(namespace, term), docID, []byte("1"))
			}
			for _, term := range removed {
				tx.Delete(IndexRowKey(namespace, term), docID)
			}

			if docExists {
				if len(added) > 0 || len(removed) > 0 || !oldExists {
					tx.Set(note.RowKey, IndexedTermsColumn, EncodeTerms(newTerms))
				}
			} else if oldExists {
				tx.Delete(note.RowKey, IndexedTermsColumn)
			}

			if beforeCommitHook != nil {
				if err := beforeCommitHook(docID, attempt); err != nil {
					return err
				}
			}
			return nil
		},
	})
}

// UpdateCorpus deterministically modifies UpdateCount existing documents through Percolator
// source transactions and lets registered observers update only affected index postings.
func UpdateCorpus(ctx context.Context, client *percolator.Client, opts UpdateOptions) (UpdateReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	ns := opts.Namespace
	if ns == "" {
		ns = IncrementalNamespace
	}
	if opts.Revision <= 0 {
		opts.Revision = 1
	}

	// Discover existing document IDs without touching or rebuilding the index.
	docCells := client.ScanRowPrefix(DocRowPrefix, "write:"+DocColumn)
	allDocIDs := make([]string, 0, len(docCells))
	for _, cell := range docCells {
		if id, ok := DocIDFromRowKey(cell.RowKey); ok {
			allDocIDs = append(allDocIDs, id)
		}
	}
	slices.Sort(allDocIDs)

	if len(allDocIDs) == 0 {
		return UpdateReport{}, fmt.Errorf("no documents found in store; run seed first")
	}

	count := opts.UpdateCount
	if count < 0 {
		return UpdateReport{}, fmt.Errorf("update count cannot be negative: %d", count)
	}
	if count > len(allDocIDs) {
		count = len(allDocIDs)
	}

	selectedIDs := selectExistingDocIDs(opts.Seed, allDocIDs, count)

	var uniqueBefore, postingsBefore int
	if !opts.SkipIndexStats {
		idxBefore, err := LoadIndex(client, ns)
		if err != nil {
			return UpdateReport{}, err
		}
		uniqueBefore, postingsBefore = IndexStats(idxBefore)
	}

	// Capture committed pre-update indexed_terms for selected docs so posting deltas
	// reflect exact committed diffs even across handler retries or conflicts.
	preTerms := make(map[string][]string, len(selectedIDs))
	snapTx := client.Begin()
	for _, id := range selectedIDs {
		raw, ok, err := snapTx.Read(DocRowKey(id), IndexedTermsColumn)
		if err != nil {
			return UpdateReport{}, fmt.Errorf("read pre-update terms for %s: %w", id, err)
		}
		if ok {
			preTerms[id] = DecodeTerms(raw)
		}
	}

	tracker := NewExecutionTracker()
	if err := EnsureIndexObserver(client, ns, tracker, opts.BeforeCommitHook); err != nil {
		return UpdateReport{}, err
	}

	start := time.Now()

	// Commit source document edits ONLY; observers update postings in separate transactions.
	for _, id := range selectedIDs {
		docIdx, err := parseDocIndex(id, allDocIDs)
		if err != nil {
			return UpdateReport{}, err
		}
		updated := GenerateDocument(opts.Seed, docIdx, opts.Revision)
		updated.ID = id
		raw, err := json.Marshal(updated)
		if err != nil {
			return UpdateReport{}, fmt.Errorf("marshal updated doc %s: %w", id, err)
		}

		tx := client.Begin()
		tx.Set(DocRowKey(id), DocColumn, raw)
		if err := tx.Commit(); err != nil {
			return UpdateReport{}, fmt.Errorf("commit source update %s: %w", id, err)
		}
	}

	procReport, runErr := client.RunUntilIdle(ctx)
	if syncErr := client.SyncWAL(); syncErr != nil && runErr == nil {
		runErr = fmt.Errorf("sync WAL after incremental update: %w", syncErr)
	}
	duration := time.Since(start)

	if runErr != nil {
		return UpdateReport{
			TotalDocuments:     len(allDocIDs),
			ChangedDocuments:   len(selectedIDs),
			ChangedDocIDs:      selectedIDs,
			ObserverExecutions: procReport.Processed,
			HandlerAttempts:    tracker.TotalAttempts(),
			ProcessedDocIDs:    tracker.AttemptedDocIDs(),
			Conflicts:          procReport.Conflicts,
			Duration:           duration,
		}, runErr
	}

	// Compute exact committed postings added and removed across changed documents.
	postingsAdded, postingsRemoved := 0, 0
	afterTx := client.Begin()
	for _, id := range selectedIDs {
		raw, ok, err := afterTx.Read(DocRowKey(id), IndexedTermsColumn)
		if err != nil {
			return UpdateReport{}, fmt.Errorf("read post-update terms for %s: %w", id, err)
		}
		var afterTerms []string
		if ok {
			afterTerms = DecodeTerms(raw)
		}
		added, removed := DiffSortedTerms(preTerms[id], afterTerms)
		postingsAdded += len(added)
		postingsRemoved += len(removed)
	}

	var uniqueAfter, postingsAfter int
	if !opts.SkipIndexStats {
		idxAfter, err := LoadIndex(client, ns)
		if err != nil {
			return UpdateReport{}, err
		}
		uniqueAfter, postingsAfter = IndexStats(idxAfter)
	}

	return UpdateReport{
		TotalDocuments:     len(allDocIDs),
		ChangedDocuments:   len(selectedIDs),
		ChangedDocIDs:      selectedIDs,
		ObserverExecutions: procReport.Processed,
		HandlerAttempts:    tracker.TotalAttempts(),
		ProcessedDocIDs:    tracker.AttemptedDocIDs(),
		Conflicts:          procReport.Conflicts,
		PostingsAdded:      postingsAdded,
		PostingsRemoved:    postingsRemoved,
		UniqueTermsBefore:  uniqueBefore,
		PostingsBefore:     postingsBefore,
		UniqueTermsAfter:   uniqueAfter,
		PostingsAfter:      postingsAfter,
		Duration:           duration,
	}, nil
}

func selectExistingDocIDs(seed int64, allIDs []string, count int) []string {
	if count <= 0 {
		return nil
	}
	chosen := SelectChangedDocIDs(seed, len(allIDs), count)
	// Map formatted positions back to actual sorted doc IDs if custom IDs exist.
	if len(chosen) > 0 && chosen[0] == allIDs[0] {
		return chosen
	}
	out := make([]string, 0, count)
	for i := 0; i < count; i++ {
		out = append(out, allIDs[i])
	}
	return out
}

func parseDocIndex(id string, allIDs []string) (int, error) {
	var n int
	if _, err := fmt.Sscanf(id, "%d", &n); err == nil && FormatDocID(n) == id {
		return n, nil
	}
	idx := slices.Index(allIDs, id)
	if idx < 0 {
		return 0, fmt.Errorf("unknown doc ID %q", id)
	}
	return idx, nil
}
