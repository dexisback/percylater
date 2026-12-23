package percolator

import (
	"testing"
)

func TestObserverRegistrationAndValidation(t *testing.T) {
	client := newTestClient()
	noop := func(tx *Transaction, note Notification) error { return nil }

	invalid := []struct {
		name string
		spec ObserverSpec
	}{
		{"empty id", ObserverSpec{ID: "", Column: "balance", Handler: noop}},
		{"null byte id", ObserverSpec{ID: "bad\x00id", Column: "balance", Handler: noop}},
		{"empty column", ObserverSpec{ID: "obs1", Column: "", Handler: noop}},
		{"reserved data column", ObserverSpec{ID: "obs1", Column: "data:x", Handler: noop}},
		{"reserved notify column", ObserverSpec{ID: "obs1", Column: "notify:x", Handler: noop}},
		{"reserved ack column", ObserverSpec{ID: "obs1", Column: "ack:x", Handler: noop}},
		{"both row key and prefix", ObserverSpec{ID: "obs1", Column: "balance", RowKey: "r1", RowPrefix: "r", Handler: noop}},
		{"nil handler", ObserverSpec{ID: "obs1", Column: "balance", Handler: nil}},
	}

	for _, tc := range invalid {
		if err := client.RegisterObserver(tc.spec); err == nil {
			t.Errorf("%s: expected validation error, got nil", tc.name)
		}
	}

	if err := client.RegisterObserver(ObserverSpec{
		ID:      "obs-balance",
		Column:  "balance",
		RowKey:  "acct:1",
		Handler: noop,
	}); err != nil {
		t.Fatalf("RegisterObserver failed: %v", err)
	}

	if err := client.RegisterObserver(ObserverSpec{
		ID:        "obs-docs",
		Column:    "content",
		RowPrefix: "doc:",
		Handler:   noop,
	}); err != nil {
		t.Fatalf("RegisterObserver prefix failed: %v", err)
	}

	// Duplicate ID must be rejected.
	if err := client.RegisterObserver(ObserverSpec{
		ID:      "obs-balance",
		Column:  "other",
		Handler: noop,
	}); err == nil {
		t.Fatal("expected duplicate observer ID error")
	}

	registered := client.Observers()
	if len(registered) != 2 || registered[0].ID != "obs-balance" || registered[1].ID != "obs-docs" {
		t.Fatalf("unexpected registered observers: %+v", registered)
	}

	// Matching respects row filter, prefix filter, and cycle-suppression skipChain.
	if got := client.matchingObservers("acct:1", "balance", nil); len(got) != 1 || got[0].ID != "obs-balance" {
		t.Fatalf("expected obs-balance match on acct:1/balance, got %+v", got)
	}
	if got := client.matchingObservers("acct:2", "balance", nil); len(got) != 0 {
		t.Fatalf("expected no match on acct:2/balance, got %+v", got)
	}
	if got := client.matchingObservers("doc:42", "content", nil); len(got) != 1 || got[0].ID != "obs-docs" {
		t.Fatalf("expected obs-docs match on doc:42/content, got %+v", got)
	}
	if got := client.matchingObservers("doc:42", "content", []string{"obs-docs"}); len(got) != 0 {
		t.Fatalf("expected obs-docs to be skipped when in causal chain, got %+v", got)
	}

	if err := client.UnregisterObserver("obs-balance"); err != nil {
		t.Fatalf("UnregisterObserver failed: %v", err)
	}
	if err := client.UnregisterObserver("obs-balance"); err == nil {
		t.Fatal("expected error unregistering missing observer")
	}
}

func TestObserverColumnCodecs(t *testing.T) {
	col := notifyColumn("indexer", "meta:title")
	obsID, watchedCol, ok := parseNotifyColumn(col)
	if !ok || obsID != "indexer" || watchedCol != "meta:title" {
		t.Fatalf("parseNotifyColumn(%q) = (%q, %q, %v)", col, obsID, watchedCol, ok)
	}

	ackCol := ackColumn("indexer", "meta:title")
	obsID, watchedCol, ok = parseAckColumn(ackCol)
	if !ok || obsID != "indexer" || watchedCol != "meta:title" {
		t.Fatalf("parseAckColumn(%q) = (%q, %q, %v)", ackCol, obsID, watchedCol, ok)
	}

	if _, _, ok := parseNotifyColumn("notify:malformed"); ok {
		t.Fatal("expected malformed notify column to fail parsing")
	}

	metaBytes, err := (notificationMeta{Chain: []string{"o1", "o2"}}).encode()
	if err != nil {
		t.Fatal(err)
	}
	meta, err := decodeNotificationMeta(metaBytes)
	if err != nil || len(meta.Chain) != 2 || meta.Chain[0] != "o1" || meta.Chain[1] != "o2" {
		t.Fatalf("unexpected decoded meta: %+v, err=%v", meta, err)
	}

	ackBytes, err := (ackState{ProcessedUpTo: 42}).encode()
	if err != nil {
		t.Fatal(err)
	}
	state, err := decodeAckState(ackBytes)
	if err != nil || state.ProcessedUpTo != 42 {
		t.Fatalf("unexpected decoded ack state: %+v, err=%v", state, err)
	}
}
