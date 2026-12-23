package percolator

import (
	"testing"

	"github.com/dexisback/percylater/internal/config"
	"github.com/dexisback/percylater/internal/storage"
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

func TestSourceCommitEmitsDurableNotificationsAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	cfg := config.TestConfig()
	cfg.DataDir = dir

	client, err := OpenClient(cfg)
	if err != nil {
		t.Fatalf("OpenClient: %v", err)
	}

	noop := func(tx *Transaction, note Notification) error { return nil }
	if err := client.RegisterObserver(ObserverSpec{
		ID:        "obs-doc",
		Column:    "content",
		RowPrefix: "doc:",
		Handler:   noop,
	}); err != nil {
		t.Fatal(err)
	}
	if err := client.RegisterObserver(ObserverSpec{
		ID:      "obs-audit",
		Column:  "content",
		RowKey:  "doc:1",
		Handler: noop,
	}); err != nil {
		t.Fatal(err)
	}

	// Commit primary (doc:1/content) and secondary (doc:2/content) plus an unwatched cell.
	tx := client.Begin()
	tx.Set("doc:1", "content", []byte("hello"))
	tx.Set("doc:2", "content", []byte("world"))
	tx.Set("other:1", "content", []byte("ignored-row"))
	tx.Set("doc:1", "title", []byte("ignored-col"))
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}
	commitTS := tx.commitTS

	if err := client.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Reopen from WAL and verify notifications survived restart while unwatched cells have none.
	recovered, err := OpenClient(cfg)
	if err != nil {
		t.Fatalf("reopen client: %v", err)
	}
	defer recovered.Close()

	pending := recovered.store.ScanColumnPrefix(notifyPrefix)
	if len(pending) != 3 {
		t.Fatalf("expected 3 durable notifications after restart, got %d: %+v", len(pending), pending)
	}

	want := []struct {
		row    string
		obsID  string
		column string
	}{
		{"doc:1", "obs-audit", "content"},
		{"doc:1", "obs-doc", "content"},
		{"doc:2", "obs-doc", "content"},
	}

	for i, w := range want {
		obsID, col, ok := parseNotifyColumn(pending[i].Column)
		if !ok {
			t.Fatalf("failed to parse notify column %q", pending[i].Column)
		}
		if pending[i].RowKey != w.row || obsID != w.obsID || col != w.column || pending[i].Timestamp != commitTS {
			t.Fatalf("notification %d = (%s, %s, %s, ts=%d), want (%s, %s, %s, ts=%d)",
				i, pending[i].RowKey, obsID, col, pending[i].Timestamp,
				w.row, w.obsID, w.column, commitTS)
		}
	}
}

func TestAbortedSourceCommitEmitsNoNotifications(t *testing.T) {
	client := newTestClient()
	noop := func(tx *Transaction, note Notification) error { return nil }
	if err := client.RegisterObserver(ObserverSpec{
		ID:      "obs1",
		Column:  "balance",
		Handler: noop,
	}); err != nil {
		t.Fatal(err)
	}

	// Case 1: prewrite conflict on secondary aborts transaction.
	if err := client.store.Put("acct:2", lockColumn("balance"), 1, []byte("locked")); err != nil {
		t.Fatal(err)
	}
	tx1 := client.Begin()
	tx1.Set("acct:1", "balance", []byte("100"))
	tx1.Set("acct:2", "balance", []byte("200"))
	if err := tx1.Commit(); err == nil {
		t.Fatal("expected tx1 commit to fail due to secondary lock")
	}

	if got := client.store.ScanColumnPrefix(notifyPrefix); len(got) != 0 {
		t.Fatalf("expected 0 notifications after prewrite failure, got %+v", got)
	}

	// Case 2: primary lock vanishes before commitPrimary().
	tx2 := client.Begin()
	tx2.Set("acct:1", "balance", []byte("100"))
	if err := tx2.prewrite(); err != nil {
		t.Fatalf("tx2 prewrite: %v", err)
	}
	if err := client.store.DeleteVersions("acct:1", []storage.VersionRef{{Column: lockColumn("balance"), Timestamp: tx2.startTS}}); err != nil {
		t.Fatal(err)
	}
	if err := tx2.commitPrimary(); err == nil {
		t.Fatal("expected commitPrimary to fail when primary lock is missing")
	}

	if got := client.store.ScanColumnPrefix(notifyPrefix); len(got) != 0 {
		t.Fatalf("expected 0 notifications after commitPrimary failure, got %+v", got)
	}
}

func TestResolveLockEmitsNotificationForCommittedSecondary(t *testing.T) {
	client := newTestClient()
	if err := client.RegisterObserver(ObserverSpec{
		ID:      "obs-status",
		Column:  "status",
		Handler: func(tx *Transaction, note Notification) error { return nil },
	}); err != nil {
		t.Fatal(err)
	}

	// Simulate crash after commitPrimary on unwatched primary before commitSecondaries on watched secondary.
	writer := client.Begin()
	writer.Set("acct:1", "balance", []byte("500"))
	writer.Set("acct:2", "status", []byte("active"))
	if err := writer.prewrite(); err != nil {
		t.Fatal(err)
	}
	if err := writer.commitPrimary(); err != nil {
		t.Fatal(err)
	}

	// Before resolution, secondary has no notification yet.
	if got := client.store.ScanColumnPrefix(notifyPrefix); len(got) != 0 {
		t.Fatalf("expected 0 notifications before secondary resolution, got %+v", got)
	}

	// Reader resolves the committed secondary lock lazily.
	reader := client.Begin()
	val, ok, err := reader.Read("acct:2", "status")
	if err != nil || !ok || string(val) != "active" {
		t.Fatalf("Read(acct:2/status) = (%q, %v, %v)", val, ok, err)
	}

	// Notification must now exist at writer.commitTS.
	got := client.store.ScanColumnPrefix(notifyPrefix)
	if len(got) != 1 || got[0].RowKey != "acct:2" || got[0].Timestamp != writer.commitTS {
		t.Fatalf("expected 1 notification at ts=%d for acct:2, got %+v", writer.commitTS, got)
	}
}

func TestAckCommitPrunesOnlyCoveredNotifications(t *testing.T) {
	client := newTestClient()
	if err := client.RegisterObserver(ObserverSpec{
		ID:      "obs1",
		Column:  "val",
		Handler: func(tx *Transaction, note Notification) error { return nil },
	}); err != nil {
		t.Fatal(err)
	}

	// Two source commits before observer starts.
	for _, v := range []string{"v1", "v2"} {
		tx := client.Begin()
		tx.Set("r1", "val", []byte(v))
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}

	// Observer starts at obsTx.startTS (sees v1 and v2).
	obsTx := client.beginObserverTx([]string{"obs1"})

	// While observer is running, a newer source commit arrives at commitTS > obsTx.startTS.
	newerTx := client.Begin()
	newerTx.Set("r1", "val", []byte("v3"))
	if err := newerTx.Commit(); err != nil {
		t.Fatal(err)
	}

	// Observer commits its output + ack.
	obsTx.Set("out:1", "mirror", []byte("v2"))
	ackBytes, err := (ackState{ProcessedUpTo: obsTx.startTS}).encode()
	if err != nil {
		t.Fatal(err)
	}
	obsTx.setAck("obs1", "r1", "val", ackBytes)
	if err := obsTx.Commit(); err != nil {
		t.Fatalf("observer Commit failed: %v", err)
	}

	// Covered notify versions (<= obsTx.startTS) must be pruned, while newerTx's notify (> obsTx.startTS) must remain.
	versions := client.store.Versions("r1", notifyColumn("obs1", "val"))
	if len(versions) != 1 || versions[0].Timestamp != newerTx.commitTS {
		t.Fatalf("expected only newer notify version ts=%d to remain, got %+v", newerTx.commitTS, versions)
	}

	// Reserved ack column itself must not emit any notify: entry.
	if allNotifies := client.store.ScanColumnPrefix(notifyPrefix); len(allNotifies) != 1 {
		t.Fatalf("expected only 1 remaining notify across store, got %+v", allNotifies)
	}
}

func TestCycleSuppressionInObserverChain(t *testing.T) {
	client := newTestClient()
	noop := func(tx *Transaction, note Notification) error { return nil }
	if err := client.RegisterObserver(ObserverSpec{ID: "obsA", Column: "colA", Handler: noop}); err != nil {
		t.Fatal(err)
	}
	if err := client.RegisterObserver(ObserverSpec{ID: "obsB", Column: "colB", Handler: noop}); err != nil {
		t.Fatal(err)
	}

	// obsA writing to colA (self-loop) and colB (DAG downstream).
	obsTxA := client.beginObserverTx([]string{"obsA"})
	obsTxA.Set("r1", "colA", []byte("normalized"))
	obsTxA.Set("r1", "colB", []byte("derived"))
	if err := obsTxA.Commit(); err != nil {
		t.Fatalf("obsTxA Commit failed: %v", err)
	}

	pending := client.store.ScanColumnPrefix(notifyPrefix)
	if len(pending) != 1 {
		t.Fatalf("expected only obsB notification (self-loop suppressed), got %+v", pending)
	}
	obsID, _, ok := parseNotifyColumn(pending[0].Column)
	if !ok || obsID != "obsB" {
		t.Fatalf("expected notify for obsB, got %+v", pending[0])
	}
	meta, err := decodeNotificationMeta(pending[0].Value)
	if err != nil || len(meta.Chain) != 1 || meta.Chain[0] != "obsA" {
		t.Fatalf("expected notification chain [obsA], got %+v (err=%v)", meta, err)
	}

	// obsB carrying chain ["obsA", "obsB"] writes back to colA -> obsA is in chain, so cycle is broken.
	obsTxB := client.beginObserverTx([]string{"obsA", "obsB"})
	obsTxB.Set("r2", "colA", []byte("cycle-back"))
	if err := obsTxB.Commit(); err != nil {
		t.Fatalf("obsTxB Commit failed: %v", err)
	}

	// Still only the original obsB notification (no notify:obsA:colA emitted).
	after := client.store.ScanColumnPrefix(notifyPrefix)
	if len(after) != 1 {
		t.Fatalf("expected cycle-back notification to be suppressed, got %+v", after)
	}
}

func TestUserCannotWriteReservedColumns(t *testing.T) {
	client := newTestClient()

	for _, reserved := range []string{"notify:obs\x00col", "ack:obs\x00col", "data:x", "lock:x", "write:x"} {
		tx := client.Begin()
		tx.Set("r1", reserved, []byte("bad"))
		if err := tx.Commit(); err == nil {
			t.Errorf("expected Commit writing reserved column %q to fail", reserved)
		}
	}
}
