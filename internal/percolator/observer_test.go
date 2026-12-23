package percolator

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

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

func TestWorkerProcessesAndAcknowledgesAtomically(t *testing.T) {
	client := newTestClient()
	var runs atomic.Int32
	var sourceCommitTS uint64
	var obsStartTS uint64

	if err := client.RegisterObserver(ObserverSpec{
		ID:     "mirror",
		Column: "raw",
		Handler: func(tx *Transaction, note Notification) error {
			runs.Add(1)
			obsStartTS = tx.startTS

			val, ok, err := tx.Read(note.RowKey, note.Column)
			if err != nil {
				return err
			}
			if !ok {
				return errors.New("expected watched cell to exist")
			}

			tx.Set("derived:"+note.RowKey, "upper", []byte("PROCESSED:"+string(val)))
			return nil
		},
	}); err != nil {
		t.Fatal(err)
	}

	tx := client.Begin()
	tx.Set("item1", "raw", []byte("alpha"))
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	sourceCommitTS = tx.commitTS

	report, err := client.RunUntilIdle(context.Background())
	if err != nil {
		t.Fatalf("RunUntilIdle failed: %v", err)
	}
	if report.Processed != 1 || report.Failed != 0 || runs.Load() != 1 {
		t.Fatalf("unexpected report/runs: report=%+v runs=%d", report, runs.Load())
	}
	if obsStartTS <= sourceCommitTS {
		t.Fatalf("expected observer tx startTS (%d) > source commitTS (%d)", obsStartTS, sourceCommitTS)
	}

	// Derived cell and ack must both exist via snapshot reads.
	verifyTx := client.Begin()
	derived, ok, err := verifyTx.Read("derived:item1", "upper")
	if err != nil || !ok || string(derived) != "PROCESSED:alpha" {
		t.Fatalf("derived read = (%q, %v, %v)", derived, ok, err)
	}

	ackRaw, ok, err := verifyTx.Read("item1", ackColumn("mirror", "raw"))
	if err != nil || !ok {
		t.Fatalf("expected committed ack, got (%q, %v, %v)", ackRaw, ok, err)
	}
	ack, err := decodeAckState(ackRaw)
	if err != nil || ack.ProcessedUpTo != obsStartTS {
		t.Fatalf("unexpected ack state: %+v, err=%v", ack, err)
	}

	// Subsequent scan must find zero pending work and never re-run the handler.
	report2, err := client.ProcessPendingOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if report2.Discovered != 0 || runs.Load() != 1 {
		t.Fatalf("expected 0 pending work on second pass, got %+v, runs=%d", report2, runs.Load())
	}
}

func TestWorkerRetriesAfterHandlerErrorAndCommitAbort(t *testing.T) {
	client := newTestClient()
	var failHandler atomic.Bool
	failHandler.Store(true)
	var attempts atomic.Int32

	if err := client.RegisterObserver(ObserverSpec{
		ID:     "obs-retry",
		Column: "input",
		Handler: func(tx *Transaction, note Notification) error {
			attempts.Add(1)
			val, ok, err := tx.Read(note.RowKey, note.Column)
			if err != nil {
				return err
			}
			if !ok {
				return errors.New("missing input")
			}
			if failHandler.Load() {
				return errors.New("transient downstream error")
			}
			tx.Set("out:"+note.RowKey, "result", append([]byte("ok:"), val...))
			return nil
		},
	}); err != nil {
		t.Fatal(err)
	}

	tx := client.Begin()
	tx.Set("k1", "input", []byte("payload"))
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	// Attempt 1: handler returns error -> ack must not advance, output must not exist.
	report1, err := client.ProcessPendingOnce(context.Background())
	if err == nil || report1.Failed != 1 || report1.Processed != 0 {
		t.Fatalf("expected 1 failed attempt, got report=%+v err=%v", report1, err)
	}

	checkTx := client.Begin()
	if _, ok, err := checkTx.Read("out:k1", "result"); err != nil || ok {
		t.Fatalf("expected no output after handler error, got ok=%v err=%v", ok, err)
	}
	if _, ok, err := checkTx.Read("k1", ackColumn("obs-retry", "input")); err != nil || ok {
		t.Fatalf("expected no ack after handler error, got ok=%v err=%v", ok, err)
	}

	// Attempt 2: handler succeeds, but output cell has a blocking lock -> tx.Commit() aborts!
	failHandler.Store(false)
	if err := client.store.Put("out:k1", lockColumn("result"), 1, []byte("blocker")); err != nil {
		t.Fatal(err)
	}
	report2, err := client.ProcessPendingOnce(context.Background())
	if err != nil || report2.Conflicts != 1 || report2.Processed != 0 {
		t.Fatalf("expected conflict on locked output cell, got report=%+v err=%v", report2, err)
	}
	if _, ok, err := client.Begin().Read("k1", ackColumn("obs-retry", "input")); err != nil || ok {
		t.Fatalf("expected ack to remain uncommitted after aborted observer commit, got ok=%v err=%v", ok, err)
	}

	// Attempt 3: clear blocker and retry -> succeeds cleanly.
	if err := client.store.DeleteVersions("out:k1", []storage.VersionRef{{Column: lockColumn("result"), Timestamp: 1}}); err != nil {
		t.Fatal(err)
	}
	report3, err := client.RunUntilIdle(context.Background())
	if err != nil || report3.Processed != 1 {
		t.Fatalf("expected retry to succeed, got report=%+v err=%v", report3, err)
	}

	val, ok, err := client.Begin().Read("out:k1", "result")
	if err != nil || !ok || string(val) != "ok:payload" {
		t.Fatalf("expected ok:payload after retry, got (%q, %v, %v)", val, ok, err)
	}
	if attempts.Load() != 3 {
		t.Fatalf("expected 3 total attempts, got %d", attempts.Load())
	}
}

func TestStartWorkersBackgroundExecution(t *testing.T) {
	cfg := config.TestConfig()
	cfg.ObserverPollInterval = 10 * time.Millisecond
	client := NewClient(storage.NewStore(), newTestClient().oracle, cfg)

	entered := make(chan struct{}, 1)
	if err := client.RegisterObserver(ObserverSpec{
		ID:     "bg",
		Column: "msg",
		Handler: func(tx *Transaction, note Notification) error {
			val, ok, err := tx.Read(note.RowKey, note.Column)
			if err != nil || !ok {
				return err
			}
			tx.Set("log", note.RowKey, val)
			select {
			case entered <- struct{}{}:
			default:
			}
			return nil
		},
	}); err != nil {
		t.Fatal(err)
	}

	stop := client.StartWorkers(context.Background())
	defer stop()

	tx := client.Begin()
	tx.Set("row1", "msg", []byte("hello-bg"))
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for background observer worker")
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		val, ok, err := client.Begin().Read("log", "row1")
		if err == nil && ok {
			if string(val) != "hello-bg" {
				t.Fatalf("got %q, want hello-bg", val)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for committed observer output (ok=%v err=%v)", ok, err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
