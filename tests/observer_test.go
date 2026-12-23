package tests

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/dexisback/percylater/internal/config"
	"github.com/dexisback/percylater/internal/oracle"
	"github.com/dexisback/percylater/internal/percolator"
	"github.com/dexisback/percylater/internal/storage"
)

const (
	obsCrashScenarioEnv = "PERCOLATOR_OBSERVER_CRASH_SCENARIO"
	obsCrashDirEnv      = "PERCOLATOR_OBSERVER_CRASH_DIR"
)

func newObserverTestClient() *percolator.Client {
	return percolator.NewClient(storage.NewStore(), oracle.New(0), config.TestConfig())
}

func TestObserverCoalescesMultipleUpdates(t *testing.T) {
	client := newObserverTestClient()
	var runs atomic.Int32

	if err := client.RegisterObserver(percolator.ObserverSpec{
		ID:     "coalesce",
		Column: "val",
		Handler: func(tx *percolator.Transaction, note percolator.Notification) error {
			runs.Add(1)
			v, ok, err := tx.Read(note.RowKey, note.Column)
			if err != nil || !ok {
				return fmt.Errorf("read watched cell: ok=%v err=%w", ok, err)
			}
			tx.Set("out:"+note.RowKey, "latest", v)
			return nil
		},
	}); err != nil {
		t.Fatal(err)
	}

	// Commit three updates before running any observer worker.
	for _, val := range []string{"v1", "v2", "v3"} {
		tx := client.Begin()
		tx.Set("doc:1", "val", []byte(val))
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}

	report, err := client.RunUntilIdle(context.Background())
	if err != nil {
		t.Fatalf("RunUntilIdle failed: %v", err)
	}
	if runs.Load() != 1 || report.Processed != 1 {
		t.Fatalf("expected 1 coalesced execution, got runs=%d report=%+v", runs.Load(), report)
	}

	got, ok, err := client.Begin().Read("out:doc:1", "latest")
	if err != nil || !ok || string(got) != "v3" {
		t.Fatalf("expected coalesced value v3, got (%q, %v, %v)", got, ok, err)
	}
}

func TestCompetingWorkersOnlyCommitOnce(t *testing.T) {
	client := newObserverTestClient()

	entered := make(chan int32, 2)
	release := make(chan struct{})
	var seq atomic.Int32

	if err := client.RegisterObserver(percolator.ObserverSpec{
		ID:     "racer",
		Column: "input",
		Handler: func(tx *percolator.Transaction, note percolator.Notification) error {
			id := seq.Add(1)
			val, ok, err := tx.Read(note.RowKey, note.Column)
			if err != nil || !ok {
				return fmt.Errorf("read input: ok=%v err=%w", ok, err)
			}
			tx.Set("result", "winner", []byte(fmt.Sprintf("%s-by-%d", val, id)))
			tx.Set("attempts", fmt.Sprintf("worker-%d", id), []byte("committed"))

			// Synchronize deterministically so both workers enter Handler before either commits.
			entered <- id
			<-release
			return nil
		},
	}); err != nil {
		t.Fatal(err)
	}

	src := client.Begin()
	src.Set("job:1", "input", []byte("task"))
	if err := src.Commit(); err != nil {
		t.Fatal(err)
	}

	var (
		wg      sync.WaitGroup
		reports [2]percolator.ProcessReport
		errs    [2]error
	)

	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			reports[idx], errs[idx] = client.ProcessPendingOnce(context.Background())
		}(i)
	}

	// Wait until both workers have passed ack check and entered the handler.
	<-entered
	<-entered
	close(release)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("worker %d returned unexpected non-conflict error: %v", i, err)
		}
	}

	totalProcessed := reports[0].Processed + reports[1].Processed
	totalConflicts := reports[0].Conflicts + reports[1].Conflicts
	totalFailed := reports[0].Failed + reports[1].Failed

	if totalProcessed != 1 || totalConflicts != 1 || totalFailed != 0 {
		t.Fatalf("expected 1 processed and 1 conflict, got reports=%+v", reports)
	}

	// Only one worker's secondary attempt marker may have committed.
	readTx := client.Begin()
	_, ok1, err := readTx.Read("attempts", "worker-1")
	if err != nil {
		t.Fatal(err)
	}
	_, ok2, err := readTx.Read("attempts", "worker-2")
	if err != nil {
		t.Fatal(err)
	}
	if ok1 == ok2 {
		t.Fatalf("expected exactly one worker output to commit, got worker-1=%v worker-2=%v", ok1, ok2)
	}

	// No pending work should remain.
	after, err := client.ProcessPendingOnce(context.Background())
	if err != nil || after.Discovered != 0 {
		t.Fatalf("expected 0 pending notifications after race, got %+v err=%v", after, err)
	}
}

func TestConcurrentSourceUpdateDuringObserverExecution(t *testing.T) {
	client := newObserverTestClient()

	inHandler := make(chan struct{})
	proceed := make(chan struct{})
	var runs atomic.Int32

	if err := client.RegisterObserver(percolator.ObserverSpec{
		ID:     "concurrent-obs",
		Column: "body",
		Handler: func(tx *percolator.Transaction, note percolator.Notification) error {
			n := runs.Add(1)
			val, ok, err := tx.Read(note.RowKey, note.Column)
			if err != nil || !ok {
				return fmt.Errorf("read body: ok=%v err=%w", ok, err)
			}
			tx.Set("mirror", note.RowKey, val)
			if n == 1 {
				close(inHandler)
				<-proceed
			}
			return nil
		},
	}); err != nil {
		t.Fatal(err)
	}

	tx1 := client.Begin()
	tx1.Set("doc:1", "body", []byte("v1"))
	if err := tx1.Commit(); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := client.ProcessPendingOnce(context.Background())
		done <- err
	}()

	<-inHandler

	// Commit a newer source version while the observer is still running at snapshot v1.
	tx2 := client.Begin()
	tx2.Set("doc:1", "body", []byte("v2"))
	if err := tx2.Commit(); err != nil {
		t.Fatal(err)
	}

	close(proceed)
	if err := <-done; err != nil {
		t.Fatalf("first ProcessPendingOnce failed: %v", err)
	}

	// Output reflects v1, and v2 must still be discovered and processed on the next pass.
	v, ok, err := client.Begin().Read("mirror", "doc:1")
	if err != nil || !ok || string(v) != "v1" {
		t.Fatalf("expected mirror=v1 after first pass, got (%q, %v, %v)", v, ok, err)
	}

	report2, err := client.RunUntilIdle(context.Background())
	if err != nil || report2.Processed != 1 {
		t.Fatalf("expected second pass to process concurrent update v2, got %+v err=%v", report2, err)
	}

	v, ok, err = client.Begin().Read("mirror", "doc:1")
	if err != nil || !ok || string(v) != "v2" {
		t.Fatalf("expected mirror=v2 after second pass, got (%q, %v, %v)", v, ok, err)
	}
}

func TestObserverCycleDoesNotLoopInfinitely(t *testing.T) {
	t.Run("SelfWriteTerminates", func(t *testing.T) {
		client := newObserverTestClient()
		var runs atomic.Int32

		if err := client.RegisterObserver(percolator.ObserverSpec{
			ID:     "normalizer",
			Column: "tag",
			Handler: func(tx *percolator.Transaction, note percolator.Notification) error {
				runs.Add(1)
				v, ok, err := tx.Read(note.RowKey, note.Column)
				if err != nil || !ok {
					return err
				}
				tx.Set(note.RowKey, note.Column, append([]byte("norm:"), v...))
				return nil
			},
		}); err != nil {
			t.Fatal(err)
		}

		tx := client.Begin()
		tx.Set("item:1", "tag", []byte("raw"))
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}

		report, err := client.RunUntilIdle(context.Background())
		if err != nil {
			t.Fatalf("RunUntilIdle failed: %v", err)
		}
		if runs.Load() != 1 || report.Processed != 1 {
			t.Fatalf("expected self-writing observer to execute once, got runs=%d report=%+v", runs.Load(), report)
		}

		val, ok, err := client.Begin().Read("item:1", "tag")
		if err != nil || !ok || string(val) != "norm:raw" {
			t.Fatalf("got (%q, %v, %v), want norm:raw", val, ok, err)
		}
	})

	t.Run("MutualCycleBreaksAndDAGCompletes", func(t *testing.T) {
		client := newObserverTestClient()
		var runsA, runsB, runsC atomic.Int32

		// A -> B -> A (cycle) and B -> C (DAG sink).
		if err := client.RegisterObserver(percolator.ObserverSpec{
			ID:     "obsA",
			Column: "colA",
			Handler: func(tx *percolator.Transaction, note percolator.Notification) error {
				runsA.Add(1)
				v, _, err := tx.Read(note.RowKey, note.Column)
				if err != nil {
					return err
				}
				tx.Set(note.RowKey, "colB", append([]byte("A:"), v...))
				return nil
			},
		}); err != nil {
			t.Fatal(err)
		}

		if err := client.RegisterObserver(percolator.ObserverSpec{
			ID:     "obsB",
			Column: "colB",
			Handler: func(tx *percolator.Transaction, note percolator.Notification) error {
				runsB.Add(1)
				v, _, err := tx.Read(note.RowKey, note.Column)
				if err != nil {
					return err
				}
				tx.Set(note.RowKey, "colA", append([]byte("B:"), v...))
				tx.Set(note.RowKey, "colC", append([]byte("done:"), v...))
				return nil
			},
		}); err != nil {
			t.Fatal(err)
		}

		if err := client.RegisterObserver(percolator.ObserverSpec{
			ID:     "obsC",
			Column: "colC",
			Handler: func(tx *percolator.Transaction, note percolator.Notification) error {
				runsC.Add(1)
				v, _, err := tx.Read(note.RowKey, note.Column)
				if err != nil {
					return err
				}
				tx.Set("final", note.RowKey, v)
				return nil
			},
		}); err != nil {
			t.Fatal(err)
		}

		tx := client.Begin()
		tx.Set("r1", "colA", []byte("start"))
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}

		report, err := client.RunUntilIdle(context.Background())
		if err != nil {
			t.Fatalf("RunUntilIdle failed: %v", err)
		}
		if runsA.Load() != 1 || runsB.Load() != 1 || runsC.Load() != 1 || report.Processed != 3 {
			t.Fatalf("unexpected execution counts A=%d B=%d C=%d report=%+v",
				runsA.Load(), runsB.Load(), runsC.Load(), report)
		}

		got, ok, err := client.Begin().Read("final", "r1")
		if err != nil || !ok || string(got) != "done:A:start" {
			t.Fatalf("final/r1 = (%q, %v, %v), want done:A:start", got, ok, err)
		}
	})
}

func TestObserverRestartCrashRecovery(t *testing.T) {
	if scenario := os.Getenv(obsCrashScenarioEnv); scenario != "" {
		execObserverCrashChild(os.Getenv(obsCrashDirEnv), scenario)
		os.Exit(0)
	}

	t.Run("PendingNotificationSurvivesCrash", func(t *testing.T) {
		dir := t.TempDir()
		runObserverCrashChild(t, dir, "commit_without_running_worker")

		cfg := config.TestConfig()
		cfg.DataDir = dir
		client, err := percolator.OpenClient(cfg)
		if err != nil {
			t.Fatalf("OpenClient failed: %v", err)
		}
		defer client.Close()

		var runs atomic.Int32
		if err := registerCrashDemoObserver(client, &runs); err != nil {
			t.Fatal(err)
		}

		report, err := client.RunUntilIdle(context.Background())
		if err != nil || report.Processed != 1 || runs.Load() != 1 {
			t.Fatalf("expected pending notification to run after restart, got report=%+v runs=%d err=%v", report, runs.Load(), err)
		}

		val, ok, err := client.Begin().Read("index:doc1", "summary")
		if err != nil || !ok || string(val) != "indexed:hello" {
			t.Fatalf("got (%q, %v, %v), want indexed:hello", val, ok, err)
		}
	})

	t.Run("AcknowledgedNotificationIsNotReprocessedAfterCrash", func(t *testing.T) {
		dir := t.TempDir()
		runObserverCrashChild(t, dir, "commit_and_process_then_exit")

		cfg := config.TestConfig()
		cfg.DataDir = dir
		client, err := percolator.OpenClient(cfg)
		if err != nil {
			t.Fatalf("OpenClient failed: %v", err)
		}
		defer client.Close()

		var runs atomic.Int32
		if err := registerCrashDemoObserver(client, &runs); err != nil {
			t.Fatal(err)
		}

		report, err := client.ProcessPendingOnce(context.Background())
		if err != nil || report.Discovered != 0 || runs.Load() != 0 {
			t.Fatalf("expected 0 pending notifications after restart, got report=%+v runs=%d err=%v", report, runs.Load(), err)
		}

		val, ok, err := client.Begin().Read("index:doc1", "summary")
		if err != nil || !ok || string(val) != "indexed:hello" {
			t.Fatalf("got (%q, %v, %v), want indexed:hello", val, ok, err)
		}
	})

	t.Run("CrashedSecondaryCommitIsRolledForwardAndObserved", func(t *testing.T) {
		dir := t.TempDir()
		runObserverCrashChild(t, dir, "crash_after_primary_before_watched_secondary")

		cfg := config.TestConfig()
		cfg.DataDir = dir
		client, err := percolator.OpenClient(cfg)
		if err != nil {
			t.Fatalf("OpenClient failed: %v", err)
		}
		defer client.Close()

		var runs atomic.Int32
		if err := registerCrashDemoObserver(client, &runs); err != nil {
			t.Fatal(err)
		}

		report, err := client.RunUntilIdle(context.Background())
		if err != nil || report.Processed != 1 || runs.Load() != 1 {
			t.Fatalf("expected crashed secondary lock to roll forward and trigger observer, got report=%+v runs=%d err=%v", report, runs.Load(), err)
		}

		val, ok, err := client.Begin().Read("index:doc1", "summary")
		if err != nil || !ok || string(val) != "indexed:hello" {
			t.Fatalf("got (%q, %v, %v), want indexed:hello", val, ok, err)
		}
	})
}

func registerCrashDemoObserver(client *percolator.Client, runs *atomic.Int32) error {
	return client.RegisterObserver(percolator.ObserverSpec{
		ID:        "indexer",
		Column:    "body",
		RowPrefix: "doc",
		Handler: func(tx *percolator.Transaction, note percolator.Notification) error {
			runs.Add(1)
			val, ok, err := tx.Read(note.RowKey, note.Column)
			if err != nil || !ok {
				return fmt.Errorf("read watched cell: ok=%v err=%w", ok, err)
			}
			tx.Set("index:"+note.RowKey, "summary", append([]byte("indexed:"), val...))
			return nil
		},
	})
}

func runObserverCrashChild(t *testing.T, dir, scenario string) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestObserverRestartCrashRecovery$")
	cmd.Env = append(os.Environ(), obsCrashScenarioEnv+"="+scenario, obsCrashDirEnv+"="+dir)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("child failed (%s): %v\n%s", scenario, err, out)
	}
}

func execObserverCrashChild(dir, scenario string) {
	cfg := config.TestConfig()
	cfg.DataDir = dir

	if scenario == "crash_after_primary_before_watched_secondary" {
		store, err := storage.OpenStore(dir)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		const startTS = uint64(1)
		const commitTS = uint64(2)
		lockVal, err := (percolator.Lock{Primary: "meta\x00seq", StartTS: startTS}).Encode()
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if err := store.ApplyMutations("meta", []storage.Mutation{
			{Column: "data:seq", Timestamp: startTS, Value: []byte("1")},
			{Column: "lock:seq", Timestamp: startTS, Value: lockVal},
		}); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if err := store.ApplyMutations("doc1", []storage.Mutation{
			{Column: "data:body", Timestamp: startTS, Value: []byte("hello")},
			{Column: "lock:body", Timestamp: startTS, Value: lockVal},
		}); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		writeVal := (percolator.WriteRecord{Type: percolator.WritePut, StartTS: startTS}).Encode()
		if err := store.ApplyMutationsAndDeleteIf(
			"meta",
			[]storage.Mutation{{Column: "write:seq", Timestamp: commitTS, Value: writeVal}},
			[]storage.VersionRef{{Column: "lock:seq", Timestamp: startTS}},
			nil,
		); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}

	client, err := percolator.OpenClient(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	var runs atomic.Int32
	if err := registerCrashDemoObserver(client, &runs); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	tx := client.Begin()
	tx.Set("doc1", "body", []byte("hello"))
	if err := tx.Commit(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	if scenario == "commit_and_process_then_exit" {
		if _, err := client.RunUntilIdle(context.Background()); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	// Exit abruptly without Close() to simulate process crash.
}
