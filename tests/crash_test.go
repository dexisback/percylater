package tests

// Integration tests for crash recovery across Percolator 2PC phases.

import (
	"fmt"
	"os"
	"os/exec"
	"testing"

	"github.com/dexisback/percylater/internal/config"
	"github.com/dexisback/percylater/internal/percolator"
	"github.com/dexisback/percylater/internal/storage"
)

const (
	crashScenarioEnv = "PERCOLATOR_CRASH_SCENARIO"
	crashDirEnv      = "PERCOLATOR_CRASH_DIR"
)

func TestCrashRecovery(t *testing.T) {
	// Child process: write and commit, then exit without closing the client.
	if dir := os.Getenv("PERCOLATOR_CRASH_TEST_DIR"); dir != "" {
		cfg := config.DefaultConfig()
		cfg.DataDir = dir

		client, err := percolator.OpenClient(cfg)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}

		tx := client.Begin()
		tx.Set("users:1", "name", []byte("Amaan"))

		if err := tx.Commit(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}

		// Deliberately skip client.Close().
		os.Exit(0)
	}

	// Parent process: launch the child.
	dir := t.TempDir()

	cmd := exec.Command(
		os.Args[0],
		"-test.run=^TestCrashRecovery$",
	)

	cmd.Env = append(
		os.Environ(),
		"PERCOLATOR_CRASH_TEST_DIR="+dir,
	)

	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("child process failed: %v\n%s", err, output)
	}

	// Reopen storage in a fresh client.
	cfg := config.DefaultConfig()
	cfg.DataDir = dir

	client, err := percolator.OpenClient(cfg)
	if err != nil {
		t.Fatalf("failed to recover client: %v", err)
	}
	defer client.Close()

	// Verify the committed value survived the crash.
	readTx := client.Begin()

	value, exists, err := readTx.Read("users:1", "name")
	if err != nil {
		t.Fatalf("read failed: %v", err)
	}

	if !exists {
		t.Fatal("expected value to survive crash")
	}

	if string(value) != "Amaan" {
		t.Fatalf("got %q, want %q", value, "Amaan")
	}
}

func TestCrashBeforePrimaryCommit(t *testing.T) {
	if scenario := os.Getenv(crashScenarioEnv); scenario != "" {
		runBeforePrimaryCommitChild(os.Getenv(crashDirEnv), scenario)
		os.Exit(0)
	}

	t.Run("UncommittedLocksHideProvisionalData", func(t *testing.T) {
		dir := t.TempDir()
		runCrashChild(t, "TestCrashBeforePrimaryCommit", "before_primary_commit", dir)

		cfg := config.TestConfig()
		cfg.DataDir = dir

		client, err := percolator.OpenClient(cfg)
		if err != nil {
			t.Fatalf("failed to recover client: %v", err)
		}
		defer client.Close()

		// Neither primary nor secondary provisional values may be exposed.
		readTx := client.Begin()

		for _, cell := range []struct {
			row    string
			column string
		}{
			{"accounts", "balance"},
			{"accounts", "status"},
		} {
			val, exists, err := readTx.Read(cell.row, cell.column)
			if err == nil {
				t.Fatalf("expected unresolved lock error reading %s/%s, got (%q, %v)", cell.row, cell.column, val, exists)
			}
			if exists || val != nil {
				t.Fatalf("uncommitted value exposed for %s/%s: (%q, %v)", cell.row, cell.column, val, exists)
			}
		}

		// Current behavior check: startup recovery and lock TTL cleanup are not yet
		// implemented, so abandoned prewrite locks remain blocking until cleaned up.
		writeTx := client.Begin()
		writeTx.Set("accounts", "balance", []byte("999"))
		if err := writeTx.Commit(); err == nil {
			t.Log("abandoned lock was automatically cleared; verify cleanup behavior")
		} else {
			t.Logf("observed expected current gap (abandoned prewrite lock not auto-rolled back): %v", err)
		}

		// Verify no partial committed state is visible after the blocked write either.
		verifyTx := client.Begin()
		if val, exists, err := verifyTx.Read("accounts", "status"); err == nil || exists || val != nil {
			t.Fatalf("expected secondary to remain hidden and locked, got (%q, %v, %v)", val, exists, err)
		}
	})

	t.Run("PrimaryRollbackLazilyCleansSecondary", func(t *testing.T) {
		dir := t.TempDir()
		runCrashChild(t, "TestCrashBeforePrimaryCommit", "after_primary_rollback", dir)

		cfg := config.TestConfig()
		cfg.DataDir = dir

		client, err := percolator.OpenClient(cfg)
		if err != nil {
			t.Fatalf("failed to recover client: %v", err)
		}
		defer client.Close()

		readTx := client.Begin()

		for _, cell := range []struct {
			row    string
			column string
		}{
			{"accounts", "balance"},
			{"accounts", "status"},
		} {
			val, exists, err := readTx.Read(cell.row, cell.column)
			if err != nil {
				t.Fatalf("read %s/%s failed: %v", cell.row, cell.column, err)
			}
			if exists || val != nil {
				t.Fatalf("rolled-back value exposed for %s/%s: (%q, %v)", cell.row, cell.column, val, exists)
			}
		}

		// Secondary lock and provisional data should now be cleaned up, allowing new writes.
		writeTx := client.Begin()
		writeTx.Set("accounts", "status", []byte("inactive"))
		if err := writeTx.Commit(); err != nil {
			t.Fatalf("expected secondary to be writable after lazy rollback cleanup: %v", err)
		}
	})
}

func TestCrashAfterPrimaryCommitBeforeSecondaryCommit(t *testing.T) {
	if os.Getenv(crashScenarioEnv) == "after_primary_commit" {
		runAfterPrimaryCommitChild(os.Getenv(crashDirEnv))
		os.Exit(0)
	}

	dir := t.TempDir()
	runCrashChild(t, "TestCrashAfterPrimaryCommitBeforeSecondaryCommit", "after_primary_commit", dir)

	cfg := config.TestConfig()
	cfg.DataDir = dir

	client, err := percolator.OpenClient(cfg)
	if err != nil {
		t.Fatalf("failed to recover client: %v", err)
	}

	// Start readTx before lazy resolution runs (readTx.startTS == 3, primary commitTS == 2).
	// Seeing the secondary proves lazy resolution committed it at the primary's commitTS (<= 3),
	// rather than allocating a newer timestamp.
	readTx := client.Begin()

	status, exists, err := readTx.Read("accounts", "status")
	if err != nil {
		t.Fatalf("reading secondary cell failed: %v", err)
	}
	if !exists || string(status) != "active" {
		t.Fatalf("secondary accounts/status = (%q, %v), want (\"active\", true)", status, exists)
	}

	// Verify primary and remaining secondary cells are consistently visible.
	balance, exists, err := readTx.Read("accounts", "balance")
	if err != nil {
		t.Fatalf("reading primary cell failed: %v", err)
	}
	if !exists || string(balance) != "500" {
		t.Fatalf("primary accounts/balance = (%q, %v), want (\"500\", true)", balance, exists)
	}

	name, exists, err := readTx.Read("users", "name")
	if err != nil {
		t.Fatalf("reading second secondary cell failed: %v", err)
	}
	if !exists || string(name) != "Amaan" {
		t.Fatalf("secondary users/name = (%q, %v), want (\"Amaan\", true)", name, exists)
	}

	if err := client.Close(); err != nil {
		t.Fatalf("close client: %v", err)
	}

	// Reopen again to verify lazy secondary commits persisted to WAL and were never rolled back.
	recovered, err := percolator.OpenClient(cfg)
	if err != nil {
		t.Fatalf("reopen client: %v", err)
	}
	defer recovered.Close()

	verifyTx := recovered.Begin()
	assertReadCell(t, verifyTx, "accounts", "balance", "500")
	assertReadCell(t, verifyTx, "accounts", "status", "active")
	assertReadCell(t, verifyTx, "users", "name", "Amaan")

	// Secondary locks must be gone so subsequent writes succeed without rolling back committed data.
	updateTx := recovered.Begin()
	updateTx.Set("accounts", "status", []byte("closed"))
	if err := updateTx.Commit(); err != nil {
		t.Fatalf("subsequent commit failed: %v", err)
	}

	afterTx := recovered.Begin()
	assertReadCell(t, afterTx, "accounts", "balance", "500")
	assertReadCell(t, afterTx, "accounts", "status", "closed")
	assertReadCell(t, afterTx, "users", "name", "Amaan")
}

func runCrashChild(t *testing.T, testName, scenario, dir string) {
	t.Helper()

	cmd := exec.Command(os.Args[0], "-test.run=^"+testName+"$")
	cmd.Env = append(
		os.Environ(),
		crashScenarioEnv+"="+scenario,
		crashDirEnv+"="+dir,
	)

	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("child process failed: %v\n%s", err, output)
	}
}

func runBeforePrimaryCommitChild(dir, scenario string) {
	store, err := storage.OpenStore(dir)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	const startTS = uint64(1)
	primary := "accounts\x00balance"
	lockValue, err := (percolator.Lock{
		Primary: primary,
		StartTS: startTS,
	}).Encode()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	switch scenario {
	case "before_primary_commit":
		err = store.ApplyMutations("accounts", []storage.Mutation{
			{Column: "data:balance", Timestamp: startTS, Value: []byte("500")},
			{Column: "lock:balance", Timestamp: startTS, Value: lockValue},
			{Column: "data:status", Timestamp: startTS, Value: []byte("active")},
			{Column: "lock:status", Timestamp: startTS, Value: lockValue},
		})
	case "after_primary_rollback":
		rollbackValue := (percolator.WriteRecord{
			Type:    percolator.WriteRollback,
			StartTS: startTS,
		}).Encode()
		err = store.ApplyMutations("accounts", []storage.Mutation{
			{Column: "write:balance", Timestamp: startTS, Value: rollbackValue},
			{Column: "data:status", Timestamp: startTS, Value: []byte("active")},
			{Column: "lock:status", Timestamp: startTS, Value: lockValue},
		})
	default:
		err = fmt.Errorf("unknown scenario: %s", scenario)
	}

	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	// Exit abruptly without calling store.Close().
}

func runAfterPrimaryCommitChild(dir string) {
	store, err := storage.OpenStore(dir)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	const (
		startTS  = uint64(1)
		commitTS = uint64(2)
	)
	primary := "accounts\x00balance"
	lockValue, err := (percolator.Lock{
		Primary: primary,
		StartTS: startTS,
	}).Encode()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	// Phase 1: prewrite primary and secondary cells across multiple rows.
	if err := store.ApplyMutations("accounts", []storage.Mutation{
		{Column: "data:balance", Timestamp: startTS, Value: []byte("500")},
		{Column: "lock:balance", Timestamp: startTS, Value: lockValue},
		{Column: "data:status", Timestamp: startTS, Value: []byte("active")},
		{Column: "lock:status", Timestamp: startTS, Value: lockValue},
	}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	if err := store.ApplyMutations("users", []storage.Mutation{
		{Column: "data:name", Timestamp: startTS, Value: []byte("Amaan")},
		{Column: "lock:name", Timestamp: startTS, Value: lockValue},
	}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	// Phase 2a: commit only the primary, then terminate before commitSecondaries().
	writeValue := (percolator.WriteRecord{
		Type:    percolator.WritePut,
		StartTS: startTS,
	}).Encode()

	err = store.ApplyMutationsAndDeleteIf(
		"accounts",
		[]storage.Mutation{
			{Column: "write:balance", Timestamp: commitTS, Value: writeValue},
		},
		[]storage.VersionRef{
			{Column: "lock:balance", Timestamp: startTS},
		},
		nil,
	)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	// Exit abruptly without calling store.Close().
}

func assertReadCell(t *testing.T, tx *percolator.Transaction, row, column, want string) {
	t.Helper()

	got, exists, err := tx.Read(row, column)
	if err != nil {
		t.Fatalf("Read(%s/%s) failed: %v", row, column, err)
	}
	if !exists {
		t.Fatalf("expected %s/%s to exist", row, column)
	}
	if string(got) != want {
		t.Fatalf("%s/%s = %q, want %q", row, column, got, want)
	}
}
