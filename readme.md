# percylater

A single-node Go implementation of distributed transactions based on Google's Percolator paper (*Large-scale Incremental Processing Using Distributed Transactions and Notifications*, Peng & Dabek, OSDI 2010).

## First principles: why Percolator exists

A Bigtable-style key-value store gives you atomic reads and writes on a single row, but not across multiple rows. Transferring money from `account:A` to `account:B` needs both rows to update together or not at all.

Percolator builds multi-row ACID transactions with snapshot isolation out of single-row primitives using three ideas:

1. **MVCC column families (`data:`, `lock:`, `write:`):** Each logical column is stored across three physical columns keyed by timestamp. Storing data separately from commit metadata lets a transaction stage provisional writes before committing.
2. **A monotonic Timestamp Oracle (TSO):** Every transaction gets a `startTS` when it begins and a `commitTS` when it commits. Ordering timestamps globally gives snapshot isolation without a centralized transaction coordinator.
3. **A designated primary cell:** One cell in a transaction (`tx.writes[0]`) acts as the atomic commit point. Once the primary writes its commit record and clears its lock, the transaction is committed. Secondary cells can finish committing asynchronously, or be resolved lazily by readers if the client crashes.

## Architecture

The project is split into three core packages plus configuration, CLI entrypoints, and integration tests:

| Path | Responsibility |
| :--- | :--- |
| `internal/config/config.go` | Central `Config` (`DataDir`, `LockWaitTimeout`, `LockRetryInterval`, `CleanupInterval`, `ObserverPollInterval`, `ObserverWorkers`, `DisableWALSync`) with `DefaultConfig()` and `TestConfig()`. |
| `internal/oracle/oracle.go` | Mutex-guarded monotonic `uint64` timestamp allocator (`Oracle.Next()`). |
| `internal/storage/mvcc.go` | `Version` struct (`Timestamp uint64`, `Value []byte`). |
| `internal/storage/row.go` | Per-row `sync.RWMutex`, MVCC descending-timestamp storage, conditional atomic primitives, `collectColumnPrefix()`, and `maxTimestamp()`. |
| `internal/storage/store.go` | `Store` row map (`Store.mu`), WAL `persistFunc` wiring, `MaxTimestamp()`, `Versions()`, `ScanColumnPrefix()`, `ScanRowPrefix()`, and `SyncWAL()`. |
| `internal/storage/wal.go` | Binary-framed, CRC32-verified write-ahead log (`OpenWAL`, `Append`, `Replay`, `truncateTail`, `SetSync`, `Sync`, `Close`). |
| `internal/storage/recovery.go` | `OpenStore()` startup WAL replay (`applyWALRecord`) and `Store.Close()`. |
| `internal/percolator/client.go` | `Client` lifecycle (`NewClient`, `OpenClient` with storage recovery and oracle re-seeding, `Close`), observer registry, and worker wake signaling. |
| `internal/percolator/transaction.go` | `Transaction`, `Write`, `Begin()`, `Set()`, `Delete()`, `StartTS()`, and `CommitTS()`. |
| `internal/percolator/prewrite.go` | `Lock` JSON codec (`Primary`, `StartTS`, `Delete`, `ObserverChain`), column prefixes, reserved-column protection, and phase-1 `prewrite()`. |
| `internal/percolator/write_record.go` | 9-byte `WriteRecord` codec distinguishing `WritePut`, `WriteRollback`, and `WriteDelete`. |
| `internal/percolator/commit.go` | Phase-2 `commitPrimary()`, `commitSecondaries()`, `Commit()`, atomic `notify:` emission, and atomic `ack:` pruning. |
| `internal/percolator/read.go` | Snapshot `Read()` (respecting `WriteDelete` tombstones), `resolveLock()`, `tryResolveCellLock()`, and backoff retry loop `resolveLockWithWait()`. |
| `internal/percolator/cleanup.go` | `rollback()` writing primary `WriteRollback` markers and deleting provisional data and locks. |
| `internal/percolator/observer.go` | Observer registration (`RegisterObserver`, `UnregisterObserver`, `Observers`), `notify:`/`ack:` codecs, cycle-suppression chain helpers, and commit mutation builders. |
| `internal/percolator/worker.go` | Pending notification discovery (`ProcessPendingOnce`, `RunUntilIdle`, `StartWorkers`), watched-lock recovery, competing-worker execution, and retries. |
| `internal/indexer/` | Incremental indexing demo application (`corpus.go`, `seed.go`, `rebuild.go`, `updater.go`): deterministic corpus/tokenizer, seeding, full rebuild baseline, verifier, and observer updater. |
| `cmd/percolator/` | Node server entrypoint (`serve`/no-args) plus incremental indexing demo subcommands (`seed`, `update`, `rebuild`, `verify`). |
| `cmd/bench/main.go` | Sequential single-key transaction benchmark CLI (`-n`, `-data-dir`). |
| `tests/` | Public API transaction (`transaction_test.go`), subprocess crash recovery (`crash_test.go`), observer concurrency/recovery (`observer_test.go`), and incremental indexing (`indexer_test.go`) tests. |

Stub files currently containing only package declarations or test outlines: `internal/percolator/recovery.go` and `tests/bank_test.go`.

### Storage primitives (`internal/storage`)

Because `Row` only locks one row at a time, `Store` exposes four row-level operations for Percolator to compose:

- `Put` / `ApplyMutations`: insertion-only writes within one row (used during prewrites or standalone puts).
- `ApplyMutationsIf`: runs a `RowCheck` condition under `Row.mu` before inserting a batch (used by `prewrite()` to verify no lock or newer commit exists).
- `DeleteVersions`: removes specific `(Column, Timestamp)` entries (used by `rollback()` to clean up secondary rows).
- `ApplyMutationsAndDeleteIf`: atomically checks a condition, inserts mutations, and deletes exact versions under one `Row.mu` acquisition (used by `commitPrimary()`, `commitSecondaries()`, `resolveLock()`, and `rollback()` on the primary).

### Why WAL persistence uses a `persist` callback

Rather than calling `WAL.Append()` inside `Store` before invoking `Row`, `Store` builds a `persist` closure via `persistFunc()` and passes it into `Row`:

1. `Row` acquires `Row.mu`, runs `RowCheck`, and validates the entire mutation batch before calling `persist()`. Rejected operations (such as lock conflicts or duplicate timestamps) never enter the WAL.
2. Because `persist()` executes under `Row.mu`, concurrent writers to the same row are serialized, so the order of records in `wal.log` matches the order applied to memory.
3. `Row` stays unaware of files, `WAL`, and JSON. `NewStore()` passes `nil` for in-memory tests; `NewStoreWithWAL(wal)` injects `s.wal.Append`.

## Transaction flow

### 1. Begin and buffer writes (`transaction.go`)

- `client.Begin()` allocates `tx.startTS` from `Oracle.Next()`.
- `tx.Set(rowKey, column, value)` appends a cloned `Write` to `tx.writes`. Nothing touches storage until `Commit()`.

### 2. Phase 1: Prewrite (`prewrite.go`)

The first entry `tx.writes[0]` becomes the transaction's primary cell (`rowKey + "\x00" + column`). For each write, `prewrite()` runs `ApplyMutationsIf` row by row:

1. Reject if `lock:<col>` has any version (another transaction holds a lock).
2. Reject if `write:<col>` has a `WriteRollback` record at `tx.startTS` (guards against reusing an aborted timestamp).
3. Reject if `write:<col>` has any entry with `Timestamp > tx.startTS` (a concurrent transaction committed after our snapshot began).
4. Persist and insert `data:<col>` at `tx.startTS` and `lock:<col>` (JSON `Lock{Primary, StartTS}`) at `tx.startTS`.

Because atomic storage operations only span one row, if prewriting a later row fails, `prewrite()` calls `tx.rollback()` immediately to remove earlier provisional data and locks.

### 3. Rollback and write markers (`cleanup.go`, `write_record.go`)

Early versions of `rollback()` simply deleted provisional data and locks. When a crash or concurrent reader hits a leftover secondary lock, deleting the primary lock without leaving a marker makes it impossible to tell whether the primary aborted or simply had not committed yet.

To distinguish committed writes from aborted transactions, `write:<col>` stores a 9-byte `WriteRecord`:

```text
+-------------------+----------------------------------+
| Byte 0: WriteType | Bytes 1..8: StartTS (uint64 BE)  |
+-------------------+----------------------------------+
  1 = WritePut        Timestamp of data:<col> version
  2 = WriteRollback
  3 = WriteDelete     Tombstone shadowing older versions
```

`tx.rollback()` atomically verifies `tx` still owns `lock:<primary>` (via `ApplyMutationsAndDeleteIf`), writes `WriteRollback` at `tx.startTS`, deletes `data:<primary>` and `lock:<primary>`, and then deletes `data:` and `lock:` across `tx.writes[1:]`. If `WritePut` already exists for `tx.startTS` on the primary, `rollback()` refuses to roll back and returns an error.

### 4. Phase 2: Commit (`commit.go`)

1. **Primary commit (`commitPrimary`):** Allocates `commitTS` from `Oracle.Next()`, then uses `ApplyMutationsAndDeleteIf` on `tx.writes[0]` to verify the primary lock still belongs to `tx`, write `WritePut(tx.startTS)` at `commitTS` into `write:<primary>`, and delete `lock:<primary>` at `tx.startTS`. If this fails, `Commit()` calls `tx.rollback()`.
2. **Secondary commit (`commitSecondaries`):** Iterates over `tx.writes[1:]` and replaces each `lock:<col>` with `WritePut(tx.startTS)` at the same `commitTS`. Once `commitPrimary()` succeeds, `Commit()` never rolls back even if a secondary step returns an error.

### 5. Snapshot reads and lazy lock resolution (`read.go`)

`tx.Read(rowKey, column)` reads as of `tx.startTS`:

1. `resolveLockWithWait()` inspects the latest `lock:<col>`. If no lock exists, or `lockVersion.Timestamp > tx.startTS`, the read proceeds (a newer transaction cannot commit at `<= tx.startTS`).
2. If a lock has `Timestamp <= tx.startTS`, `resolveLock()` parses `Lock.Primary` and scans `write:<primary>`:
   - If `WritePut` for `lock.StartTS` exists, the transaction committed. `resolveLock()` atomically writes `WritePut(lock.StartTS)` at the primary's `commitTS` and deletes the secondary lock.
   - If `WriteRollback` for `lock.StartTS` exists, the transaction aborted. `resolveLock()` atomically deletes the secondary's `data:<col>` and `lock:<col>` at `lock.StartTS`.
   - If neither exists, `resolveLock()` returns `errLockUnresolved`, and `resolveLockWithWait()` polls at `LockRetryInterval` until `LockWaitTimeout` expires.
3. Once locks at `<= tx.startTS` are clear, `Read()` scans `write:<col>` for the newest `WritePut` with `Timestamp <= tx.startTS`, extracts `WriteRecord.StartTS`, and returns the matching `data:<col>` value.

## WAL format and recovery (`wal.go`, `recovery.go`)

Each mutation or deletion batch persists to `<DataDir>/wal.log` as a framed record:

```text
+--------------------+--------------------+---------------------------+
| Length (4B uint32) | CRC32 (4B uint32)  | Payload (Length bytes)    |
| BigEndian          | IEEE of Payload    | JSON-encoded WALRecord    |
+--------------------+--------------------+---------------------------+
```

`WALRecord` holds `RowKey string`, `Mutations []Mutation`, and `Deletions []VersionRef`. Maximum payload size is `64 MiB` (`maxWALRecord`).

- **Append safety:** `WAL.Append` records the file size before writing, seeks to `EOF`, writes header and payload, and calls `file.Sync()`. If any step fails, `rollbackAppend` truncates back to the saved offset and syncs.
- **Startup replay:** `OpenClient(cfg)` calls `storage.OpenStore(cfg.DataDir)`, which replays `wal.log` from offset 0 through `applyWALRecord` (passing `nil` for `persist` so replay does not re-append to the WAL). It then seeds `Oracle` with `store.MaxTimestamp()` so restarted clients never reuse old timestamps.
- **Partial vs. corrupt records:** An `EOF` or `ErrUnexpectedEOF` mid-header or mid-payload is treated as an incomplete trailing crash write and truncated via `truncateTail()`. A complete frame whose CRC32 fails stops recovery with an error rather than silently dropping committed data.

## Differences from the Percolator paper

| Area | Google Percolator paper | This repository (`percylater`) |
| :--- | :--- | :--- |
| Underlying storage | Distributed Bigtable over GFS and Chubby. | Minimal single-process in-memory `Store` backed by a local `wal.log`. |
| Timestamp Oracle | Dedicated TSO allocating timestamp batches persisted to Chubby. | In-memory mutex counter (`oracle.Oracle`) re-seeded from `Store.MaxTimestamp()` on `OpenClient`. |
| Lock metadata and TTL | Includes Chubby-backed worker liveness / wall-clock lease to expire dead locks. | `Lock` stores only `Primary` and `StartTS`; no TTL or lease tracking yet. |
| Write column value | Encodes write type and `start_ts` in Bigtable column values. | Fixed 9-byte binary `WriteRecord` (`1B type + 8B BigEndian StartTS`). |
| Secondary lock cleanup | Background worker scans and cleans abandoned locks; writers and readers both resolve locks. | Readers lazily resolve committed/rolled-back locks in `Read()`; observer workers non-blockingly resolve locks on watched/`ack:` cells via `tryResolveCellLock()`. |
| Observers | Incremental notification triggers bound to column updates (`notify` + `ack:<observer>`). | Single-node observer registry (`observer.go`), atomic commit-time `notify:<obsID>\x00<col>` emission, transactional `ack:<obsID>\x00<col>`, worker scanner (`worker.go`), and causal-chain cycle breaking. |

## Guarantees

Verified by unit and subprocess integration tests in `internal/` and `tests/`:

- Single-row atomicity: row conditions, batch validation (non-empty columns, duplicate timestamp checks within the batch and against stored versions), WAL persistence, and in-memory mutations/deletions run under one `Row.mu` lock.
- Snapshot isolation: transactions read only `WritePut` entries committed at `<= tx.startTS`, ignore uncommitted or later-committed writes, and clone byte slices on input and output to prevent caller aliasing.
- Primary commit invariant: once `commitPrimary()` persists `WritePut`, the transaction is committed, and subsequent `rollback()` calls see `WritePut` on the primary and refuse to roll back.
- Lazy secondary completion and rollback cleanup: if a client crashes after `commitPrimary()` (before `commitSecondaries()`) or after writing a primary `WriteRollback` marker, `Read()` on a secondary cell resolves the lock from the primary's write record and persists the resolution to the WAL.
- Crash durability and monotonic timestamps: committed writes and lazily resolved secondary commits survive abrupt process exit (`os.Exit(0)` without `Close()`), and restarted `OpenClient` instances resume timestamps above `Store.MaxTimestamp()`.

## Observers & notifications (§4.4)

Applications register observers via `client.RegisterObserver(ObserverSpec{ID, Column, RowKey|RowPrefix, Handler})`.

- **Atomic source notifications:** `commitPrimary()`, `commitSecondaries()`, and `resolveLock()` emit `notify:<obsID>\x00<col>` at `commitTS` inside the exact same single-row `ApplyMutationsAndDeleteIf` operation that persists `write:<col>`. Aborted source commits never emit notifications.
- **Separate observer transactions & acks:** `worker.go` (`ProcessPendingOnce`, `RunUntilIdle`, `StartWorkers`) runs each handler in a separate Percolator transaction (`beginObserverTx`). Before committing, it prepends `ack:<obsID>\x00<col>` (storing `ProcessedUpTo = tx.StartTS()`) as the primary cell (`tx.writes[0]`). Output cells and `ack:` commit atomically; committing `ack:` atomically prunes only `notify:` versions `<= tx.StartTS()`, leaving concurrent newer source writes (`> tx.StartTS()`) pending.
- **Competing workers & coalescing:** Multiple source updates before processing coalesce to the latest `notify:` version, and competing workers racing on the same cell collide on `lock:ack:...` or `write:ack:...` via existing MVCC conflict detection—only one commits.
- **Cycle prevention:** Internal columns (`data:`, `lock:`, `write:`, `notify:`, `ack:`) reject user writes and never emit notifications. Causal observer chains (`Lock.ObserverChain` / `notificationMeta.Chain`) suppress re-notifying any observer already in the active chain, stopping direct and multi-hop cycles cleanly while permitting DAG pipelines.

## Incremental indexing demo (`internal/indexer`)

A reproducible application demonstrating incremental computation on top of Percolator observers and tombstones (`tx.Delete` / `WriteDelete`):

- **Row/column mapping:**
  - Document `id` -> row `doc:<id>` with column `doc` (JSON `{id, title, content}`, watched by `doc_indexer`) and column `indexed_terms` (sorted token list updated transactionally by the observer).
  - Inverted index `(term, docID)` -> row `idx:<namespace>:<term>`, column `<docID>`, value `"1"`. New postings use `tx.Set`; obsolete postings are deleted via `tx.Delete` tombstones. Incremental state uses namespace `inc`; full rebuild baseline uses `rebuild` in an isolated directory.
- **CLI subcommands (`cmd/percolator`):**

```bash
# 1. Seed 100,000 deterministic documents and initial inverted index
go run ./cmd/percolator seed -data-dir ./index-data -docs 100000 -seed 42 -clean

# 2. Modify 100 documents and run observers incrementally (updates only affected postings)
go run ./cmd/percolator update -data-dir ./index-data -updates 100 -seed 42

# 3. Run isolated full-rebuild baseline on the current corpus
go run ./cmd/percolator rebuild -data-dir ./index-data -rebuild-dir ./index-data-rebuild

# 4. Independently recompute expected index and fail non-zero on any mismatch
go run ./cmd/percolator verify -data-dir ./index-data
```

Measured run on Linux (`amd64`, Go `1.27.1`, 12th Gen Intel Core i7-1255U, `-wal-sync=false` with explicit final `fsync`; `seed=42`, `docs=100000`, `updates=100`):

| Step | Work performed | Duration | Verification |
| :--- | :--- | :--- | :--- |
| `seed` | 100,000 docs, 2,001 terms, 1,094,156 postings | 12.58s | — |
| `update` | 100 changed docs, 100 observer executions, +1,079 / -1,073 postings | 607.94ms | — |
| `rebuild` | 100,000 docs read, 2,002 terms, 1,094,162 postings written | 10.61s | — |
| `verify` | 100,000 docs checked independently | — | PASS (0 missing, 0 extra) |

With `-wal-sync=true` (calling `file.Sync()` on every WAL append at ~7.9ms per `fsync`), per-operation latencies scale directly with disk sync count; `seed`, `update`, and `rebuild` all support `-wal-sync` so comparisons can run under identical WAL durability settings.

## Limitations

- `internal/percolator/recovery.go` is still a stub (`config.CleanupInterval` is unused), and `Lock` carries no lease timestamp or TTL. A crash after `prewrite()` and before `commitPrimary()` leaves unresolved locks blocking reads and writes until cleaned up externally.
- `prewrite()` rejects any existing lock instead of calling `resolveLock()` on stale locks left behind by already-committed transactions.
- `Commit()` is not idempotent across retries: calling it again after a partial `commitSecondaries()` failure will fail `prewrite()` on already-committed or locked cells.
- `Store.Put`, `Store.ApplyMutations`, `Store.ApplyMutationsIf`, and `Store.ApplyMutationsAndDeleteIf` call `s.getRow()` before `Row` validates empty columns or conflicting timestamps, leaving an empty `*Row` in `Store.rows` if validation fails.
- The bank transfer integration test (`tests/bank_test.go`), WAL compaction/checkpointing, and multi-node RPC/sharding are not implemented.

## Benchmarks

Sequential throughput and average commit latency can be measured with `cmd/bench`:

```bash
go run ./cmd/bench -n 1000 -data-dir ./bench-data
```

Measured run on Linux (`amd64`, Go `1.27.1`, 12th Gen Intel Core i7-1255U, 12 CPUs) using an isolated temporary directory:

| Workload | Transactions | Total time | Throughput | Avg commit latency |
| :--- | :--- | :--- | :--- | :--- |
| Sequential single-key (`-n 1000`) | 1000 | 15.86s | 63.04 tx/sec | 15.85ms |

Each single-key `tx.Commit()` performs two synchronous WAL appends and `fsync` barriers (`prewrite()` followed by `commitPrimary()`), putting average commit latency at ~2x disk sync time (~7.9ms per `fsync`).

### Concurrent throughput

`cmd/bench/main.go` currently measures sequential single-writer transactions only, so concurrent throughput numbers are not benchmarked yet. Architecturally, concurrent writers on disjoint rows can check and mutate memory in parallel under per-row `Row.mu`, while `WAL.mu` and per-record `file.Sync()` serialize disk appends across goroutines without group commit.

## Running

Run the test suite (including race detection and subprocess crash tests):

```bash
go test ./...
go test -race -v ./...
```

Start the server process with default configuration (`./data`):

```bash
go run ./cmd/percolator
```
