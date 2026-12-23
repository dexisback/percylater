# Task 1 — Percolator Observer and Notification System

## Objective
Implement a small, single-process version of the observer/notification mechanism from Google's 2010 Percolator paper, especially §4.4. Reuse the existing transaction engine; do not redesign it.

## Existing project
- Go module: `github.com/dexisback/percylater`
- Educational implementation of Percolator from scratch.
- Custom, deliberately small Bigtable-like stand-in: rows, columns, timestamped versions, atomic single-row operations, MVCC, and local WAL durability.
- Existing foundation: timestamp oracle, MVCC/snapshot reads, transaction lifecycle, prewrite, primary-first 2PC, rollback/lock resolution, WAL/recovery, configurable lock waiting.
- We are not implementing Bigtable, GFS, tablet servers, distributed placement, replication, or Google's production infrastructure.
- Inspect the repository first. Actual code and APIs are the source of truth; do not assume every signature matches this summary.

## Required behavior
Add an observer subsystem that lets application code register observers for selected cells/columns. When watched data changes, durable pending work becomes discoverable. A worker executes the observer in a separate Percolator transaction and records its progress/acknowledgment transactionally.

Implement the core ideas:
1. Observer registration and identity.
2. Durable notifications for relevant source changes.
3. Worker/scanner that discovers pending work and invokes handlers.
4. Per-observer acknowledgment/progress for each watched cell (or a justified equivalent granularity).
5. Observer output mutations and acknowledgment commit atomically in the observer transaction.
6. Duplicate/concurrent discovery safety: competing workers must not both successfully commit processing of the same observed change. Reuse MVCC/transaction conflicts; do not invent another transaction protocol.
7. Message collapsing: multiple source updates before processing may be coalesced; the observer may process the latest visible state once.
8. Failure/retry: failed handlers or aborted observer transactions must not advance acknowledgment; work remains retryable.
9. Restart: pending work and acknowledgments survive restart using existing WAL-backed storage.

## Constraints
- Single process/node. A scanner goroutine or small worker pool is enough.
- Keep the implementation minimal and faithful to the paper's semantics.
- Reuse existing Client, Transaction, storage, timestamp oracle, and WAL.
- No message broker, external database, RPC, distributed scheduler, or third-party dependency.
- Do not run observer handlers inside the transaction that changed the watched data. They execute separately.
- Notifications provide asynchronous incremental computation, not synchronous invariants.
- Couple notification durability to the source commit so a crash cannot leave committed source data without its required notification.
- Inspect existing column naming, transaction commit flow, atomic row operations, and cleanup before designing the representation.
- Avoid broad refactors and preserve public APIs unless a necessary change is explained.
- Prevent/document observer cycles; an observer must not cause unbounded self-triggering.
- Do not build an elaborate framework.

## Work sequence
1. Read paper §4.4 and inspect repository.
2. Before coding, write a short design covering observer identity, notification/ack representation, source-commit integration, scanning, atomic observer execution, concurrency, crash/retry behavior.
3. List exact files to create/change and explain why.
4. Implement registration/types.
5. Integrate durable notification creation with the source transaction's commit protocol.
6. Implement pending-work discovery and worker execution.
7. Implement transactional acknowledgment and retries.
8. Add tests and validate the full repository.

## Required tests
- Registered observer runs after a watched cell changes.
- Aborted source transaction does not leave a committed notification.
- Multiple updates before processing can collapse into one execution seeing latest committed state.
- Observer output and acknowledgment commit atomically.
- Handler failure / aborted observer transaction does not advance acknowledgment.
- Failed work is retried.
- Restart preserves pending work and acknowledgment state.
- Two workers racing on the same work cannot both successfully commit duplicate processing.
- Unwatched cells do not trigger the observer.
- Observer writes do not create an infinite notification loop.
- Existing transaction, MVCC, WAL, rollback, and recovery tests still pass.

Use deterministic synchronization in concurrency tests; avoid timing-dependent sleeps where possible.

## Acceptance criteria
Observer registration and execution work end to end; notifications are durable and tied to source commits; acknowledgments advance only with successful observer transactions; failure, retry, duplicate discovery, and restart are tested; the implementation remains local and small; paper-faithful behavior and simplifications are documented.

## Instructions to the coding agent
Inspect first and report existing relevant files/APIs and mismatches. Present the design and exact file plan before coding. Make focused changes; do not rewrite the project. Run `gofmt`, targeted tests, `go test ./...`, `go test -race ./...`, and `go vet ./...`. Report actual results only. Briefly explain important Go/distributed-systems decisions, especially atomicity, crash windows, transaction conflicts, and retry semantics.
