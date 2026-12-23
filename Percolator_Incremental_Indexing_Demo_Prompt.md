# Task 2 — Percolator Incremental Indexing Demonstration

## Objective
Build a small, reproducible application on top of the existing Percolator implementation that demonstrates incremental processing: start with a large existing document corpus and index, change a small subset, and update only the affected index entries instead of rebuilding everything.

This is an application/demo workload, not a Percolator component.

## Existing project
- Go module: `github.com/dexisback/percylater`
- Educational implementation based on Google's 2010 Percolator paper.
- Custom local Bigtable-like storage stand-in; not actual Bigtable.
- Existing foundation: MVCC, timestamp oracle, snapshot reads, prewrite, primary-first 2PC, rollback/lock resolution, WAL and recovery.
- Observer/notification subsystem is being implemented separately. This demo must use that subsystem.
- Inspect actual repository APIs and structure first; current code is the source of truth.

## Workload
1. Generate a deterministic corpus of documents.
2. Store documents and build an initial inverted index over the entire corpus.
3. Modify a small, deterministic subset of existing documents.
4. Let Percolator observers process only those changed documents.
5. Update the affected index postings transactionally.
6. Independently rebuild the expected index from the complete current corpus.
7. Compare the incremental index with the independent rebuild and report the result.
8. Compare incremental work/time with a full-rebuild baseline.

## Keep it deliberately small
This is not a production search engine. Do not implement crawling, web server/frontend, ranking, distributed search, sharding, replication, LLM search, external search services, complex query language, or unnecessary business logic.

Use a deterministic local tokenizer: lowercase and split into tokens; basic punctuation normalization is fine. No LLMs or external search infrastructure.

## Minimal data model
Use a document with stable ID, title, and content. Represent the inverted index as term -> set/list of document IDs (postings). Explain how documents and postings map onto the existing row/column model before implementation.

Document updates must both:
- Add postings for newly present terms.
- Remove obsolete postings for terms no longer present.

Do not merely append new terms: stale postings make the demo incorrect. Inspect whether the current transaction API supports deletion/tombstones. If not, propose the smallest safe extension, preserve atomicity as far as the model permits, and document limitations. Do not silently leave stale entries.

## Initial seed/index command
Provide a command that:
- Generates a reproducible dataset using a fixed seed.
- Writes documents and builds the initial inverted index.
- Reports document count, unique terms, and posting count.
- Uses an explicit data directory and clear clean/reuse behavior.
- Does not accidentally mix old WAL state with a fresh seed run.

## Incremental update command
A separate command/mode must:
- Open the already seeded persistent dataset.
- Select a deterministic subset of existing document IDs.
- Change their content/title.
- Commit source document changes through Percolator.
- Allow observers to process those changes.
- Report changed documents, observer executions, and postings added/removed.
- Never reseed or rebuild the whole index on this path.

## Full rebuild baseline
Provide a logically separate baseline that rebuilds the index from the complete current corpus without relying on observers. Use a separate clean store/index namespace if needed so the baseline cannot corrupt the incremental index. Measure elapsed time and work performed.

## Mandatory correctness verification
After incremental processing:
1. Independently compute the expected index from all current documents.
2. Compare every term and its document-ID set with the incrementally maintained index.
3. Report missing postings, extra/stale postings, and mismatches.
4. Exit non-zero if indexes differ.
5. Count actual observer executions/processed document IDs to prove unchanged documents were not reprocessed; do not infer this only from timing.

## Metrics
Make corpus size and update count configurable. Suggested defaults: 100,000 documents and 100 changed documents, but ensure smaller quick-test sizes are supported and defaults are practical on a normal laptop.

Report:
- Total documents and changed documents.
- Observer executions / documents processed incrementally.
- Unique terms and postings before/after.
- Postings added and removed.
- Incremental duration and full-rebuild duration.
- Final correctness comparison.

Do not invent speedups. Timings depend on hardware, dataset size, and WAL/fsync behavior. The key demonstration is fewer documents processed with an identical final index.

## Suggested CLI
Fit into existing `cmd/` layout. Keep the interface simple; one binary with subcommands is acceptable:
- `seed`: generate corpus and initial index.
- `update`: modify a subset and process observer work.
- `rebuild`: full rebuild baseline.
- `verify`: compare incremental index against independent expected index.

Do not create separate binaries for every command unless there is a concrete reason. Document exact commands and expected output.

## Required tests
- Tokenization is deterministic.
- Initial indexing produces expected postings for a small fixture.
- Document updates add new postings.
- Document updates remove obsolete postings.
- Repeated updates do not create duplicate postings.
- Only changed documents are processed incrementally.
- Failed observer execution can be retried without corrupting the index.
- Incremental output equals full rebuild for a deterministic fixture.
- Restart between seed and update works.

## Acceptance criteria
A user can seed a persistent corpus/index, later update a small subset without reseeding, let observers incrementally update the index, see actual work counts/timings, and verify that an independent full rebuild produces an identical index. Commands and experiment are documented.

## Instructions to the coding agent
Inspect the repository, especially observer API, transaction API, storage schema, persistence startup, and command layout. This task depends on the observer subsystem; if it is not ready, identify the expected interface and coordinate rather than inventing a parallel one. Before coding, present the data model, row/column mapping, CLI, and exact file plan. Keep the application minimal. If deletion/tombstones require an extension, explain and test the smallest safe change. Run `gofmt`, targeted tests, `go test ./...`, `go test -race ./...`, and `go vet ./...`. Report actual test and benchmark results only. Explain briefly how obsolete postings are removed, retries are safe, and the demo proves incremental rather than full-rebuild behavior.
