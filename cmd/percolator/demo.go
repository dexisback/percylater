package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/dexisback/percylater/internal/config"
	"github.com/dexisback/percylater/internal/indexer"
	"github.com/dexisback/percylater/internal/percolator"
)

const (
	defaultDemoDir     = "./index-data"
	defaultDemoDocs    = 100000
	defaultDemoUpdates = 100
	defaultDemoSeed    = 42
)

func requireExistingWAL(dataDir string) error {
	if dataDir == "" {
		return fmt.Errorf("data directory cannot be empty")
	}
	walPath := filepath.Join(dataDir, "wal.log")
	if _, err := os.Stat(walPath); err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("no WAL found at %s; run 'seed' first", walPath)
		}
		return fmt.Errorf("stat WAL %s: %w", walPath, err)
	}
	return nil
}

func runSeed(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("seed", flag.ContinueOnError)
	fs.SetOutput(stderr)

	dataDir := fs.String("data-dir", defaultDemoDir, "persistent storage directory")
	docs := fs.Int("docs", defaultDemoDocs, "number of documents to seed")
	seed := fs.Int64("seed", defaultDemoSeed, "deterministic RNG seed")
	clean := fs.Bool("clean", false, "remove existing wal.log in data-dir before seeding")
	walSync := fs.Bool("wal-sync", false, "fsync after every WAL append (final fsync always runs)")

	if err := fs.Parse(args); err != nil {
		return err
	}

	if err := indexer.PrepareSeedDir(*dataDir, *clean); err != nil {
		return err
	}

	cfg := config.DefaultConfig()
	cfg.DataDir = *dataDir
	cfg.DisableWALSync = !*walSync

	client, err := percolator.OpenClient(cfg)
	if err != nil {
		return err
	}
	defer client.Close()

	rep, err := indexer.SeedCorpus(client, indexer.SeedOptions{
		NumDocs:   *docs,
		Seed:      *seed,
		Namespace: indexer.IncrementalNamespace,
	})
	if err != nil {
		return err
	}

	fmt.Fprintf(stdout, "Seeded corpus\n")
	fmt.Fprintf(stdout, "  Data dir:     %s\n", *dataDir)
	fmt.Fprintf(stdout, "  Seed:         %d\n", *seed)
	fmt.Fprintf(stdout, "  Documents:    %d\n", rep.Documents)
	fmt.Fprintf(stdout, "  Unique terms: %d\n", rep.UniqueTerms)
	fmt.Fprintf(stdout, "  Postings:     %d\n", rep.Postings)
	fmt.Fprintf(stdout, "  WAL sync/op:  %v (final fsync: true)\n", *walSync)
	fmt.Fprintf(stdout, "  Duration:     %s\n", rep.Duration)
	return nil
}

func runUpdate(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("update", flag.ContinueOnError)
	fs.SetOutput(stderr)

	dataDir := fs.String("data-dir", defaultDemoDir, "persistent storage directory")
	updates := fs.Int("updates", defaultDemoUpdates, "number of documents to update")
	seed := fs.Int64("seed", defaultDemoSeed, "deterministic RNG seed")
	revision := fs.Int("revision", 1, "mutation revision round (>= 1)")
	workers := fs.Int("workers", 2, "observer worker concurrency")
	walSync := fs.Bool("wal-sync", false, "fsync after every WAL append (final fsync always runs)")

	if err := fs.Parse(args); err != nil {
		return err
	}

	if err := requireExistingWAL(*dataDir); err != nil {
		return err
	}

	cfg := config.DefaultConfig()
	cfg.DataDir = *dataDir
	cfg.ObserverWorkers = *workers
	cfg.DisableWALSync = !*walSync

	client, err := percolator.OpenClient(cfg)
	if err != nil {
		return err
	}
	defer client.Close()

	rep, err := indexer.UpdateCorpus(context.Background(), client, indexer.UpdateOptions{
		Seed:        *seed,
		UpdateCount: *updates,
		Revision:    *revision,
		Namespace:   indexer.IncrementalNamespace,
	})
	if err != nil {
		return err
	}

	fmt.Fprintf(stdout, "Incremental update complete\n")
	fmt.Fprintf(stdout, "  Data dir:            %s\n", *dataDir)
	fmt.Fprintf(stdout, "  Total documents:     %d\n", rep.TotalDocuments)
	fmt.Fprintf(stdout, "  Changed documents:   %d\n", rep.ChangedDocuments)
	fmt.Fprintf(stdout, "  Observer executions: %d\n", rep.ObserverExecutions)
	fmt.Fprintf(stdout, "  Handler attempts:    %d\n", rep.HandlerAttempts)
	fmt.Fprintf(stdout, "  Conflicts retried:   %d\n", rep.Conflicts)
	fmt.Fprintf(stdout, "  Unique terms:        %d -> %d\n", rep.UniqueTermsBefore, rep.UniqueTermsAfter)
	fmt.Fprintf(stdout, "  Postings:            %d -> %d\n", rep.PostingsBefore, rep.PostingsAfter)
	fmt.Fprintf(stdout, "  Postings added:      %d\n", rep.PostingsAdded)
	fmt.Fprintf(stdout, "  Postings removed:    %d\n", rep.PostingsRemoved)
	fmt.Fprintf(stdout, "  WAL sync/op:         %v (final fsync: true)\n", *walSync)
	fmt.Fprintf(stdout, "  Incremental duration:%s\n", rep.Duration)
	return nil
}

func runRebuild(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("rebuild", flag.ContinueOnError)
	fs.SetOutput(stderr)

	dataDir := fs.String("data-dir", defaultDemoDir, "persistent source storage directory")
	rebuildDir := fs.String("rebuild-dir", "", "clean directory for baseline rebuild (defaults to <data-dir>-rebuild)")
	walSync := fs.Bool("wal-sync", false, "fsync after every WAL append (final fsync always runs)")

	if err := fs.Parse(args); err != nil {
		return err
	}

	if err := requireExistingWAL(*dataDir); err != nil {
		return err
	}

	targetDir := *rebuildDir
	if targetDir == "" {
		targetDir = filepath.Clean(*dataDir) + "-rebuild"
	}
	if filepath.Clean(targetDir) == filepath.Clean(*dataDir) {
		return fmt.Errorf("rebuild-dir must differ from data-dir")
	}

	if err := indexer.PrepareSeedDir(targetDir, true); err != nil {
		return err
	}

	srcCfg := config.DefaultConfig()
	srcCfg.DataDir = *dataDir
	sourceClient, err := percolator.OpenClient(srcCfg)
	if err != nil {
		return err
	}
	defer sourceClient.Close()

	dstCfg := config.DefaultConfig()
	dstCfg.DataDir = targetDir
	dstCfg.DisableWALSync = !*walSync
	targetClient, err := percolator.OpenClient(dstCfg)
	if err != nil {
		return err
	}
	defer targetClient.Close()

	rep, err := indexer.FullRebuild(sourceClient, targetClient, indexer.RebuildNamespace)
	if err != nil {
		return err
	}

	fmt.Fprintf(stdout, "Full rebuild baseline complete\n")
	fmt.Fprintf(stdout, "  Source dir:       %s\n", *dataDir)
	fmt.Fprintf(stdout, "  Rebuild dir:      %s\n", targetDir)
	fmt.Fprintf(stdout, "  Documents read:   %d\n", rep.DocumentsRead)
	fmt.Fprintf(stdout, "  Unique terms:     %d\n", rep.UniqueTerms)
	fmt.Fprintf(stdout, "  Postings written: %d\n", rep.PostingsWritten)
	fmt.Fprintf(stdout, "  WAL sync/op:      %v (final fsync: true)\n", *walSync)
	fmt.Fprintf(stdout, "  Rebuild duration: %s\n", rep.Duration)
	return nil
}

func runVerify(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("verify", flag.ContinueOnError)
	fs.SetOutput(stderr)

	dataDir := fs.String("data-dir", defaultDemoDir, "persistent storage directory")
	if err := fs.Parse(args); err != nil {
		return err
	}

	if err := requireExistingWAL(*dataDir); err != nil {
		return err
	}

	cfg := config.DefaultConfig()
	cfg.DataDir = *dataDir
	client, err := percolator.OpenClient(cfg)
	if err != nil {
		return err
	}
	defer client.Close()

	rep, err := indexer.VerifyIndex(client, indexer.IncrementalNamespace)
	if err != nil {
		return err
	}

	status := "PASS"
	if !rep.OK {
		status = "FAIL"
	}

	fmt.Fprintf(stdout, "Index verification: %s\n", status)
	fmt.Fprintf(stdout, "  Documents:         %d\n", rep.Documents)
	fmt.Fprintf(stdout, "  Expected terms:    %d\n", rep.ExpectedTerms)
	fmt.Fprintf(stdout, "  Actual terms:      %d\n", rep.ActualTerms)
	fmt.Fprintf(stdout, "  Expected postings: %d\n", rep.ExpectedPostings)
	fmt.Fprintf(stdout, "  Actual postings:   %d\n", rep.ActualPostings)
	fmt.Fprintf(stdout, "  Missing postings:  %d\n", rep.MissingPostings)
	fmt.Fprintf(stdout, "  Extra postings:    %d\n", rep.ExtraPostings)

	if !rep.OK {
		for _, sample := range rep.SampleMismatches {
			fmt.Fprintf(stderr, "  mismatch: %s\n", sample)
		}
		return fmt.Errorf("index verification failed: %d missing, %d extra postings", rep.MissingPostings, rep.ExtraPostings)
	}

	return nil
}
