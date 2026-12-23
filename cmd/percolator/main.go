package main

import (
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/dexisback/percylater/internal/config"
	"github.com/dexisback/percylater/internal/percolator"
)

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 || args[0] == "serve" {
		return runServer()
	}

	switch args[0] {
	case "seed":
		return runSeed(args[1:], stdout, stderr)
	case "update":
		return runUpdate(args[1:], stdout, stderr)
	case "rebuild":
		return runRebuild(args[1:], stdout, stderr)
	case "verify":
		return runVerify(args[1:], stdout, stderr)
	case "-h", "--help", "help":
		printUsage(stdout)
		return nil
	default:
		printUsage(stderr)
		return fmt.Errorf("unknown subcommand %q", args[0])
	}
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, "Usage:")
	fmt.Fprintln(w, "  percolator [serve]            Start Percolator node")
	fmt.Fprintln(w, "  percolator seed    [flags]    Seed deterministic corpus and initial index")
	fmt.Fprintln(w, "  percolator update  [flags]    Modify subset of docs and run incremental observers")
	fmt.Fprintln(w, "  percolator rebuild [flags]    Full non-observer rebuild baseline from corpus")
	fmt.Fprintln(w, "  percolator verify  [flags]    Verify incremental index against independent rebuild")
}

func runServer() error {
	cfg := config.DefaultConfig()

	client, err := percolator.OpenClient(cfg)
	if err != nil {
		return fmt.Errorf("failed to open Percolator: %w", err)
	}

	log.Println("Percolator started")

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	<-signals

	log.Println("Shutting down Percolator")

	if err := client.Close(); err != nil {
		log.Printf("failed to close Percolator: %v", err)
	}
	return nil
}
