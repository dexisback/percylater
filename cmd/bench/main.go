package main

//basic benchmark that executes N transactions, each writing one unique key, and reports throughout and avg commit latency

import (
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/dexisback/percylater/internal/config"
	"github.com/dexisback/percylater/internal/percolator"
)

func main() {
	iterations := flag.Int("n", 1000, "number of transactions")
	dataDir := flag.String("data-dir", "./bench-data", "benchmark storage directory")
	flag.Parse()

	cfg := config.DefaultConfig()
	cfg.DataDir = *dataDir

	client, err := percolator.OpenClient(cfg)
	if err != nil {
		log.Fatalf("failed to open Percolator: %v", err)
	}
	defer client.Close()

	var totalLatency time.Duration

	start := time.Now()

	for i := 0; i < *iterations; i++ {
		tx := client.Begin()

		rowKey := fmt.Sprintf("bench:%d", i)
		tx.Set(rowKey, "value", []byte("benchmark-data"))

		commitStart := time.Now()
		if err := tx.Commit(); err != nil {
			log.Fatalf("transaction %d failed: %v", i, err)
		}
		totalLatency += time.Since(commitStart)
	}

	elapsed := time.Since(start)

	fmt.Printf("Transactions:       %d\n", *iterations)
	fmt.Printf("Total time:         %s\n", elapsed)
	fmt.Printf("Throughput:         %.2f tx/sec\n",
		float64(*iterations)/elapsed.Seconds())
	fmt.Printf("Average commit:     %s\n",
		totalLatency/time.Duration(*iterations))
}
