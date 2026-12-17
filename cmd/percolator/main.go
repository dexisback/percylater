package main

import (
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/dexisback/percylater/internal/config"
	"github.com/dexisback/percylater/internal/percolator"
)

// loads the default config
// open the client using OpenClient()
// Recover storage and init Oracle automatically
// shut down clean using close()
func main() {
	cfg := config.DefaultConfig()

	client, err := percolator.OpenClient(cfg)
	if err != nil {
		log.Fatalf("failed to open Percolator: %v", err)
	}

	log.Println("Percolator started")

	//wait for ctrl + c or a termination signal
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	<-signals

	log.Println("Shutting down Percolator")

	if err := client.Close(); err != nil {
		log.Printf("failed to close Percolator: %v", err)
	}
}

// func main() {
// 	cfg := config.DefaultConfig()
//
// 	client, err := percolator.OpenClient(cfg)
// 	if err != nil {
// 		log.Fatalf("failed to open Percolator: %v", err)
// 	}
//
// 	log.Println("Percolator started")
//
// 	// Execute a sample transaction.
// 	tx := client.Begin()
//
// 	tx.Set("users:1", "name", []byte("Amaan"))
//
// 	if err := tx.Commit(); err != nil {
// 		log.Fatalf("transaction failed: %v", err)
// 	}
//
// 	log.Println("Transaction committed")
//
// 	// Read using a new transaction.
// 	readTx := client.Begin()
//
// 	value, exists, err := readTx.Read("users:1", "name")
// 	if err != nil {
// 		log.Fatalf("read failed: %v", err)
// 	}
//
// 	if exists {
// 		log.Printf("Read result: %s", value)
// 	}
//
// 	// Wait for shutdown signal.
// 	signals := make(chan os.Signal, 1)
// 	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
// 	<-signals
//
// 	log.Println("Shutting down")
//
// 	if err := client.Close(); err != nil {
// 		log.Printf("failed to close Percolator: %v", err)
// 	}
// }
