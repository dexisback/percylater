// the client is the entry point through which the application code talks w percolator
// we dont neccesarily implement transaction or notification or something logic in here itself, those have their own specific files
package percolator

import (
	"fmt"
	"sync"

	"github.com/dexisback/percylater/internal/config"
	"github.com/dexisback/percylater/internal/oracle"
	"github.com/dexisback/percylater/internal/storage"
)

type Client struct {
	store  *storage.Store
	oracle *oracle.Oracle
	config config.Config

	obsMu         sync.RWMutex
	observers     map[string]ObserverSpec
	observerOrder []string
}

func NewClient(store *storage.Store, oracle *oracle.Oracle, configs ...config.Config) *Client {
	cfg := config.DefaultConfig()
	if len(configs) > 0 {
		cfg = configs[0]
	}

	return &Client{
		store:     store,
		oracle:    oracle,
		config:    cfg,
		observers: make(map[string]ObserverSpec),
	}
}

func OpenClient(cfg config.Config) (*Client, error) {
	var (
		store *storage.Store
		err   error
	)

	if cfg.DataDir == "" {
		store = storage.NewStore()
	} else {
		store, err = storage.OpenStore(cfg.DataDir)
		if err != nil {
			return nil, fmt.Errorf("open storage: %w", err)
		}
	}

	ts := store.MaxTimestamp()
	oracle := oracle.New(ts)

	return NewClient(store, oracle, cfg), nil
}

func (c *Client) Close() error {
	return c.store.Close()
}
