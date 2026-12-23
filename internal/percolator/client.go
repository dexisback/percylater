// the client is the entry point through which the application code talks w percolator
// we dont neccesarily implement transaction or notification or something logic in here itself, those have their own specific files
package percolator

import (
	"context"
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

	notifyWake chan struct{}

	workerMu   sync.Mutex
	workerStop context.CancelFunc
	workerWG   sync.WaitGroup
}

func NewClient(store *storage.Store, oracle *oracle.Oracle, configs ...config.Config) *Client {
	cfg := config.DefaultConfig()
	if len(configs) > 0 {
		cfg = configs[0]
	}

	return &Client{
		store:      store,
		oracle:     oracle,
		config:     cfg,
		observers:  make(map[string]ObserverSpec),
		notifyWake: make(chan struct{}, 1),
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
		store.SetWALSync(!cfg.DisableWALSync)
	}

	ts := store.MaxTimestamp()
	oracle := oracle.New(ts)

	return NewClient(store, oracle, cfg), nil
}

func (c *Client) Close() error {
	c.stopWorkers()
	return c.store.Close()
}

func (c *Client) SyncWAL() error {
	return c.store.SyncWAL()
}

func (c *Client) ScanRowPrefix(rowPrefix, colPrefix string) []storage.CellVersion {
	return c.store.ScanRowPrefix(rowPrefix, colPrefix)
}

func (c *Client) signalWorkers() {
	if c.notifyWake == nil {
		return
	}
	select {
	case c.notifyWake <- struct{}{}:
	default:
	}
}
