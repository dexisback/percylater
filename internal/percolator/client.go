// the client is the entry point through which the application code talks w percolator
// we dont neccesarily implement transaction or notification or something logic in here itself, those have their own specific files
package percolator

import (
	"github.com/dexisback/percylater/internal/config"
	"github.com/dexisback/percylater/internal/oracle"
	"github.com/dexisback/percylater/internal/storage"
)

type Client struct {
	store  *storage.Store
	oracle *oracle.Oracle
	config config.Config
}

func NewClient(store *storage.Store, oracle *oracle.Oracle, configs ...config.Config) *Client {
	cfg := config.DefaultConfig()
	if len(configs) > 0 {
		cfg = configs[0]
	}

	return &Client{
		store:  store,
		oracle: oracle,
		config: cfg,
	}
}
