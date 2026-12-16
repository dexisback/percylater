// the client is the entry point through which the application code talks w percolator
// we dont neccesarily implement transaction or notification or something logic in here itself, those have their own specific files
package percolator

import (
	"github.com/dexisback/percylater/internal/oracle"
	"github.com/dexisback/percylater/internal/storage"
)

type Client struct {
	store  *storage.Store
	oracle *oracle.Oracle
}

func NewClient(store *storage.Store, oracle *oracle.Oracle) *Client {
	return &Client{
		store:  store,
		oracle: oracle,
	}
}
