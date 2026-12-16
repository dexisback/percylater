package percolator

//startTS, commitTS, writes, client
//writes -> cells the transaction intends to modify
// client -> access to the shared storage and timestamp oracle

//a transaction can modify multiple rows and columsn, so we need our own Write type rather than directly using storage.Mutation

type Write struct {
	RowKey string
	Column string
	Value  []byte
}

type Transaction struct {
	client   *Client
	startTS  uint64
	commitTS uint64
	writes   []Write
}

func (c *Client) Begin() *Transaction {
	return &Transaction{
		client:  c,
		startTS: c.oracle.Next(),
	}
}

// prewrite.go will attempt to acquire locks and write provisional data
// commit.go will assign the commit timestamp and make the transaction committed
// cleanup.go will resolve secondary locks

//this is because a transaction has the write slice, but nothing populates it. so we build a Set() method for the same:

func (tx *Transaction) Set(rowKey, column string, value []byte) {
	tx.writes = append(tx.writes, Write{
		RowKey: rowKey,
		Column: column,
		Value:  append([]byte(nil), value...),
	})
}
