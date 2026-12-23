package percolator

//startTS, commitTS, writes, client
//writes -> cells the transaction intends to modify
// client -> access to the shared storage and timestamp oracle

//a transaction can modify multiple rows and columsn, so we need our own Write type rather than directly using storage.Mutation

type Write struct {
	RowKey string
	Column string
	Value  []byte
	Delete bool
}

type ackCommitTarget struct {
	ObserverID    string
	RowKey        string
	WatchedColumn string
	AckColumn     string
}

type Transaction struct {
	client        *Client
	startTS       uint64
	commitTS      uint64
	writes        []Write
	observerChain []string
	ack           *ackCommitTarget
}

func (c *Client) Begin() *Transaction {
	return &Transaction{
		client:  c,
		startTS: c.oracle.Next(),
	}
}

func (tx *Transaction) StartTS() uint64 {
	return tx.startTS
}

func (tx *Transaction) CommitTS() uint64 {
	return tx.commitTS
}

func (c *Client) beginObserverTx(observerChain []string) *Transaction {
	return &Transaction{
		client:        c,
		startTS:       c.oracle.Next(),
		observerChain: append([]string(nil), observerChain...),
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

// Delete stages a transactional tombstone for (rowKey, column).
func (tx *Transaction) Delete(rowKey, column string) {
	tx.writes = append(tx.writes, Write{
		RowKey: rowKey,
		Column: column,
		Delete: true,
	})
}

// setAck prepends the transactional acknowledgment write as tx.writes[0] (the primary cell)
// so competing observer workers immediately contend on the ack cell before touching outputs.
func (tx *Transaction) setAck(observerID, rowKey, watchedColumn string, value []byte) {
	ackCol := ackColumn(observerID, watchedColumn)
	ackWrite := Write{
		RowKey: rowKey,
		Column: ackCol,
		Value:  append([]byte(nil), value...),
	}

	tx.writes = append([]Write{ackWrite}, tx.writes...)
	tx.ack = &ackCommitTarget{
		ObserverID:    observerID,
		RowKey:        rowKey,
		WatchedColumn: watchedColumn,
		AckColumn:     ackCol,
	}
}
