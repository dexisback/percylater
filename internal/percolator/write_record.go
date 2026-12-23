package percolator

import (
	"encoding/binary"
	"fmt"
)

type WriteType byte

const (
	WritePut WriteType = iota + 1
	WriteRollback
	WriteDelete
)

type WriteRecord struct {
	Type    WriteType
	StartTS uint64
}

// basically earlier we used to construct manually writeValue :=make([]byte, 8) and then binary.BigEndian.PutUint64(writeValue, tx.startTS)
// but now we do writeValue := (WriteRecord{Type: WritePut, StartTS: tx.startTS}).Encode()
// with this, we can now put the write type, and also encode is now a helper instead of manually constructing it now (0th byte is type now, so total 9 bytes)
// all of this in commit.go
func (w WriteRecord) Encode() []byte {
	value := make([]byte, 9)
	value[0] = byte(w.Type)
	binary.BigEndian.PutUint64(value[1:], w.StartTS)
	return value
}

func DecodeWriteRecord(value []byte) (WriteRecord, error) {
	if len(value) != 9 {
		return WriteRecord{}, fmt.Errorf("invalid write record length: %d", len(value))
	}

	record := WriteRecord{
		Type:    WriteType(value[0]),
		StartTS: binary.BigEndian.Uint64(value[1:]),
	}

	if record.Type != WritePut && record.Type != WriteRollback && record.Type != WriteDelete {
		return WriteRecord{}, fmt.Errorf("invalid write record type: %d", record.Type)
	}

	return record, nil
}
