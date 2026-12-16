package percolator

import (
	"encoding/binary"
	"fmt"
)

type WriteType byte

const (
	WritePut WriteType = iota + 1
	WriteRollback
)

type WriteRecord struct {
	Type    WriteType
	StartTS uint64
}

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

	if record.Type != WritePut && record.Type != WriteRollback {
		return WriteRecord{}, fmt.Errorf("invalid write record type: %d", record.Type)
	}

	return record, nil
}
