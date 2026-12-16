//we cover 5 test cases:
//1. Append and replay a record.
//2. Replay multiple records in order.
//3. Detect checksum corruption.
//4. Truncate an incomplete trailing record.
// 5. Reject an oversized record.

package storage

import (
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func newTestWAL(t *testing.T) (*WAL, string) {
	t.Helper()

	path := filepath.Join(t.TempDir(), "wal.log")

	wal, err := OpenWAL(path)
	if err != nil {
		t.Fatalf("open WAL: %v", err)
	}

	t.Cleanup(func() {
		if err := wal.Close(); err != nil {
			t.Errorf("close WAL: %v", err)
		}
	})

	return wal, path
}

func TestWALAppendAndReplay(t *testing.T) {
	wal, _ := newTestWAL(t)

	expected := WALRecord{
		RowKey: "accounts",
		Mutations: []Mutation{
			{
				Column:    "balance",
				Timestamp: 100,
				Value:     []byte("500"),
			},
		},
	}

	if err := wal.Append(expected); err != nil {
		t.Fatalf("append: %v", err)
	}

	var records []WALRecord

	if err := wal.Replay(func(record WALRecord) error {
		records = append(records, record)
		return nil
	}); err != nil {
		t.Fatalf("replay: %v", err)
	}

	if len(records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(records))
	}

	if !reflect.DeepEqual(records[0], expected) {
		t.Fatalf("records differ:\nexpected: %+v\ngot: %+v", expected, records[0])
	}
}

func TestWALReplayPreservesOrder(t *testing.T) {
	wal, _ := newTestWAL(t)

	for i := uint64(1); i <= 3; i++ {
		record := WALRecord{
			RowKey: "accounts",
			Mutations: []Mutation{
				{
					Column:    "balance",
					Timestamp: i * 100,
					Value:     []byte{byte(i)},
				},
			},
		}

		if err := wal.Append(record); err != nil {
			t.Fatalf("append record %d: %v", i, err)
		}
	}

	var timestamps []uint64

	if err := wal.Replay(func(record WALRecord) error {
		timestamps = append(timestamps, record.Mutations[0].Timestamp)
		return nil
	}); err != nil {
		t.Fatalf("replay: %v", err)
	}

	expected := []uint64{100, 200, 300}

	if !reflect.DeepEqual(timestamps, expected) {
		t.Fatalf("expected %v, got %v", expected, timestamps)
	}
}

func TestWALDetectsChecksumCorruption(t *testing.T) {
	wal, path := newTestWAL(t)

	if err := wal.Append(WALRecord{
		RowKey: "accounts",
		Mutations: []Mutation{
			{Column: "balance", Timestamp: 100, Value: []byte("500")},
		},
	}); err != nil {
		t.Fatalf("append: %v", err)
	}

	// Close the WAL before modifying the file directly.
	if err := wal.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	file, err := os.OpenFile(path, os.O_RDWR, 0644)
	if err != nil {
		t.Fatalf("open WAL file: %v", err)
	}
	defer file.Close()

	// Corrupt the first payload byte.
	if _, err := file.WriteAt([]byte{0xff}, walHeaderSize); err != nil {
		t.Fatalf("corrupt payload: %v", err)
	}

	reopened, err := OpenWAL(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()

	err = reopened.Replay(func(WALRecord) error {
		return nil
	})

	if err == nil {
		t.Fatal("expected checksum mismatch")
	}
}

func TestWALTruncatesIncompleteTrailingRecord(t *testing.T) {
	wal, path := newTestWAL(t)

	if err := wal.Append(WALRecord{
		RowKey: "accounts",
		Mutations: []Mutation{
			{Column: "balance", Timestamp: 100, Value: []byte("500")},
		},
	}); err != nil {
		t.Fatalf("append: %v", err)
	}

	if err := wal.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		t.Fatalf("open WAL file: %v", err)
	}

	// Add a header declaring 100 bytes, but only write 5 bytes.
	header := make([]byte, walHeaderSize)
	binary.BigEndian.PutUint32(header[:4], 100)
	binary.BigEndian.PutUint32(header[4:], crc32.ChecksumIEEE([]byte("incomplete")))

	if _, err := file.Write(header); err != nil {
		t.Fatalf("write incomplete header: %v", err)
	}
	if _, err := file.Write([]byte("short")); err != nil {
		t.Fatalf("write incomplete payload: %v", err)
	}
	file.Close()

	reopened, err := OpenWAL(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()

	var count int

	if err := reopened.Replay(func(WALRecord) error {
		count++
		return nil
	}); err != nil {
		t.Fatalf("replay: %v", err)
	}

	if count != 1 {
		t.Fatalf("expected 1 valid record, got %d", count)
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat WAL: %v", err)
	}

	// The incomplete trailing record should have been removed.
	if info.Size() != int64(walHeaderSize)+int64(len(mustMarshal(t, WALRecord{
		RowKey: "accounts",
		Mutations: []Mutation{
			{Column: "balance", Timestamp: 100, Value: []byte("500")},
		},
	}))) {
		t.Fatal("expected incomplete trailing record to be truncated")
	}
}

func TestWALRejectsOversizedRecord(t *testing.T) {
	wal, _ := newTestWAL(t)

	record := WALRecord{
		RowKey: "accounts",
		Mutations: []Mutation{
			{
				Column:    "large",
				Timestamp: 100,
				Value:     make([]byte, maxWALRecord),
			},
		},
	}

	if err := wal.Append(record); err == nil {
		t.Fatal("expected oversized record to be rejected")
	}
}

func mustMarshal(t *testing.T, v any) []byte {
	t.Helper()

	data, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal %T: %v", v, err)
	}

	return data
}
