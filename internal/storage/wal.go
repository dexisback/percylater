package storage

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

//binary-framed, append only wal
// has a 4 byte record length
// has a 4 byte crc32 checksum
// json encoded mutation record
// fsync before returning success
// replay records in order to restart
//Each record captures a row's mutations and deletions together, preserving atomic row operations.

const (
	walHeaderSize = 8
	maxWALRecord  = 64 * 1024 * 1024 //64mb

)

type WALRecord struct {
	RowKey    string
	Mutations []Mutation
	Deletions []VersionRef
}

type WAL struct {
	mu           sync.Mutex
	file         *os.File
	syncOnAppend bool
}

// openwal opens or creates the wal file:
func OpenWAL(path string) (*WAL, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return nil, fmt.Errorf("create WAL directory: %w", err)
	}

	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("open WAL: %w", err)
	}

	return &WAL{file: file, syncOnAppend: true}, nil
}

// SetSync controls whether Append calls file.Sync() on every record.
func (w *WAL) SetSync(enabled bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.syncOnAppend = enabled
}

// Sync flushes buffered WAL writes to disk.
func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return nil
	}
	return w.file.Sync()
}

// Append persists one complete row operation before returning
func (w *WAL) Append(record WALRecord) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.file == nil {
		return fmt.Errorf("append WAL: %w", os.ErrClosed)
	}

	payload, err := json.Marshal(record)
	if err != nil {
		return fmt.Errorf("encode WAL record: %w", err)
	}

	if len(payload) == 0 || len(payload) > maxWALRecord {
		return fmt.Errorf("WAL record size out of bounds: %d", len(payload))
	}

	header := make([]byte, walHeaderSize)
	binary.BigEndian.PutUint32(header[:4], uint32(len(payload)))
	binary.BigEndian.PutUint32(header[4:], crc32.ChecksumIEEE(payload))

	// remember the original file size so a failed append can be discarded.
	info, err := w.file.Stat()
	if err != nil {
		return fmt.Errorf("stat WAL: %w", err)
	}
	start := info.Size()

	if _, err := w.file.Seek(0, io.SeekEnd); err != nil {
		return fmt.Errorf("seek WAL: %w", err)
	}

	if err := writeAll(w.file, header); err != nil {
		return w.rollbackAppend(start, err)
	}

	if err := writeAll(w.file, payload); err != nil {
		return w.rollbackAppend(start, err)
	}

	if w.syncOnAppend {
		if err := w.file.Sync(); err != nil {
			return w.rollbackAppend(start, err)
		}
	}

	return nil
}

// replay visits every complete wal record in append order
// an incomplete trailing record is truncated because it may be the result of a process crash during an append
func (w *WAL) Replay(apply func(WALRecord) error) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.file == nil {
		return fmt.Errorf("replay WAL: %w", os.ErrClosed)
	}

	if apply == nil {
		return fmt.Errorf("WAL replay callback cannot be nil")
	}

	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("seek WAL for replay: %w", err)
	}

	var offset int64

	for {
		header := make([]byte, walHeaderSize)
		_, err := io.ReadFull(w.file, header)

		if err == io.EOF {
			break
		}

		if err == io.ErrUnexpectedEOF {
			return w.truncateTail(offset)
		}

		if err != nil {
			return fmt.Errorf("read WAL header: %w", err)
		}

		length := binary.BigEndian.Uint32(header[:4])
		checksum := binary.BigEndian.Uint32(header[4:])

		if length == 0 || length > maxWALRecord {
			return fmt.Errorf("invalid WAL record length %d at offset %d", length, offset)
		}

		payload := make([]byte, length)
		_, err = io.ReadFull(w.file, payload)

		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return w.truncateTail(offset)
		}

		if err != nil {
			return fmt.Errorf("read WAL payload: %w", err)
		}

		if crc32.ChecksumIEEE(payload) != checksum {
			return fmt.Errorf("WAL checksum mismatch at offset %d", offset)
		}

		var record WALRecord
		if err := json.Unmarshal(payload, &record); err != nil {
			return fmt.Errorf("decode WAL record at offset %d: %w", offset, err)
		}

		if err := apply(record); err != nil {
			return fmt.Errorf("replay WAL record at offset %d: %w", offset, err)
		}

		offset += int64(walHeaderSize) + int64(length)
	}

	_, err := w.file.Seek(0, io.SeekEnd)
	if err != nil {
		return fmt.Errorf("seek WAL after replay: %w", err)
	}

	return nil
}

func (w *WAL) truncateTail(offset int64) error {
	if err := w.file.Truncate(offset); err != nil {
		return fmt.Errorf("truncate WAL: %w", err)
	}

	if err := w.file.Sync(); err != nil {
		return fmt.Errorf("sync WAL truncation: %w", err)
	}

	if _, err := w.file.Seek(0, io.SeekEnd); err != nil {
		return fmt.Errorf("seek WAL after truncation: %w", err)
	}

	return nil
}

func (w *WAL) rollbackAppend(offset int64, cause error) error {
	if err := w.truncateTail(offset); err != nil {
		return fmt.Errorf("%w (%v)", cause, err)
	}

	return fmt.Errorf("append WAL: %w", cause)
}

func writeAll(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}

	return nil
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.file == nil {
		return nil
	}

	err := w.file.Close()
	w.file = nil
	return err
}

//TODO 🥰: a complete record with a bad checksum currently stops recovery with an error. we only truncate incomplete trailing records, we dont silentrly discard potentially valid commited data
