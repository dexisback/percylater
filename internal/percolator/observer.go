package percolator

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/dexisback/percylater/internal/storage"
)

const (
	notifyPrefix = "notify:"
	ackPrefix    = "ack:"
)

// Notification describes a committed source change delivered to an observer handler.
type Notification struct {
	ObserverID string
	RowKey     string
	Column     string
	CommitTS   uint64
}

// ObserverFunc executes inside a separate Percolator transaction in response to
// a committed change on a watched cell. Returning an error aborts the observer
// transaction without advancing its acknowledgment.
type ObserverFunc func(tx *Transaction, note Notification) error

// ObserverSpec defines an observer's identity, watched cell/column filter, and handler.
type ObserverSpec struct {
	ID        string
	Column    string
	RowKey    string
	RowPrefix string
	Handler   ObserverFunc
}

type notificationMeta struct {
	Chain []string `json:"chain,omitempty"`
}

func (m notificationMeta) encode() ([]byte, error) {
	data, err := json.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("encode notification metadata: %w", err)
	}
	return data, nil
}

func decodeNotificationMeta(value []byte) (notificationMeta, error) {
	if len(value) == 0 {
		return notificationMeta{}, nil
	}
	var meta notificationMeta
	if err := json.Unmarshal(value, &meta); err != nil {
		return notificationMeta{}, fmt.Errorf("decode notification metadata: %w", err)
	}
	return meta, nil
}

type ackState struct {
	ProcessedUpTo uint64 `json:"processed_up_to"`
}

func (a ackState) encode() ([]byte, error) {
	data, err := json.Marshal(a)
	if err != nil {
		return nil, fmt.Errorf("encode ack state: %w", err)
	}
	return data, nil
}

func decodeAckState(value []byte) (ackState, error) {
	var state ackState
	if err := json.Unmarshal(value, &state); err != nil {
		return ackState{}, fmt.Errorf("decode ack state: %w", err)
	}
	return state, nil
}

func notifyColumn(observerID, column string) string {
	return notifyPrefix + observerID + "\x00" + column
}

func parseNotifyColumn(physColumn string) (observerID, column string, ok bool) {
	return parseTaggedColumn(physColumn, notifyPrefix)
}

func ackColumn(observerID, column string) string {
	return ackPrefix + observerID + "\x00" + column
}

func parseAckColumn(physColumn string) (observerID, column string, ok bool) {
	return parseTaggedColumn(physColumn, ackPrefix)
}

func parseTaggedColumn(physColumn, prefix string) (observerID, column string, ok bool) {
	if !strings.HasPrefix(physColumn, prefix) {
		return "", "", false
	}
	rest := physColumn[len(prefix):]
	sep := strings.IndexByte(rest, '\x00')
	if sep <= 0 || sep+1 >= len(rest) {
		return "", "", false
	}
	return rest[:sep], rest[sep+1:], true
}

func isReservedColumn(column string) bool {
	return strings.HasPrefix(column, dataPrefix) ||
		strings.HasPrefix(column, lockPrefix) ||
		strings.HasPrefix(column, writePrefix) ||
		strings.HasPrefix(column, notifyPrefix) ||
		strings.HasPrefix(column, ackPrefix)
}

func (s ObserverSpec) matches(rowKey, column string) bool {
	if s.Column != column {
		return false
	}
	if s.RowKey != "" {
		return rowKey == s.RowKey
	}
	if s.RowPrefix != "" {
		return strings.HasPrefix(rowKey, s.RowPrefix)
	}
	return true
}

// RegisterObserver registers an observer on the client.
// Observers must have a unique non-empty ID, a non-reserved watched Column,
// at most one of RowKey or RowPrefix, and a non-nil Handler.
func (c *Client) RegisterObserver(spec ObserverSpec) error {
	if spec.ID == "" {
		return fmt.Errorf("observer ID cannot be empty")
	}
	if strings.ContainsRune(spec.ID, '\x00') {
		return fmt.Errorf("observer ID %q cannot contain null byte", spec.ID)
	}
	if spec.Column == "" {
		return fmt.Errorf("observer %q column cannot be empty", spec.ID)
	}
	if isReservedColumn(spec.Column) {
		return fmt.Errorf("observer %q cannot watch reserved column %q", spec.ID, spec.Column)
	}
	if spec.RowKey != "" && spec.RowPrefix != "" {
		return fmt.Errorf("observer %q cannot specify both RowKey and RowPrefix", spec.ID)
	}
	if spec.Handler == nil {
		return fmt.Errorf("observer %q handler cannot be nil", spec.ID)
	}

	c.obsMu.Lock()
	defer c.obsMu.Unlock()

	if c.observers == nil {
		c.observers = make(map[string]ObserverSpec)
	}
	if _, exists := c.observers[spec.ID]; exists {
		return fmt.Errorf("observer %q is already registered", spec.ID)
	}

	c.observers[spec.ID] = spec
	c.observerOrder = append(c.observerOrder, spec.ID)
	return nil
}

// UnregisterObserver removes an observer from the registry.
// Any previously committed notifications remain durable in storage.
func (c *Client) UnregisterObserver(id string) error {
	if id == "" {
		return fmt.Errorf("observer ID cannot be empty")
	}

	c.obsMu.Lock()
	defer c.obsMu.Unlock()

	if _, exists := c.observers[id]; !exists {
		return fmt.Errorf("observer %q is not registered", id)
	}

	delete(c.observers, id)
	for i, existingID := range c.observerOrder {
		if existingID == id {
			c.observerOrder = append(c.observerOrder[:i], c.observerOrder[i+1:]...)
			break
		}
	}
	return nil
}

// Observers returns registered observers in deterministic registration order.
func (c *Client) Observers() []ObserverSpec {
	c.obsMu.RLock()
	defer c.obsMu.RUnlock()

	out := make([]ObserverSpec, 0, len(c.observerOrder))
	for _, id := range c.observerOrder {
		if spec, exists := c.observers[id]; exists {
			out = append(out, spec)
		}
	}
	return out
}

func (c *Client) observerByID(id string) (ObserverSpec, bool) {
	c.obsMu.RLock()
	defer c.obsMu.RUnlock()

	spec, ok := c.observers[id]
	return spec, ok
}

func (c *Client) matchingObservers(rowKey, column string, skipChain []string) []ObserverSpec {
	c.obsMu.RLock()
	defer c.obsMu.RUnlock()

	var matched []ObserverSpec
	for _, id := range c.observerOrder {
		spec, exists := c.observers[id]
		if !exists || !spec.matches(rowKey, column) {
			continue
		}
		if slices.Contains(skipChain, id) {
			continue
		}
		matched = append(matched, spec)
	}
	return matched
}

// buildCommitMutations builds the write: record plus any durable notify: mutations
// that must be persisted atomically in the same single-row operation.
func (c *Client) buildCommitMutations(
	rowKey, column string,
	writeType WriteType,
	startTS, commitTS uint64,
	observerChain []string,
) ([]storage.Mutation, error) {
	writeValue := (WriteRecord{
		Type:    writeType,
		StartTS: startTS,
	}).Encode()

	mutations := []storage.Mutation{
		{
			Column:    writeColumn(column),
			Timestamp: commitTS,
			Value:     writeValue,
		},
	}

	if isReservedColumn(column) {
		return mutations, nil
	}

	matched := c.matchingObservers(rowKey, column, observerChain)
	if len(matched) == 0 {
		return mutations, nil
	}

	metaBytes, err := (notificationMeta{Chain: observerChain}).encode()
	if err != nil {
		return nil, err
	}

	for _, obs := range matched {
		mutations = append(mutations, storage.Mutation{
			Column:    notifyColumn(obs.ID, column),
			Timestamp: commitTS,
			Value:     metaBytes,
		})
	}

	return mutations, nil
}

// acknowledgedNotifyRefs returns version refs for pending notifications already covered
// by an observer snapshot at or before processedUpTo.
func (c *Client) acknowledgedNotifyRefs(
	observerID, rowKey, watchedColumn string,
	processedUpTo uint64,
) []storage.VersionRef {
	notifyCol := notifyColumn(observerID, watchedColumn)
	versions := c.store.Versions(rowKey, notifyCol)
	if len(versions) == 0 {
		return nil
	}

	var refs []storage.VersionRef
	for _, v := range versions {
		if v.Timestamp <= processedUpTo {
			refs = append(refs, storage.VersionRef{
				Column:    notifyCol,
				Timestamp: v.Timestamp,
			})
		}
	}
	return refs
}
