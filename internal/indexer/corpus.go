package indexer

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"unicode"
)

const (
	DocRowPrefix         = "doc:"
	DocColumn            = "doc"
	IndexedTermsColumn   = "indexed_terms"
	IncrementalNamespace = "inc"
	RebuildNamespace     = "rebuild"
	IndexerObserverID    = "doc_indexer"
)

// Document represents a corpus document with stable ID, title, and content.
type Document struct {
	ID      string `json:"id"`
	Title   string `json:"title"`
	Content string `json:"content"`
}

func DocRowKey(docID string) string {
	return DocRowPrefix + docID
}

func DocIDFromRowKey(rowKey string) (string, bool) {
	if !strings.HasPrefix(rowKey, DocRowPrefix) {
		return "", false
	}
	return rowKey[len(DocRowPrefix):], true
}

func IndexRowPrefix(namespace string) string {
	return "idx:" + namespace + ":"
}

func IndexRowKey(namespace, term string) string {
	return IndexRowPrefix(namespace) + term
}

func TermFromIndexRowKey(namespace, rowKey string) (string, bool) {
	prefix := IndexRowPrefix(namespace)
	if !strings.HasPrefix(rowKey, prefix) {
		return "", false
	}
	return rowKey[len(prefix):], true
}

func FormatDocID(index int) string {
	return fmt.Sprintf("%06d", index)
}

// Tokenize normalizes text to lowercase, splits on non-alphanumeric characters,
// and returns sorted unique tokens deterministically.
func Tokenize(text string) []string {
	if text == "" {
		return nil
	}

	seen := make(map[string]struct{})
	var cur strings.Builder

	flush := func() {
		if cur.Len() > 0 {
			seen[cur.String()] = struct{}{}
			cur.Reset()
		}
	}

	for _, r := range strings.ToLower(text) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			cur.WriteRune(r)
		} else {
			flush()
		}
	}
	flush()

	if len(seen) == 0 {
		return nil
	}

	tokens := make([]string, 0, len(seen))
	for tok := range seen {
		tokens = append(tokens, tok)
	}
	slices.Sort(tokens)
	return tokens
}

// TokenizeDocument returns sorted unique tokens across a document's title and content.
func TokenizeDocument(doc Document) []string {
	return Tokenize(doc.Title + " " + doc.Content)
}

func EncodeTerms(terms []string) []byte {
	if len(terms) == 0 {
		return nil
	}
	return []byte(strings.Join(terms, "\n"))
}

func DecodeTerms(data []byte) []string {
	if len(data) == 0 {
		return nil
	}
	parts := strings.Split(string(data), "\n")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

var baseVocabulary = []string{
	"percolator", "bigtable", "snapshot", "isolation", "timestamp", "oracle",
	"prewrite", "commit", "primary", "secondary", "rollback", "recovery",
	"observer", "notification", "ack", "worker", "scanner", "compaction",
	"transaction", "distributed", "storage", "version", "mvcc", "column",
	"row", "mutation", "tombstone", "delete", "wal", "checksum", "replay",
	"fsync", "latency", "throughput", "index", "posting", "inverted", "corpus",
	"token", "query", "shard", "tablet", "replica", "lease", "lock", "conflict",
	"retry", "backoff", "idempotent", "atomic", "durable", "consistent",
	"incremental", "rebuild", "baseline", "verify", "diff", "pipeline",
	"stream", "batch", "buffer", "cache", "queue", "scheduler", "node",
	"cluster", "network", "protocol", "consensus", "raft", "paxos", "quorum",
	"leader", "follower", "epoch", "barrier", "checkpoint", "snapshotter",
}

const vocabSize = 2000

func vocabWord(idx int) string {
	if idx < len(baseVocabulary) {
		return baseVocabulary[idx]
	}
	return fmt.Sprintf("term%04d", idx-len(baseVocabulary))
}

// GenerateDocument produces a deterministic document for (seed, docIndex, revision).
// Changing revision replaces part of the title and content while keeping stable ID.
func GenerateDocument(seed int64, docIndex, revision int) Document {
	s1 := uint64(seed) ^ uint64(docIndex+1)*0x9e3779b97f4a7c15
	s2 := uint64(revision+1)*0xbf58476d1ce4e5b9 ^ 0x94d049bb133111eb
	rng := rand.New(rand.NewPCG(s1, s2))

	titleWords := []string{
		vocabWord(rng.IntN(len(baseVocabulary))),
		vocabWord(rng.IntN(vocabSize)),
		fmt.Sprintf("rev%d", revision),
	}

	bodyWords := make([]string, 8)
	// First 2 words come from a common pool; remaining words come from the wider vocab
	// so updates reliably introduce new terms and drop obsolete terms.
	for i := 0; i < 2; i++ {
		bodyWords[i] = vocabWord(rng.IntN(len(baseVocabulary)))
	}
	for i := 2; i < len(bodyWords); i++ {
		bodyWords[i] = vocabWord(rng.IntN(vocabSize))
	}

	return Document{
		ID:      FormatDocID(docIndex),
		Title:   strings.Join(titleWords, " "),
		Content: strings.Join(bodyWords, " "),
	}
}

// SelectChangedDocIDs deterministically selects count distinct document IDs out of totalDocs.
func SelectChangedDocIDs(seed int64, totalDocs, count int) []string {
	if count <= 0 || totalDocs <= 0 {
		return nil
	}
	if count > totalDocs {
		count = totalDocs
	}

	rng := rand.New(rand.NewPCG(uint64(seed)^0x517cc1b727220a95, uint64(totalDocs)*0x2545f4914f6cdd1d))
	perm := rng.Perm(totalDocs)[:count]
	slices.Sort(perm)

	ids := make([]string, len(perm))
	for i, idx := range perm {
		ids[i] = FormatDocID(idx)
	}
	return ids
}
