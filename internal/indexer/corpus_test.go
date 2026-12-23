package indexer

import (
	"reflect"
	"testing"
)

func TestTokenizeDeterministicAndNormalized(t *testing.T) {
	in := "Percolator, MVCC! snapshot-isolation; percolator 2010."
	got1 := Tokenize(in)
	got2 := Tokenize(in)

	want := []string{"2010", "isolation", "mvcc", "percolator", "snapshot"}
	if !reflect.DeepEqual(got1, want) {
		t.Fatalf("Tokenize = %v, want %v", got1, want)
	}
	if !reflect.DeepEqual(got1, got2) {
		t.Fatalf("Tokenize not deterministic: %v vs %v", got1, got2)
	}

	doc := Document{
		ID:      "000001",
		Title:   "Bigtable Percolator",
		Content: "Percolator transactions, WAL!",
	}
	docTokens := TokenizeDocument(doc)
	wantDoc := []string{"bigtable", "percolator", "transactions", "wal"}
	if !reflect.DeepEqual(docTokens, wantDoc) {
		t.Fatalf("TokenizeDocument = %v, want %v", docTokens, wantDoc)
	}

	decoded := DecodeTerms(EncodeTerms(docTokens))
	if !reflect.DeepEqual(decoded, wantDoc) {
		t.Fatalf("DecodeTerms(EncodeTerms) = %v, want %v", decoded, wantDoc)
	}
}

func TestGenerateDocumentAndSelectionDeterminism(t *testing.T) {
	d1 := GenerateDocument(42, 7, 0)
	d2 := GenerateDocument(42, 7, 0)
	dMut := GenerateDocument(42, 7, 1)

	if d1 != d2 {
		t.Fatalf("GenerateDocument not deterministic: %+v vs %+v", d1, d2)
	}
	if d1.Title == dMut.Title && d1.Content == dMut.Content {
		t.Fatalf("expected revision 1 to modify document content: %+v", dMut)
	}

	ids1 := SelectChangedDocIDs(42, 1000, 10)
	ids2 := SelectChangedDocIDs(42, 1000, 10)
	if !reflect.DeepEqual(ids1, ids2) || len(ids1) != 10 {
		t.Fatalf("SelectChangedDocIDs = %v vs %v", ids1, ids2)
	}
}
