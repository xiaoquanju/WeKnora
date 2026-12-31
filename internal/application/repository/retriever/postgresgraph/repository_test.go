package postgresgraph

import (
	"reflect"
	"testing"
)

func TestHashIDIsDeterministicAndScoped(t *testing.T) {
	a := graphNodeID(7, "kb1", "doc1", "Alice")
	b := graphNodeID(7, "kb1", "doc1", "Alice")
	if a != b {
		t.Fatalf("node ID is not deterministic: %q != %q", a, b)
	}
	if a == graphNodeID(8, "kb1", "doc1", "Alice") {
		t.Fatal("node ID must be scoped by tenant")
	}
	if a == graphNodeID(7, "kb1", "doc2", "Alice") {
		t.Fatal("node ID must be scoped by document")
	}
	if a == graphEdgeID(7, "kb1", "doc1", a, a, "KNOWS") {
		t.Fatal("edge and node IDs must not collide")
	}
}

func TestMergeUnique(t *testing.T) {
	got := mergeUnique([]string{"c1", "c2"}, []string{"c2", "", "c3"})
	want := []string{"c1", "c2", "c3"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("mergeUnique() = %v, want %v", got, want)
	}
}

func TestDecodeStrings(t *testing.T) {
	if got := decodeStrings(`["a","b"]`); !reflect.DeepEqual(got, []string{"a", "b"}) {
		t.Fatalf("decodeStrings() = %v", got)
	}
	if got := decodeStrings("not json"); got != nil {
		t.Fatalf("malformed JSON must decode to nil, got %v", got)
	}
	if got := decodeStrings(""); got != nil {
		t.Fatalf("empty JSON must decode to nil, got %v", got)
	}
}

func TestEscapeLike(t *testing.T) {
	if got := escapeLike(`a\b%c_d`); got != `a\\b\%c\_d` {
		t.Fatalf("escapeLike() = %q", got)
	}
}
