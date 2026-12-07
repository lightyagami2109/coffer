package placement

import (
	"fmt"
	"slices"
	"testing"
)

func TestRankIsStable(t *testing.T) {
	nodes := []string{"a", "b", "c"}
	first := Rank(nodes, "chunk-1")
	for range 10 {
		if got := Rank(nodes, "chunk-1"); !slices.Equal(got, first) {
			t.Fatalf("rank changed between calls: %v vs %v", got, first)
		}
	}
	// The input order of nodes must not matter.
	if got := Rank([]string{"c", "a", "b"}, "chunk-1"); !slices.Equal(got, first) {
		t.Errorf("rank depends on input order: %v vs %v", got, first)
	}
}

func TestRemovingANodeOnlyMovesItsChunks(t *testing.T) {
	all := []string{"n1", "n2", "n3", "n4", "n5"}
	without := []string{"n1", "n2", "n4", "n5"} // n3 removed
	for i := range 1000 {
		key := fmt.Sprint("chunk-", i)
		before := slices.DeleteFunc(Rank(all, key), func(n string) bool { return n == "n3" })
		after := Rank(without, key)
		if !slices.Equal(before, after) {
			t.Fatalf("%s: removing n3 reordered the other nodes: %v vs %v", key, before, after)
		}
	}
}

func TestSpread(t *testing.T) {
	nodes := []string{"n1", "n2", "n3", "n4"}
	first := map[string]int{}
	for i := range 4000 {
		first[Rank(nodes, fmt.Sprint("k", i))[0]]++
	}
	for _, n := range nodes {
		if first[n] < 800 || first[n] > 1200 { // expected about 1000 each
			t.Errorf("node %s is first for %d of 4000 keys; spread is uneven: %v", n, first[n], first)
		}
	}
}
