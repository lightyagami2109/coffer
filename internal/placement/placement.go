// Package placement decides which storage nodes should hold a chunk.
//
// It uses rendezvous hashing (also called highest-random-weight hashing):
// every node gets a score for the chunk, computed by hashing the node's name
// together with the chunk's hash, and the highest scores win. Every gateway
// computes the same order with no coordination, and when a node is added or
// removed only the chunks that rank that node near the top move. Nothing
// else is reshuffled.
package placement

import (
	"crypto/sha256"
	"encoding/binary"
	"sort"
)

// Rank returns all nodes ordered from most to least preferred for key.
// The first n entries are where n copies of the chunk should live.
func Rank(nodes []string, key string) []string {
	type scored struct {
		node  string
		score uint64
	}
	s := make([]scored, len(nodes))
	for i, n := range nodes {
		h := sha256.Sum256([]byte(n + "\x00" + key))
		s[i] = scored{n, binary.BigEndian.Uint64(h[:8])}
	}
	sort.Slice(s, func(i, j int) bool { return s[i].score > s[j].score })

	out := make([]string, len(s))
	for i := range s {
		out[i] = s[i].node
	}
	return out
}
