package gateway

import (
	"context"
	"slices"
	"sort"
	"time"

	"github.com/lightyagami2109/coffer/internal/meta"
	"github.com/lightyagami2109/coffer/internal/node"
)

// RepairReport says what one repair round found and fixed.
type RepairReport struct {
	At                   time.Time `json:"at"`
	Trigger              string    `json:"trigger"` // "scheduled" or "manual"
	NodesDown            []string  `json:"nodes_down,omitempty"`
	ChunksChecked        int       `json:"chunks_checked"`
	CopiesMissing        int       `json:"copies_missing"` // the notebook listed a copy the node no longer has
	CopiesFound          int       `json:"copies_found"`   // a node had a copy the notebook did not list
	CopiesMade           int       `json:"copies_made"`    // new copies written to restore replication
	StillUnderReplicated int       `json:"still_under_replicated"`
	Unavailable          []string  `json:"unavailable,omitempty"` // copies exist only on nodes that are down
	Lost                 []string  `json:"lost,omitempty"`        // no copy anywhere
	GarbageDeleted       int       `json:"garbage_deleted"`       // copies of chunks nothing uses
	GCSkipped            bool      `json:"gc_skipped,omitempty"`  // uploads were running; GC waits for next round
	Took                 string    `json:"took"`
}

// Changed reports whether the round found anything worth logging.
func (r RepairReport) Changed() bool {
	return len(r.NodesDown) > 0 || r.CopiesMissing > 0 || r.CopiesFound > 0 || r.CopiesMade > 0 ||
		r.StillUnderReplicated > 0 || len(r.Unavailable) > 0 || len(r.Lost) > 0 || r.GarbageDeleted > 0
}

// Repair runs a scheduled repair round. See repair.
func (g *Gateway) Repair(ctx context.Context) (RepairReport, error) {
	return g.repair(ctx, "scheduled")
}

// RepairNow runs a repair round someone asked for.
func (g *Gateway) RepairNow(ctx context.Context) (RepairReport, error) {
	return g.repair(ctx, "manual")
}

// Repairs returns recent repair rounds that changed or found something,
// plus manual ones, newest first.
func (g *Gateway) Repairs() []RepairReport {
	g.histMu.Lock()
	defer g.histMu.Unlock()
	out := make([]RepairReport, len(g.history))
	for i, r := range g.history {
		out[len(out)-1-i] = r
	}
	return out
}

func (g *Gateway) remember(rep RepairReport) {
	if !rep.Changed() && rep.Trigger != "manual" {
		return // quiet rounds would push the interesting ones out
	}
	g.histMu.Lock()
	defer g.histMu.Unlock()
	g.history = append(g.history, rep)
	if len(g.history) > historySize {
		g.history = g.history[len(g.history)-historySize:]
	}
}

// repair compares the notebook with what the nodes really hold, then:
//
//  1. deletes garbage: chunk copies no object or upload needs anymore,
//  2. fixes the notebook where it disagrees with the nodes,
//  3. copies chunks that have too few healthy copies onto other nodes.
//
// A node's own scrubber deletes copies that rot on disk, and the next
// repair round puts healthy copies back. Together they self-heal.
func (g *Gateway) repair(ctx context.Context, trigger string) (RepairReport, error) {
	g.repairMu.Lock()
	defer g.repairMu.Unlock()
	start := time.Now()
	rep := RepairReport{At: start.UTC(), Trigger: trigger}

	// What must exist, according to the notebook. Taken before asking the
	// nodes, so every chunk here was fully stored before the lists below.
	refs := g.meta.Referenced()

	// Ask every node what it holds.
	held := map[string]map[string]node.ChunkInfo{}
	down := map[string]bool{}
	up := map[string]bool{}
	for _, n := range g.nodes {
		lctx, cancel := context.WithTimeout(ctx, time.Minute)
		list, err := g.clients[n].List(lctx)
		cancel()
		up[n] = err == nil
		if err != nil {
			if ctx.Err() != nil {
				return rep, ctx.Err()
			}
			down[n] = true
			rep.NodesDown = append(rep.NodesDown, n)
			continue
		}
		held[n] = list
	}
	g.setHealth(up)

	// 1. Garbage collection. It needs the write lock, which waits for no
	// upload; if any upload is running, skip GC this round.
	if g.gcMu.TryLock() {
		rep.GarbageDeleted = g.collectGarbage(ctx, held)
		g.gcMu.Unlock()
		// Objects deleted since refs was taken are garbage now, not
		// something to repair.
		still := g.meta.Referenced()
		for h := range refs {
			if _, ok := still[h]; !ok {
				delete(refs, h)
			}
		}
	} else {
		rep.GCSkipped = true
	}

	// 2 and 3, chunk by chunk, in a stable order.
	hashes := make([]string, 0, len(refs))
	for h := range refs {
		hashes = append(hashes, h)
	}
	sort.Strings(hashes)
	for _, h := range hashes {
		if ctx.Err() != nil {
			return rep, ctx.Err()
		}
		rep.ChunksChecked++
		listed := g.meta.Locations(h)

		var live []string // nodes that are up and really hold the chunk
		for _, n := range g.nodes {
			if _, ok := held[n][h]; ok {
				live = append(live, n)
				if !slices.Contains(listed, n) {
					g.meta.AddLocations(h, []string{n})
					rep.CopiesFound++
				}
			} else if !down[n] && slices.Contains(listed, n) {
				g.meta.RemoveLocation(h, n)
				rep.CopiesMissing++
			}
		}

		if len(live) >= g.cfg.Replicas {
			continue
		}
		if len(live) == 0 {
			onDownNode := false
			for _, n := range listed {
				onDownNode = onDownNode || down[n]
			}
			if onDownNode {
				rep.Unavailable = append(rep.Unavailable, h)
			} else {
				rep.Lost = append(rep.Lost, h)
				g.log.Printf("repair: chunk %s has no copy anywhere", shortHash(h))
			}
			continue
		}

		made, err := g.copyChunk(ctx, meta.Chunk{Hash: h, Size: refs[h]}, live, down)
		rep.CopiesMade += made
		if err != nil {
			g.log.Printf("repair: chunk %s: %v", shortHash(h), err)
		}
		if len(live)+made < g.cfg.Replicas {
			rep.StillUnderReplicated++
		}
	}

	rep.Took = time.Since(start).Round(time.Millisecond).String()
	g.remember(rep)
	return rep, nil
}

// copyChunk reads a chunk from one of the live nodes (verifying it) and
// writes it to other nodes until it has enough copies.
func (g *Gateway) copyChunk(ctx context.Context, c meta.Chunk, live []string, down map[string]bool) (int, error) {
	sp, err := g.fetchChunk(ctx, c, live)
	if err != nil {
		return 0, err
	}
	defer sp.Close()
	made, err := g.replicate(ctx, c, sp, live, down)
	if made > 0 && err != nil && len(live)+made >= g.cfg.WriteQuorum {
		err = nil // some copies were made; the rest wait for the next round
	}
	return made, err
}

// collectGarbage deletes every chunk copy that no object or unfinished
// upload references. The caller holds g.gcMu for writing, so no upload is
// in the middle of creating a reference.
func (g *Gateway) collectGarbage(ctx context.Context, held map[string]map[string]node.ChunkInfo) int {
	refs := g.meta.Referenced()
	deleted := 0
	for n, chunks := range held {
		for h := range chunks {
			if _, used := refs[h]; used {
				continue
			}
			if err := g.clients[n].Delete(ctx, h); err != nil {
				g.log.Printf("gc: delete %s from %s: %v", shortHash(h), n, err)
				continue
			}
			delete(chunks, h)
			deleted++
		}
	}
	// Forget unreferenced chunks in the notebook. Copies on nodes that are
	// down right now are deleted when those nodes come back.
	for h := range g.meta.AllLocations() {
		if _, used := refs[h]; !used {
			g.meta.ForgetChunk(h)
		}
	}
	return deleted
}
