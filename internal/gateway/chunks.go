package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sync"

	"github.com/lightyagami2109/coffer/internal/chunker"
	"github.com/lightyagami2109/coffer/internal/meta"
	"github.com/lightyagami2109/coffer/internal/node"
	"github.com/lightyagami2109/coffer/internal/placement"
)

var (
	errQuorum      = errors.New("gateway: not enough nodes stored the chunk")
	errFull        = errors.New("gateway: storage nodes are full")
	errUnavailable = errors.New("gateway: no healthy copy of the chunk is reachable")
)

// spooled is a chunk parked in a temp file on the gateway's disk while it
// is copied to nodes or served to a client. Keeping chunks on disk instead
// of in memory is what keeps the gateway's RAM flat.
type spooled struct {
	f    *os.File
	hash string
	size int64
}

func spool(dir string, r io.Reader) (*spooled, error) {
	f, err := os.CreateTemp(dir, "spool-*")
	if err != nil {
		return nil, err
	}
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, h), r)
	if err != nil {
		f.Close()
		os.Remove(f.Name())
		return nil, err
	}
	return &spooled{f: f, hash: hex.EncodeToString(h.Sum(nil)), size: n}, nil
}

// section returns an independent reader over the chunk. Several goroutines
// can each read their own section of the same file at the same time.
func (s *spooled) section(off, n int64) io.Reader { return io.NewSectionReader(s.f, off, n) }

func (s *spooled) Close() {
	s.f.Close()
	os.Remove(s.f.Name())
}

// storeStream cuts r into chunks and stores every chunk on the nodes.
// It returns the chunk list, in order, and the total size.
//
// Reading the client's body is sequential, but copying chunks to nodes is
// not: while chunk 5 is being read, chunks 1-4 can still be on their way to
// the nodes (up to UploadParallelism at once). Each waits in its own temp
// file, so memory stays flat; the cost is a few chunks of temp disk.
func (g *Gateway) storeStream(ctx context.Context, r io.Reader) ([]meta.Chunk, int64, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type result struct {
		c   meta.Chunk
		err error
	}
	var results []chan result // one per chunk, in order
	slots := make(chan struct{}, g.cfg.UploadParallelism)
	var wg sync.WaitGroup

	_, splitErr := chunker.Split(r, g.cfg.ChunkSize, func(cr io.Reader) (string, int64, error) {
		sp, err := spool(g.cfg.TempDir, cr)
		if err != nil {
			return "", 0, err
		}
		select {
		case slots <- struct{}{}: // wait for a free slot
		case <-ctx.Done():
			sp.Close()
			return "", 0, ctx.Err()
		}
		ch := make(chan result, 1)
		results = append(results, ch)
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			defer sp.Close()
			c := meta.Chunk{Hash: sp.hash, Size: sp.size}
			// Content addressing pays off here: if the notebook already knows
			// this chunk, its copies exist, and only missing copies are sent.
			_, err := g.replicate(ctx, c, sp, g.meta.Locations(c.Hash), nil)
			if err != nil {
				cancel() // no point storing the rest of a failed upload
			}
			ch <- result{c, err}
		}()
		return sp.hash, sp.size, nil
	})
	wg.Wait()

	var chunks []meta.Chunk
	var total int64
	var storeErr error
	for _, ch := range results {
		res := <-ch
		if res.err != nil && storeErr == nil {
			storeErr = res.err
		}
		chunks = append(chunks, res.c)
		total += res.c.Size
	}
	if storeErr != nil {
		return nil, 0, storeErr // the real cause, not the cancellation it triggered
	}
	if splitErr != nil {
		return nil, 0, splitErr
	}
	return chunks, total, nil
}

// storeChunk stores one chunk read from r.
func (g *Gateway) storeChunk(ctx context.Context, r io.Reader) (meta.Chunk, error) {
	sp, err := spool(g.cfg.TempDir, r)
	if err != nil {
		return meta.Chunk{}, err
	}
	defer sp.Close()
	c := meta.Chunk{Hash: sp.hash, Size: sp.size}
	have := g.meta.Locations(c.Hash)
	if _, err := g.replicate(ctx, c, sp, have, nil); err != nil {
		return meta.Chunk{}, err
	}
	return c, nil
}

// replicate copies a chunk to nodes until it has g.cfg.Replicas copies,
// trying nodes in placement order and skipping nodes that fail. It returns
// how many new copies it made. Fewer than WriteQuorum copies in total is
// an error: the chunk would not be safe enough to acknowledge.
func (g *Gateway) replicate(ctx context.Context, c meta.Chunk, src *spooled, have []string, avoid map[string]bool) (int, error) {
	need := g.cfg.Replicas - len(have)
	if need <= 0 {
		return 0, nil
	}
	var candidates []string
	for _, n := range placement.Rank(g.nodes, c.Hash) {
		if !slices.Contains(have, n) && !avoid[n] {
			candidates = append(candidates, n)
		}
	}

	var stored []string
	var lastErr error
	full := false
	for need > 0 && len(candidates) > 0 {
		// Send to `need` nodes at once. Nodes that fail are replaced by the
		// next ones in placement order on the following round.
		batch := candidates[:min(need, len(candidates))]
		candidates = candidates[len(batch):]
		errs := make([]error, len(batch))
		var wg sync.WaitGroup
		for i, n := range batch {
			wg.Add(1)
			go func() {
				defer wg.Done()
				ctx, cancel := context.WithTimeout(ctx, g.cfg.ChunkTimeout)
				defer cancel()
				errs[i] = g.clients[n].Put(ctx, c.Hash, src.section(0, src.size), src.size)
			}()
		}
		wg.Wait()
		for i, err := range errs {
			if err == nil {
				stored = append(stored, batch[i])
				need--
				continue
			}
			lastErr = err
			full = full || errors.Is(err, node.ErrFull)
			g.log.Printf("chunk %s: node %s: %v", shortHash(c.Hash), batch[i], err)
		}
	}

	if len(stored) > 0 {
		// Record every copy that exists, even if the upload fails below:
		// then garbage collection knows where to clean up.
		if err := g.meta.AddLocations(c.Hash, stored); err != nil {
			return len(stored), err
		}
	}
	if total := len(have) + len(stored); total < g.cfg.WriteQuorum {
		if full {
			return len(stored), errFull
		}
		return len(stored), fmt.Errorf("%w: %d of %d needed (last error: %v)", errQuorum, total, g.cfg.WriteQuorum, lastErr)
	}
	return len(stored), nil
}

// fetchChunk copies a chunk from the first node with a healthy copy into a
// temp file, checking its hash. from limits which nodes to try; nil means
// every node the notebook lists. A copy that is missing or fails the check
// is dropped from the notebook, so repair replaces it.
func (g *Gateway) fetchChunk(ctx context.Context, c meta.Chunk, from []string) (*spooled, error) {
	if from == nil {
		from = g.meta.Locations(c.Hash)
	}
	for _, n := range placement.Rank(from, c.Hash) {
		cl := g.clients[n]
		if cl == nil {
			continue // a node that is no longer configured
		}
		sp, err := g.fetchFrom(ctx, cl, c)
		if errors.Is(err, node.ErrNotFound) {
			g.meta.RemoveLocation(c.Hash, n)
		}
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			g.log.Printf("read chunk %s from %s: %v", shortHash(c.Hash), n, err)
			continue // e.g. the node cut the connection after finding corruption
		}
		if sp.hash != c.Hash || sp.size != c.Size {
			sp.Close()
			g.log.Printf("chunk %s from %s failed its hash check; trying another copy", shortHash(c.Hash), n)
			g.meta.RemoveLocation(c.Hash, n)
			continue
		}
		return sp, nil
	}
	return nil, errUnavailable
}

// fetchFrom copies one chunk from one node into a temp file, within the
// chunk timeout.
func (g *Gateway) fetchFrom(ctx context.Context, cl *node.Client, c meta.Chunk) (*spooled, error) {
	ctx, cancel := context.WithTimeout(ctx, g.cfg.ChunkTimeout)
	defer cancel()
	rc, _, err := cl.Get(ctx, c.Hash)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	return spool(g.cfg.TempDir, rc)
}
