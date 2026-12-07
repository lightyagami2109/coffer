package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lightyagami2109/coffer/internal/meta"
	"github.com/lightyagami2109/coffer/internal/storage"
)

// Admin endpoints (not part of S3), used by the console and `coffer status`:
//
//	GET  /_coffer/status            health of the gateway and every node
//	GET  /_coffer/metrics           traffic counters (cheap; no node calls)
//	GET  /_coffer/buckets           buckets with object counts and sizes
//	GET  /_coffer/browse?bucket=…   one folder level of a bucket
//	GET  /_coffer/object?bucket=…   one object, chunk by chunk, with copies
//	GET  /_coffer/repairs           recent repair rounds
//	POST /_coffer/repair            run a repair round now
//	GET  /_coffer/console/…         the web console
func (g *Gateway) admin(w http.ResponseWriter, r *http.Request) {
	p := r.URL.Path
	switch {
	case p == "/_coffer" || p == "/_coffer/":
		http.Redirect(w, r, "/_coffer/console/", http.StatusFound)
	case strings.HasPrefix(p, "/_coffer/console/"):
		if g.cfg.Console == nil {
			http.NotFound(w, r)
			return
		}
		g.cfg.Console.ServeHTTP(w, r)
	case p == "/_coffer/console":
		http.Redirect(w, r, "/_coffer/console/", http.StatusFound)
	case r.Method == http.MethodGet && p == "/_coffer/status":
		writeJSON(w, g.Status(r.Context()))
	case r.Method == http.MethodGet && p == "/_coffer/metrics":
		writeJSON(w, g.Metrics())
	case r.Method == http.MethodGet && p == "/_coffer/buckets":
		writeJSON(w, g.meta.BucketStats())
	case r.Method == http.MethodGet && p == "/_coffer/browse":
		g.browse(w, r)
	case r.Method == http.MethodGet && p == "/_coffer/object":
		g.inspect(w, r)
	case r.Method == http.MethodGet && p == "/_coffer/repairs":
		writeJSON(w, g.Repairs())
	case r.Method == http.MethodPost && p == "/_coffer/repair":
		rep, err := g.RepairNow(r.Context())
		if err != nil {
			jsonError(w, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSON(w, rep)
	default:
		jsonError(w, http.StatusNotFound, "no such admin endpoint")
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.Encode(v)
}

func jsonError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

// ---- Status ----

// NodeStatus is one node as the gateway sees it.
type NodeStatus struct {
	URL   string `json:"url"`
	Up    bool   `json:"up"`
	Error string `json:"error,omitempty"`
	storage.Stats
}

// Status is the health of the whole system.
type Status struct {
	Nodes             []NodeStatus  `json:"nodes"`
	NodesUp           int           `json:"nodes_up"`
	Replicas          int           `json:"replicas"`
	WriteQuorum       int           `json:"write_quorum"`
	ChunkSize         int64         `json:"chunk_size"`
	RepairEvery       string        `json:"repair_every,omitempty"`
	Buckets           int           `json:"buckets"`
	Objects           int           `json:"objects"`
	LogicalBytes      int64         `json:"logical_bytes"`  // total size of all objects
	PhysicalBytes     int64         `json:"physical_bytes"` // bytes on reachable nodes, all copies
	Uploads           int           `json:"uploads_in_progress"`
	Chunks            int           `json:"chunks"`                  // distinct chunks objects need
	HealthyChunks     int           `json:"healthy_chunks"`          // every copy on a node that is up
	UnderReplicated   int           `json:"under_replicated_chunks"` // fewer copies on live nodes than wanted
	UnavailableChunks int           `json:"unavailable_chunks"`      // no copy on any live node
	UptimeSeconds     int64         `json:"uptime_seconds"`
	LastRepair        *RepairReport `json:"last_repair,omitempty"`
}

// Status asks every node (in parallel) for its usage, then counts how many
// chunks have all their copies on nodes that are up right now.
func (g *Gateway) Status(ctx context.Context) Status {
	ms := g.meta.Stats()
	st := Status{
		Replicas: g.cfg.Replicas, WriteQuorum: g.cfg.WriteQuorum, ChunkSize: g.cfg.ChunkSize,
		Buckets: ms.Buckets, Objects: ms.Objects, LogicalBytes: ms.Bytes, Uploads: ms.Uploads,
		UptimeSeconds: int64(time.Since(g.started).Seconds()),
	}
	if g.cfg.RepairEvery > 0 {
		st.RepairEvery = g.cfg.RepairEvery.String()
	}

	st.Nodes = make([]NodeStatus, len(g.nodes))
	var wg sync.WaitGroup
	for i, n := range g.nodes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			s, err := g.clients[n].Status(ctx)
			st.Nodes[i] = NodeStatus{URL: n, Up: err == nil, Stats: s}
			if err != nil {
				st.Nodes[i].Error = err.Error()
			}
		}()
	}
	wg.Wait()
	up := map[string]bool{}
	for _, n := range st.Nodes {
		up[n.URL] = n.Up
		if n.Up {
			st.NodesUp++
			st.PhysicalBytes += n.Used
		}
	}
	g.setHealth(up)

	locs := g.meta.AllLocations()
	for h := range g.meta.Referenced() {
		st.Chunks++
		live := 0
		for _, n := range locs[h] {
			if up[n] {
				live++
			}
		}
		switch {
		case live >= g.cfg.Replicas:
			st.HealthyChunks++
		case live == 0:
			st.UnavailableChunks++
		default:
			st.UnderReplicated++
		}
	}
	if reps := g.Repairs(); len(reps) > 0 {
		st.LastRepair = &reps[0]
	}
	return st
}

// The gateway remembers which nodes were up at the last status check or
// repair, so cheap views (browsing, inspecting) can show copies on dead
// nodes without calling every node again.
func (g *Gateway) setHealth(up map[string]bool) {
	g.healthMu.Lock()
	g.health = up
	g.healthMu.Unlock()
}

func (g *Gateway) nodeUp(n string) bool {
	g.healthMu.Lock()
	defer g.healthMu.Unlock()
	if g.health == nil {
		return true // nothing known yet
	}
	return g.health[n]
}

// Metrics are traffic totals since the gateway started.
type Metrics struct {
	Requests      int64     `json:"requests"`
	Errors        int64     `json:"errors"`
	BytesIn       int64     `json:"bytes_in"`
	BytesOut      int64     `json:"bytes_out"`
	UptimeSeconds float64   `json:"uptime_seconds"`
	Time          time.Time `json:"time"`
	// Recent is the speed in each of the last 60 two-second slots, oldest
	// first: the last two minutes of traffic.
	Recent      []TrafficSample `json:"recent"`
	SlotSeconds float64         `json:"slot_seconds"`
}

// Metrics returns the traffic counters.
func (g *Gateway) Metrics() Metrics {
	now := time.Now()
	return Metrics{
		Requests: g.stats.requests.Load(), Errors: g.stats.errors.Load(),
		BytesIn: g.stats.bytesIn.Load(), BytesOut: g.stats.bytesOut.Load(),
		UptimeSeconds: now.Sub(g.started).Seconds(), Time: now.UTC(),
		Recent: g.traffic.recent(now), SlotSeconds: slotLen.Seconds(),
	}
}

// ---- Browsing ----

type browseObject struct {
	Key         string    `json:"key"`
	Size        int64     `json:"size"`
	Modified    time.Time `json:"modified"`
	ETag        string    `json:"etag"`
	ContentType string    `json:"content_type"`
	Chunks      int       `json:"chunks"`
	Copies      int       `json:"copies"` // the fewest copies any of its chunks has on live nodes
}

type browseResult struct {
	Bucket    string         `json:"bucket"`
	Prefix    string         `json:"prefix"`
	Folders   []string       `json:"folders"`
	Objects   []browseObject `json:"objects"`
	Truncated bool           `json:"truncated"`
	Next      string         `json:"next,omitempty"`
	Replicas  int            `json:"replicas"`
}

// browse lists one folder level of a bucket (or, with recursive=1, every
// key under the prefix), as JSON for the console.
func (g *Gateway) browse(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	bucket, prefix := q.Get("bucket"), q.Get("prefix")
	limit, _ := strconv.Atoi(q.Get("limit"))
	if limit <= 0 || limit > 1000 {
		limit = 500
	}
	delim := "/"
	if q.Get("recursive") == "1" {
		delim = ""
	}
	objs, err := g.meta.ListObjects(bucket, prefix, q.Get("after"))
	if err != nil {
		jsonError(w, http.StatusNotFound, "no such bucket")
		return
	}
	l := rollup(objs, prefix, delim, q.Get("after"), limit)
	locs := g.meta.AllLocations()
	res := browseResult{Bucket: bucket, Prefix: prefix, Folders: l.prefixes, Truncated: l.truncated, Replicas: g.cfg.Replicas}
	if l.truncated {
		res.Next = l.last
	}
	for _, o := range l.objects {
		copies := g.cfg.Replicas
		for _, c := range o.Chunks {
			live := 0
			for _, n := range locs[c.Hash] {
				if g.nodeUp(n) {
					live++
				}
			}
			copies = min(copies, live)
		}
		res.Objects = append(res.Objects, browseObject{
			Key: o.Key, Size: o.Size, Modified: o.Modified, ETag: o.ETag,
			ContentType: o.ContentType, Chunks: len(o.Chunks), Copies: copies,
		})
	}
	if res.Folders == nil {
		res.Folders = []string{}
	}
	if res.Objects == nil {
		res.Objects = []browseObject{}
	}
	writeJSON(w, res)
}

type inspectChunk struct {
	Index  int      `json:"index"`
	Hash   string   `json:"hash"`
	Size   int64    `json:"size"`
	Copies []string `json:"copies"` // one per node, in node order: "ok", "down" or "missing"
}

type inspectResult struct {
	Bucket      string         `json:"bucket"`
	Key         string         `json:"key"`
	Size        int64          `json:"size"`
	ETag        string         `json:"etag"`
	ContentType string         `json:"content_type"`
	Modified    time.Time      `json:"modified"`
	Nodes       []string       `json:"nodes"`
	NodesUp     []bool         `json:"nodes_up"`
	Replicas    int            `json:"replicas"`
	ChunkSize   int64          `json:"chunk_size"`
	Chunks      []inspectChunk `json:"chunks"`
}

// inspect shows one object chunk by chunk, with where every copy lives.
func (g *Gateway) inspect(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	o, err := g.meta.GetObject(q.Get("bucket"), q.Get("key"))
	if err != nil {
		jsonError(w, http.StatusNotFound, "no such object")
		return
	}
	res := inspectResult{
		Bucket: o.Bucket, Key: o.Key, Size: o.Size, ETag: o.ETag, ContentType: o.ContentType,
		Modified: o.Modified, Nodes: g.nodes, Replicas: g.cfg.Replicas, ChunkSize: g.cfg.ChunkSize, Chunks: []inspectChunk{},
	}
	for _, n := range g.nodes {
		res.NodesUp = append(res.NodesUp, g.nodeUp(n))
	}
	for i, c := range o.Chunks {
		locs := g.meta.Locations(c.Hash)
		ic := inspectChunk{Index: i, Hash: c.Hash, Size: c.Size}
		for _, n := range g.nodes {
			switch {
			case !slices.Contains(locs, n):
				ic.Copies = append(ic.Copies, "missing")
			case g.nodeUp(n):
				ic.Copies = append(ic.Copies, "ok")
			default:
				ic.Copies = append(ic.Copies, "down")
			}
		}
		res.Chunks = append(res.Chunks, ic)
	}
	writeJSON(w, res)
}

// ---- listing helper shared by S3 ListObjects and the console ----

type listing struct {
	objects   []meta.Object
	prefixes  []string
	truncated bool
	last      string // the last key or folder returned: where the next page starts
}

// rollup turns a sorted list of objects into one page of results. With a
// delimiter, keys that share the next path segment are rolled up into one
// "common prefix", the way `aws s3 ls` shows folders.
func rollup(objs []meta.Object, prefix, delim, after string, max int) listing {
	var l listing
	seen := map[string]bool{}
	count := 0
	for _, o := range objs {
		if delim != "" && strings.HasSuffix(after, delim) && strings.HasPrefix(o.Key, after) {
			continue // inside a common prefix already returned on an earlier page
		}
		common := ""
		if delim != "" {
			if i := strings.Index(o.Key[len(prefix):], delim); i >= 0 {
				common = o.Key[:len(prefix)+i+len(delim)]
			}
		}
		if common != "" && seen[common] {
			continue
		}
		if count == max {
			l.truncated = true
			break
		}
		if common != "" {
			seen[common] = true
			l.prefixes = append(l.prefixes, common)
			l.last = common
		} else {
			l.objects = append(l.objects, o)
			l.last = o.Key
		}
		count++
	}
	return l
}
