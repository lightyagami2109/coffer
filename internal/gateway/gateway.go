// Package gateway is Coffer's front door: an HTTP server that speaks the
// S3 protocol, so standard tools like the AWS CLI work with it.
//
// For every upload it cuts the bytes into chunks, stores each chunk on
// several storage nodes, and writes down in the notebook (package meta)
// which chunks make the object and where they live. For every download it
// reads the chunks back, checking each one's hash, and falls back to
// another copy if a node is down or its copy went bad.
package gateway

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lightyagami2109/coffer/internal/chunker"
	"github.com/lightyagami2109/coffer/internal/meta"
	"github.com/lightyagami2109/coffer/internal/node"
)

// Config sets up a gateway.
type Config struct {
	Nodes       []string    // base URLs of the storage nodes
	Replicas    int         // copies of every chunk to keep (default 3, at most len(Nodes))
	WriteQuorum int         // copies that must succeed before an upload is accepted (default 2)
	ChunkSize   int64       // default chunker.DefaultSize (8 MiB)
	MinPartSize int64       // smallest multipart part except the last (default 5 MiB, as in S3)
	TempDir     string      // where chunks wait while they are copied to nodes
	Meta        *meta.Store // the notebook
	Logger      *log.Logger
	// Domain enables virtual-hosted-style requests: a request to
	// mybucket.<Domain> addresses bucket "mybucket". Empty disables it.
	Domain string
	// LocalOnly is set when the gateway listens only on this machine. It
	// then refuses requests addressed to any other host name, which blocks
	// DNS-rebinding attacks from web pages.
	LocalOnly bool
	// UploadParallelism is how many chunks of one upload are copied to
	// nodes at the same time (default 4). Each waits in an 8 MB temp file.
	UploadParallelism int
	// ChunkTimeout bounds one chunk transfer to or from one node (default 2m),
	// so a hung node cannot hang a request forever.
	ChunkTimeout time.Duration
	// RepairEvery is shown in the status; the caller runs the loop.
	RepairEvery time.Duration
	// Console, if set, serves the web console under /_coffer/console/.
	Console http.Handler
	// HTTPClient talks to the nodes. Nil means a sensible default.
	HTTPClient *http.Client
}

// Gateway is the S3 front door. It implements http.Handler.
type Gateway struct {
	cfg     Config
	meta    *meta.Store
	nodes   []string
	clients map[string]*node.Client
	log     *log.Logger
	started time.Time

	// Uploads hold gcMu for reading while they run; garbage collection
	// needs it for writing. So GC never deletes a chunk that an upload in
	// progress is about to reference.
	gcMu     sync.RWMutex
	repairMu sync.Mutex // one repair at a time

	stats   counters
	traffic traffic
	histMu  sync.Mutex
	history []RepairReport // newest last, at most historySize

	healthMu sync.Mutex
	health   map[string]bool // node URL -> up, at the last status check or repair
}

const historySize = 50

// counters are traffic totals for S3 requests (admin and console requests
// are not counted, so watching the console does not change the numbers).
type counters struct {
	requests, errors, bytesIn, bytesOut atomic.Int64
}

// New checks the config, fills in defaults, and returns a gateway.
func New(cfg Config) (*Gateway, error) {
	if len(cfg.Nodes) == 0 {
		return nil, errors.New("gateway: at least one storage node is needed")
	}
	if cfg.Meta == nil {
		return nil, errors.New("gateway: a metadata store is needed")
	}
	if cfg.Replicas <= 0 {
		cfg.Replicas = 3
	}
	cfg.Replicas = min(cfg.Replicas, len(cfg.Nodes))
	if cfg.WriteQuorum <= 0 {
		cfg.WriteQuorum = 2
	}
	cfg.WriteQuorum = min(cfg.WriteQuorum, cfg.Replicas)
	if cfg.ChunkSize <= 0 {
		cfg.ChunkSize = chunker.DefaultSize
	}
	if cfg.MinPartSize <= 0 {
		cfg.MinPartSize = 5 << 20
	}
	if cfg.UploadParallelism <= 0 {
		cfg.UploadParallelism = 4
	}
	if cfg.ChunkTimeout <= 0 {
		cfg.ChunkTimeout = 2 * time.Minute
	}
	if cfg.TempDir == "" {
		cfg.TempDir = os.TempDir()
	}
	if err := os.MkdirAll(cfg.TempDir, 0o755); err != nil {
		return nil, fmt.Errorf("gateway: %w", err)
	}
	if cfg.Logger == nil {
		cfg.Logger = log.New(io.Discard, "", 0)
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Transport: &http.Transport{
			Proxy:                 nil, // nodes are reached directly, never through a proxy
			DialContext:           (&net.Dialer{Timeout: 5 * time.Second}).DialContext,
			MaxIdleConnsPerHost:   64,
			IdleConnTimeout:       90 * time.Second,
			ResponseHeaderTimeout: 60 * time.Second,
		}}
	}

	g := &Gateway{cfg: cfg, meta: cfg.Meta, log: cfg.Logger, clients: map[string]*node.Client{}, started: time.Now()}
	for _, u := range cfg.Nodes {
		u = strings.TrimRight(u, "/")
		if _, dup := g.clients[u]; dup {
			return nil, fmt.Errorf("gateway: node %s listed twice", u)
		}
		g.nodes = append(g.nodes, u)
		g.clients[u] = node.NewClient(u, cfg.HTTPClient)
	}
	return g, nil
}

// ServeHTTP checks where a request comes from, then routes it the way S3
// does: by bucket, key, method, and a few special query parameters.
func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("x-amz-request-id", randomID(8))
	w.Header().Set("Server", "Coffer")

	if !g.trusted(r) {
		writeError(w, r, errAccessDenied)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/_coffer/") || r.URL.Path == "/_coffer" {
		g.admin(w, r)
		return
	}
	// A person opening the endpoint in a browser gets the console; S3
	// clients asking for the bucket list get XML as usual.
	if r.URL.Path == "/" && r.Method == http.MethodGet && g.cfg.Console != nil &&
		strings.Contains(r.Header.Get("Accept"), "text/html") && r.Header.Get("Authorization") == "" {
		http.Redirect(w, r, "/_coffer/console/", http.StatusFound)
		return
	}

	cw := &countingWriter{ResponseWriter: w, g: g}
	if r.Body != nil {
		r.Body = &countingReader{ReadCloser: r.Body, g: g}
	}
	defer func() {
		g.stats.requests.Add(1)
		if cw.status >= 500 {
			g.stats.errors.Add(1)
		}
	}()
	g.route(cw, r)
}

func (g *Gateway) route(w http.ResponseWriter, r *http.Request) {
	bucket, key := g.target(r)
	q := r.URL.Query()
	switch {
	case bucket == "":
		if r.Method == http.MethodGet {
			g.listBuckets(w, r)
			return
		}

	case key == "":
		switch r.Method {
		case http.MethodPut:
			g.createBucket(w, r, bucket)
			return
		case http.MethodHead:
			g.headBucket(w, r, bucket)
			return
		case http.MethodDelete:
			g.deleteBucket(w, r, bucket)
			return
		case http.MethodGet:
			switch {
			case q.Has("location"):
				g.bucketLocation(w, r, bucket)
			case q.Has("uploads"), q.Has("versioning"), q.Has("policy"), q.Has("acl"), q.Has("tagging"):
				writeError(w, r, errNotImplemented)
			default:
				g.listObjects(w, r, bucket)
			}
			return
		case http.MethodPost:
			if q.Has("delete") {
				g.deleteObjects(w, r, bucket)
				return
			}
		}

	default:
		if len(key) > 1024 {
			writeError(w, r, errKeyTooLong)
			return
		}
		switch r.Method {
		case http.MethodPut:
			switch {
			case q.Has("uploadId"):
				g.uploadPart(w, r, bucket, key)
			case r.Header.Get("x-amz-copy-source") != "":
				g.copyObject(w, r, bucket, key)
			case q.Has("tagging"), q.Has("acl"):
				writeError(w, r, errNotImplemented)
			default:
				g.putObject(w, r, bucket, key)
			}
			return
		case http.MethodGet, http.MethodHead:
			if q.Has("uploadId") || q.Has("tagging") || q.Has("acl") {
				writeError(w, r, errNotImplemented)
				return
			}
			g.getObject(w, r, bucket, key)
			return
		case http.MethodDelete:
			if q.Has("uploadId") {
				g.abortUpload(w, r, bucket, key)
			} else {
				g.deleteObject(w, r, bucket, key)
			}
			return
		case http.MethodPost:
			switch {
			case q.Has("uploads"):
				g.createUpload(w, r, bucket, key)
				return
			case q.Has("uploadId"):
				g.completeUpload(w, r, bucket, key)
				return
			}
		}
	}
	writeError(w, r, errMethodNotAllowed)
}

// trusted decides whether to serve a request at all.
//
// Coffer has no logins yet, so two browser attacks matter:
//   - Cross-site requests (CSRF): any web page you visit could send a
//     request to http://127.0.0.1:9000 and, say, delete files. Browsers mark
//     such requests with an Origin header naming the other site, so a
//     request whose Origin is not this server is refused. S3 tools such as
//     the AWS CLI send no Origin at all.
//   - DNS rebinding: a hostile site can point its own domain name at
//     127.0.0.1, making its requests look same-origin. When Coffer only
//     listens on this machine, it accepts only host names that mean "this
//     machine" (localhost, 127.0.0.1, …), which such a site cannot use.
func (g *Gateway) trusted(r *http.Request) bool {
	if g.cfg.LocalOnly && !g.localHost(r.Host) {
		return false
	}
	if origin := r.Header.Get("Origin"); origin != "" {
		u, err := url.Parse(origin)
		if err != nil || u.Host != r.Host {
			return false
		}
	}
	return true
}

func (g *Gateway) localHost(hostport string) bool {
	host := hostport
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		host = h
	}
	host = strings.TrimSuffix(strings.TrimPrefix(host, "["), "]")
	if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return true
	}
	if d := g.cfg.Domain; d != "" && (host == d || strings.HasSuffix(host, "."+d)) {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// target finds the bucket and key a request is about. Path style:
// /bucket/key. Virtual-hosted style: Host bucket.<Domain>, path /key.
func (g *Gateway) target(r *http.Request) (bucket, key string) {
	if g.cfg.Domain != "" {
		host := r.Host
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
		suffix := "." + g.cfg.Domain
		if strings.HasSuffix(host, suffix) && len(host) > len(suffix) {
			return strings.TrimSuffix(host, suffix), strings.TrimPrefix(r.URL.Path, "/")
		}
	}
	bucket, key, _ = strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	return bucket, key
}

// countingWriter counts response bytes as they are sent and remembers the
// status code.
type countingWriter struct {
	http.ResponseWriter
	g      *Gateway
	status int
}

func (c *countingWriter) WriteHeader(status int) {
	if c.status == 0 {
		c.status = status
	}
	c.ResponseWriter.WriteHeader(status)
}

func (c *countingWriter) Write(b []byte) (int, error) {
	if c.status == 0 {
		c.status = http.StatusOK
	}
	n, err := c.ResponseWriter.Write(b)
	c.g.stats.bytesOut.Add(int64(n))
	c.g.traffic.add(0, int64(n))
	return n, err
}

// Unwrap lets http.ResponseController reach the real writer.
func (c *countingWriter) Unwrap() http.ResponseWriter { return c.ResponseWriter }

// countingReader counts request body bytes as they arrive.
type countingReader struct {
	io.ReadCloser
	g *Gateway
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.ReadCloser.Read(p)
	c.g.stats.bytesIn.Add(int64(n))
	c.g.traffic.add(int64(n), 0)
	return n, err
}

// ---- small helpers ----

func randomID(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func quote(etag string) string { return `"` + etag + `"` }

func now() time.Time { return time.Now().UTC().Truncate(time.Millisecond) }

func shortHash(h string) string {
	if len(h) > 12 {
		return h[:12]
	}
	return h
}
