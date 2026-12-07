// Package node is a storage node: a small HTTP server that stores chunks
// on one disk, plus the client the gateway uses to talk to it.
//
// A node knows nothing about files, buckets or other nodes. It only stores
// chunks by hash, refuses bytes that do not match their hash, and enforces
// its disk limits. All the bookkeeping lives in the gateway.
//
// API:
//
//	PUT    /chunks/{hash}   store a chunk (the body must hash to {hash})
//	GET    /chunks/{hash}   read a chunk   (HEAD: does it exist, and its size)
//	DELETE /chunks/{hash}   remove a chunk
//	GET    /chunks          list every chunk: "hash size unix-mtime" per line
//	GET    /status          usage and limits as JSON
package node

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"time"

	"github.com/lightyagami2109/coffer/internal/storage"
)

// MaxChunk is the largest chunk a node accepts. Chunks are 8 MiB, so this
// only stops a confused or hostile client from sending something huge.
const MaxChunk = 64 << 20

// Server serves one disk over HTTP.
type Server struct {
	disk *storage.Disk
	log  *log.Logger
}

// NewServer wraps a disk. logger may be nil.
func NewServer(d *storage.Disk, logger *log.Logger) *Server {
	if logger == nil {
		logger = log.New(io.Discard, "", 0)
	}
	return &Server{disk: d, log: logger}
}

// Handler returns the HTTP routes. Go's router (1.22+) matches the method
// and the {hash} wildcard for us. A "GET" route also answers HEAD.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /chunks/{hash}", s.put)
	mux.HandleFunc("GET /chunks/{hash}", s.get)
	mux.HandleFunc("DELETE /chunks/{hash}", s.del)
	mux.HandleFunc("GET /chunks", s.list)
	mux.HandleFunc("GET /status", s.status)
	return mux
}

func (s *Server) put(w http.ResponseWriter, r *http.Request) {
	hash := r.PathValue("hash")
	if r.ContentLength < 0 {
		http.Error(w, "Content-Length is required", http.StatusLengthRequired)
		return
	}
	if r.ContentLength > MaxChunk {
		http.Error(w, "chunk too large", http.StatusRequestEntityTooLarge)
		return
	}
	if _, ok := s.disk.Has(hash); ok {
		// Already stored: the bytes are identical by definition.
		io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
		return
	}
	// Ask before writing: a full node says so up front.
	if err := s.disk.Check(r.ContentLength); err != nil {
		http.Error(w, err.Error(), http.StatusInsufficientStorage)
		return
	}
	n, err := s.disk.PutExpect(r.Body, hash)
	switch {
	case errors.Is(err, storage.ErrMismatch):
		http.Error(w, err.Error(), http.StatusBadRequest)
	case err != nil:
		s.log.Printf("put %s: %v", hash, err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
	case n != r.ContentLength:
		http.Error(w, "body shorter than Content-Length", http.StatusBadRequest)
	default:
		w.WriteHeader(http.StatusCreated)
	}
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	hash := r.PathValue("hash")
	if r.Method == http.MethodHead {
		size, ok := s.disk.Has(hash)
		if !ok {
			http.Error(w, "chunk not found", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
		return
	}
	// Open first, then describe: a chunk deleted between the two steps
	// must not leave a response that promises bytes it cannot send.
	rc, err := s.disk.Get(hash)
	if errors.Is(err, storage.ErrNotFound) {
		http.Error(w, "chunk not found", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer rc.Close()
	size, ok := s.disk.Has(hash)
	if !ok {
		http.Error(w, "chunk not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
	w.Header().Set("Content-Type", "application/octet-stream")
	if _, err := io.Copy(w, rc); errors.Is(err, storage.ErrCorrupt) {
		// The bytes on disk went bad (bit rot, a failing drive). Delete the
		// bad copy so the gateway's repair puts a good one back, and cut the
		// connection so the reader cannot mistake this for a clean response.
		s.log.Printf("chunk %s failed its checksum; deleting the bad copy", hash)
		rc.Close()
		s.disk.Delete(hash)
		panic(http.ErrAbortHandler)
	}
}

func (s *Server) del(w http.ResponseWriter, r *http.Request) {
	if err := s.disk.Delete(r.PathValue("hash")); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) list(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain")
	bw := bufio.NewWriter(w)
	err := s.disk.List(func(sum string, size int64, mod time.Time) error {
		_, err := fmt.Fprintf(bw, "%s %d %d\n", sum, size, mod.Unix())
		return err
	})
	if err != nil {
		s.log.Printf("list: %v", err)
		panic(http.ErrAbortHandler) // a cut-off list must never look complete
	}
	bw.Flush()
}

func (s *Server) status(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.disk.Stats())
}

// Scrub re-reads every chunk and deletes the ones whose bytes no longer
// match their hash ("bit rot"). The gateway's repair then restores them
// from healthy copies on other nodes.
func (s *Server) Scrub() (checked, bad int, err error) {
	var hashes []string
	if err := s.disk.List(func(sum string, _ int64, _ time.Time) error {
		hashes = append(hashes, sum)
		return nil
	}); err != nil {
		return 0, 0, err
	}
	for _, h := range hashes {
		rc, err := s.disk.Get(h)
		if err != nil {
			continue // deleted since we listed it
		}
		_, err = io.Copy(io.Discard, rc)
		rc.Close()
		checked++
		if errors.Is(err, storage.ErrCorrupt) {
			bad++
			s.log.Printf("scrub: chunk %s is corrupt; deleting it", h)
			s.disk.Delete(h)
		}
	}
	return checked, bad, nil
}
