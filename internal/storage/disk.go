// Package storage keeps chunks as plain files on a local disk.
package storage

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"time"
)

var (
	// ErrNotFound means no chunk with that hash is stored here.
	ErrNotFound = errors.New("storage: chunk not found")
	// ErrCorrupt means a chunk's bytes no longer match its hash.
	ErrCorrupt = errors.New("storage: chunk is corrupt")
	// ErrMismatch means bytes sent for a chunk did not hash to the name they were sent under.
	ErrMismatch = errors.New("storage: bytes do not match the expected hash")
	// ErrFull means a write would break the size limit or the free-space guard.
	ErrFull = errors.New("storage: not enough space")
)

// Options are the safety limits of one disk.
type Options struct {
	// Limit is the most bytes of chunks this disk may hold. 0 means no limit.
	Limit int64
	// MinFree refuses any write that would leave the drive with less free
	// space than this. It protects the machine itself. 0 turns the guard off.
	MinFree uint64
}

// Disk stores each chunk in a file named by the SHA-256 hash of its bytes.
// This is called content addressing: the same bytes always get the same
// name, so a chunk stored twice takes space once, and any change to the
// bytes shows up as a hash mismatch.
//
// Layout under root:
//
//	tmp/              half-written chunks (never read from)
//	chunks/ab/abcd…   finished chunks, grouped by the first 2 hex characters
type Disk struct {
	root string
	opts Options

	mu    sync.Mutex // guards used, count, and moving files into place
	used  int64      // bytes of finished chunks
	count int        // number of finished chunks
}

// NewDisk prepares root and counts what is already stored there, so the
// size limit still holds after a restart.
func NewDisk(root string, opts Options) (*Disk, error) {
	d := &Disk{root: root, opts: opts}
	// Half-written chunks left by a crash are useless: start tmp/ fresh.
	if err := os.RemoveAll(d.tmpDir()); err != nil {
		return nil, fmt.Errorf("storage: %w", err)
	}
	for _, dir := range []string{d.tmpDir(), filepath.Join(root, "chunks")} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("storage: %w", err)
		}
	}
	err := d.List(func(_ string, size int64, _ time.Time) error {
		d.used += size
		d.count++
		return nil
	})
	if err != nil {
		return nil, err
	}
	return d, nil
}

// Check reports ErrFull if writing n more bytes would break the size limit
// or the free-space guard. Callers that know a chunk's size ask first.
func (d *Disk) Check(n int64) error {
	d.mu.Lock()
	used := d.used
	d.mu.Unlock()

	if d.opts.Limit > 0 && used+n > d.opts.Limit {
		return fmt.Errorf("%w: limit is %d bytes and %d are used", ErrFull, d.opts.Limit, used)
	}
	if d.opts.MinFree > 0 {
		free, err := freeSpace(d.root)
		if err == nil && free < d.opts.MinFree+uint64(max(n, 0)) {
			return fmt.Errorf("%w: only %d bytes free on the drive, guard keeps %d", ErrFull, free, d.opts.MinFree)
		}
	}
	return nil
}

// Put streams r into a temporary file while hashing it, then renames the
// file to its hash. Memory use is one small copy buffer (32 KB), whatever
// the chunk size. Put has the same shape as chunker.PutFunc on purpose.
func (d *Disk) Put(r io.Reader) (string, int64, error) {
	return d.put(r, "")
}

// PutExpect is Put for a chunk whose hash is already known, as when a
// node receives a chunk over the network. If the bytes hash to anything
// else, nothing is kept and ErrMismatch is returned.
func (d *Disk) PutExpect(r io.Reader, want string) (int64, error) {
	if !ValidHash(want) {
		return 0, ErrMismatch
	}
	_, n, err := d.put(r, want)
	return n, err
}

func (d *Disk) put(r io.Reader, want string) (string, int64, error) {
	tmp, err := os.CreateTemp(d.tmpDir(), "chunk-*")
	if err != nil {
		return "", 0, fmt.Errorf("storage: %w", err)
	}
	// Clean up the temp file if anything below fails. After a successful
	// rename the temp name no longer exists, so this does nothing.
	defer os.Remove(tmp.Name())

	h := sha256.New()
	// MultiWriter sends every byte to the file and to the hasher at once,
	// so the data is read only one time.
	n, err := io.Copy(io.MultiWriter(tmp, h), r)
	if err == nil {
		err = tmp.Sync() // ask the OS to push the bytes onto the disk
	}
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return "", 0, fmt.Errorf("storage: write chunk: %w", err)
	}

	sum := hex.EncodeToString(h.Sum(nil))
	if want != "" && sum != want {
		return "", 0, ErrMismatch
	}
	final := d.path(sum)
	if err := os.MkdirAll(filepath.Dir(final), 0o755); err != nil {
		return "", 0, fmt.Errorf("storage: %w", err)
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	_, statErr := os.Stat(final)
	existed := statErr == nil
	// Rename is atomic: anyone looking sees either no chunk or the whole
	// chunk, never half of one. If the chunk already exists, the rename just
	// swaps in identical bytes, so duplicates still take space once.
	if err := os.Rename(tmp.Name(), final); err != nil {
		return "", 0, fmt.Errorf("storage: %w", err)
	}
	if !existed {
		d.used += n
		d.count++
	}
	return sum, n, nil
}

// Get opens a chunk for reading. The returned reader re-hashes the bytes as
// they are read, and returns ErrCorrupt at the end if they do not match the
// name. A caller that gets ErrCorrupt must throw away what it read.
func (d *Disk) Get(sum string) (io.ReadCloser, error) {
	if !ValidHash(sum) {
		return nil, ErrNotFound
	}
	f, err := os.Open(d.path(sum))
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("storage: %w", err)
	}
	return &verifyingReader{f: f, h: sha256.New(), want: sum}, nil
}

// Has reports whether a chunk is stored here, and its size.
func (d *Disk) Has(sum string) (int64, bool) {
	if !ValidHash(sum) {
		return 0, false
	}
	info, err := os.Stat(d.path(sum))
	if err != nil {
		return 0, false
	}
	return info.Size(), true
}

// Delete removes a chunk. Deleting a chunk that is not there is not an error.
func (d *Disk) Delete(sum string) error {
	if !ValidHash(sum) {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	info, err := os.Stat(d.path(sum))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("storage: %w", err)
	}
	if err := os.Remove(d.path(sum)); err != nil {
		return fmt.Errorf("storage: %w", err)
	}
	d.used -= info.Size()
	d.count--
	return nil
}

// List calls fn for every stored chunk.
func (d *Disk) List(fn func(sum string, size int64, modified time.Time) error) error {
	return filepath.WalkDir(filepath.Join(d.root, "chunks"), func(path string, e fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if e.IsDir() || !ValidHash(e.Name()) {
			return nil
		}
		info, err := e.Info()
		if err != nil {
			return err
		}
		return fn(e.Name(), info.Size(), info.ModTime())
	})
}

// Stats describes how full a disk is.
type Stats struct {
	Used    int64  `json:"used"`
	Chunks  int    `json:"chunks"`
	Limit   int64  `json:"limit"`
	Free    uint64 `json:"free"`
	MinFree uint64 `json:"min_free"`
}

// Stats reports usage, limits, and the drive's free space.
func (d *Disk) Stats() Stats {
	d.mu.Lock()
	s := Stats{Used: d.used, Chunks: d.count, Limit: d.opts.Limit, MinFree: d.opts.MinFree}
	d.mu.Unlock()
	s.Free, _ = freeSpace(d.root)
	return s
}

func (d *Disk) tmpDir() string { return filepath.Join(d.root, "tmp") }

// path spreads chunks over up to 256 folders named by the first two hex
// characters (chunks/ab/abcd…), so no single folder holds millions of files.
func (d *Disk) path(sum string) string {
	return filepath.Join(d.root, "chunks", sum[:2], sum)
}

// ValidHash accepts only 64 lowercase hex characters. Besides catching
// typos, it stops a name like "../../secret" from escaping the root folder.
func ValidHash(s string) bool {
	if len(s) != sha256.Size*2 {
		return false
	}
	for _, c := range s {
		if !('0' <= c && c <= '9' || 'a' <= c && c <= 'f') {
			return false
		}
	}
	return true
}

// verifyingReader hashes bytes as they pass through and checks the result
// when the file ends.
type verifyingReader struct {
	f    *os.File
	h    hash.Hash
	want string
}

func (v *verifyingReader) Read(p []byte) (int, error) {
	n, err := v.f.Read(p)
	v.h.Write(p[:n]) // a hash.Hash Write never returns an error
	if err == io.EOF && hex.EncodeToString(v.h.Sum(nil)) != v.want {
		return n, ErrCorrupt
	}
	return n, err
}

func (v *verifyingReader) Close() error { return v.f.Close() }
