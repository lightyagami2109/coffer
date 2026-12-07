// Package meta is Coffer's metadata store: the "notebook" that records
// buckets, objects (which chunks make each file), multipart uploads in
// progress, and which nodes hold a copy of each chunk.
//
// How it stays safe without a database server:
//
//   - The whole notebook lives in memory, guarded by a lock. Reads are fast.
//   - Every change is first appended to a write-ahead log (wal.log) and
//     fsynced, and only then applied in memory. If the machine crashes, the
//     log holds every change that was acknowledged.
//   - Each log line carries a CRC32 checksum. A crash in the middle of a
//     write leaves a broken last line; on startup it is detected and cut off.
//   - Every so often the in-memory state is written to a snapshot
//     (state.json, via temp file + rename) and the log is emptied, so
//     startup never has to replay a huge log.
//
// This is the same design, in miniature, as the log + snapshot pair inside
// databases like etcd and Redis (its append-only file).
package meta

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	ErrNoSuchBucket   = errors.New("meta: no such bucket")
	ErrBucketExists   = errors.New("meta: bucket already exists")
	ErrBucketNotEmpty = errors.New("meta: bucket is not empty")
	ErrNoSuchKey      = errors.New("meta: no such key")
	ErrNoSuchUpload   = errors.New("meta: no such upload")
	ErrClosed         = errors.New("meta: store is closed")
)

// Chunk is one piece of an object, in order.
type Chunk struct {
	Hash string `json:"h"`
	Size int64  `json:"s"`
}

// Bucket is a named container of objects, as in S3.
type Bucket struct {
	Name    string    `json:"name"`
	Created time.Time `json:"created"`
}

// Object is a stored file. Its bytes are its chunks, joined in order.
// Callers must treat Chunks as read-only.
type Object struct {
	Bucket      string    `json:"bucket"`
	Key         string    `json:"key"`
	Size        int64     `json:"size"`
	ETag        string    `json:"etag"`
	ContentType string    `json:"content_type,omitempty"`
	Modified    time.Time `json:"modified"`
	Chunks      []Chunk   `json:"chunks"`
}

// Part is one uploaded part of a multipart upload.
type Part struct {
	Number   int       `json:"n"`
	ETag     string    `json:"etag"`
	Size     int64     `json:"size"`
	Modified time.Time `json:"modified"`
	Chunks   []Chunk   `json:"chunks"`
}

// Upload is a multipart upload that has started but not finished.
type Upload struct {
	ID          string       `json:"id"`
	Bucket      string       `json:"bucket"`
	Key         string       `json:"key"`
	ContentType string       `json:"content_type,omitempty"`
	Created     time.Time    `json:"created"`
	Parts       map[int]Part `json:"parts"`
}

// state is everything the notebook knows. It is what a snapshot holds.
type state struct {
	Buckets   map[string]Bucket            `json:"buckets"`
	Objects   map[string]map[string]Object `json:"objects"` // bucket -> key -> object
	Uploads   map[string]Upload            `json:"uploads"`
	Locations map[string][]string          `json:"locations"` // chunk hash -> nodes holding a copy
}

func (st *state) fill() {
	if st.Buckets == nil {
		st.Buckets = map[string]Bucket{}
	}
	if st.Objects == nil {
		st.Objects = map[string]map[string]Object{}
	}
	if st.Uploads == nil {
		st.Uploads = map[string]Upload{}
	}
	if st.Locations == nil {
		st.Locations = map[string][]string{}
	}
	for id, u := range st.Uploads {
		if u.Parts == nil {
			u.Parts = map[int]Part{}
			st.Uploads[id] = u
		}
	}
}

// record is one line of the write-ahead log: a single change.
// Only the fields its Op needs are set.
type record struct {
	Op       string   `json:"op"`
	Bucket   *Bucket  `json:"bucket,omitempty"`
	Name     string   `json:"name,omitempty"`
	Key      string   `json:"key,omitempty"`
	Object   *Object  `json:"object,omitempty"`
	Upload   *Upload  `json:"upload,omitempty"`
	UploadID string   `json:"upload_id,omitempty"`
	Part     *Part    `json:"part,omitempty"`
	Hash     string   `json:"hash,omitempty"`
	Nodes    []string `json:"nodes,omitempty"`
}

const (
	opCreateBucket   = "create_bucket"
	opDeleteBucket   = "delete_bucket"
	opPutObject      = "put_object"
	opDeleteObject   = "delete_object"
	opCreateUpload   = "create_upload"
	opPutPart        = "put_part"
	opCompleteUpload = "complete_upload"
	opDeleteUpload   = "delete_upload"
	opAddLocations   = "add_locations"
	opRemoveLocation = "remove_location"
	opForgetChunk    = "forget_chunk"
)

// Store is the notebook. It is safe for concurrent use.
type Store struct {
	dir string

	mu           sync.RWMutex
	st           state
	wal          *os.File
	walSize      int64
	walRecords   int
	compactEvery int
	closed       bool

	// Recovered is the number of bytes cut from the end of the log at
	// startup because the last write was interrupted. Usually 0.
	Recovered int64
}

// Open loads the notebook from dir: the last snapshot, then every change
// in the log since that snapshot.
func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("meta: %w", err)
	}
	s := &Store{dir: dir, compactEvery: 10000}

	switch b, err := os.ReadFile(s.snapPath()); {
	case err == nil:
		if err := json.Unmarshal(b, &s.st); err != nil {
			return nil, fmt.Errorf("meta: snapshot %s is unreadable: %w", s.snapPath(), err)
		}
	case !errors.Is(err, os.ErrNotExist):
		return nil, fmt.Errorf("meta: %w", err)
	}
	s.st.fill()

	f, err := os.OpenFile(s.walPath(), os.O_RDONLY|os.O_CREATE, 0o644)
	if err != nil {
		return nil, fmt.Errorf("meta: %w", err)
	}
	good, n, err := replay(f, s.apply)
	info, statErr := f.Stat()
	f.Close()
	if err != nil {
		return nil, fmt.Errorf("meta: replay log: %w", err)
	}
	if statErr == nil && info.Size() > good {
		// The tail after the last good line is a write cut short by a crash.
		// It was never acknowledged, so it is safe to drop.
		s.Recovered = info.Size() - good
		if err := os.Truncate(s.walPath(), good); err != nil {
			return nil, fmt.Errorf("meta: cut broken log tail: %w", err)
		}
	}

	// O_APPEND: every write goes to the end of the file.
	s.wal, err = os.OpenFile(s.walPath(), os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("meta: %w", err)
	}
	s.walSize, s.walRecords = good, n
	return s, nil
}

func (s *Store) snapPath() string { return filepath.Join(s.dir, "state.json") }
func (s *Store) walPath() string  { return filepath.Join(s.dir, "wal.log") }

// replay applies every intact log line and returns how many bytes and
// records were good. It stops at the first broken line.
func replay(r io.Reader, apply func(record)) (good int64, n int, err error) {
	br := bufio.NewReader(r)
	for {
		line, err := br.ReadBytes('\n')
		if err == io.EOF {
			return good, n, nil // a final line without '\n' is a torn write
		}
		if err != nil {
			return good, n, err
		}
		rec, ok := decodeLine(line)
		if !ok {
			return good, n, nil // checksum mismatch: nothing after this is trusted
		}
		apply(rec)
		good += int64(len(line))
		n++
	}
}

// A log line is: 8 hex digits of CRC32, a space, the JSON record, '\n'.
func encodeLine(rec record) ([]byte, error) {
	b, err := json.Marshal(rec)
	if err != nil {
		return nil, err
	}
	line := fmt.Appendf(nil, "%08x ", crc32.ChecksumIEEE(b))
	line = append(line, b...)
	return append(line, '\n'), nil
}

func decodeLine(line []byte) (record, bool) {
	var rec record
	if len(line) < 11 || line[8] != ' ' {
		return rec, false
	}
	want, err := strconv.ParseUint(string(line[:8]), 16, 32)
	body := line[9 : len(line)-1]
	if err != nil || crc32.ChecksumIEEE(body) != uint32(want) {
		return rec, false
	}
	return rec, json.Unmarshal(body, &rec) == nil
}

// commit makes one change durable, then applies it. The caller holds s.mu.
func (s *Store) commit(rec record) error {
	if s.closed {
		return ErrClosed
	}
	line, err := encodeLine(rec)
	if err != nil {
		return fmt.Errorf("meta: %w", err)
	}
	_, err = s.wal.Write(line)
	if err == nil {
		err = s.wal.Sync() // the change is not acknowledged until it is on disk
	}
	if err != nil {
		// Remove any partial line, so later records are not hidden behind it.
		s.wal.Truncate(s.walSize)
		return fmt.Errorf("meta: write log: %w", err)
	}
	s.walSize += int64(len(line))
	s.walRecords++
	s.apply(rec)

	if s.walRecords >= s.compactEvery {
		// A failed compaction loses nothing: the log still has every change.
		_ = s.compact()
	}
	return nil
}

// apply changes the in-memory state. It is also used during replay, so it
// never fails, and applying an old change again is harmless.
func (s *Store) apply(r record) {
	st := &s.st
	switch r.Op {
	case opCreateBucket:
		st.Buckets[r.Bucket.Name] = *r.Bucket
	case opDeleteBucket:
		delete(st.Buckets, r.Name)
		delete(st.Objects, r.Name)
		for id, u := range st.Uploads {
			if u.Bucket == r.Name {
				delete(st.Uploads, id)
			}
		}
	case opPutObject:
		st.putObject(*r.Object)
	case opDeleteObject:
		if m := st.Objects[r.Name]; m != nil {
			delete(m, r.Key)
			if len(m) == 0 {
				delete(st.Objects, r.Name)
			}
		}
	case opCreateUpload:
		u := *r.Upload
		if u.Parts == nil {
			u.Parts = map[int]Part{}
		}
		st.Uploads[u.ID] = u
	case opPutPart:
		if u, ok := st.Uploads[r.UploadID]; ok {
			u.Parts[r.Part.Number] = *r.Part
		}
	case opCompleteUpload:
		st.putObject(*r.Object)
		delete(st.Uploads, r.UploadID)
	case opDeleteUpload:
		delete(st.Uploads, r.UploadID)
	case opAddLocations:
		for _, n := range r.Nodes {
			if !slices.Contains(st.Locations[r.Hash], n) {
				st.Locations[r.Hash] = append(st.Locations[r.Hash], n)
			}
		}
	case opRemoveLocation:
		left := slices.DeleteFunc(slices.Clone(st.Locations[r.Hash]), func(n string) bool { return n == r.Name })
		if len(left) == 0 {
			delete(st.Locations, r.Hash)
		} else {
			st.Locations[r.Hash] = left
		}
	case opForgetChunk:
		delete(st.Locations, r.Hash)
	}
}

func (st *state) putObject(o Object) {
	m := st.Objects[o.Bucket]
	if m == nil {
		m = map[string]Object{}
		st.Objects[o.Bucket] = m
	}
	m[o.Key] = o
}

// compact writes a snapshot and empties the log. The caller holds s.mu.
func (s *Store) compact() error {
	b, err := json.Marshal(s.st)
	if err != nil {
		return err
	}
	tmp := s.snapPath() + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, s.snapPath()); err != nil {
		return err
	}
	syncDir(s.dir) // make the rename itself durable
	// If we crash right here, the old log is replayed over the new
	// snapshot. That is harmless: every change can be applied twice.
	if err := s.wal.Truncate(0); err != nil {
		return err
	}
	s.walSize, s.walRecords = 0, 0
	return s.wal.Sync()
}

func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		d.Sync()
		d.Close()
	}
}

// Compact writes a snapshot now and empties the log.
func (s *Store) Compact() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	return s.compact()
}

// Close writes a final snapshot and closes the log.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	err := s.compact()
	if cerr := s.wal.Close(); err == nil {
		err = cerr
	}
	return err
}

// ---- Buckets ----

// CreateBucket adds an empty bucket.
func (s *Store) CreateBucket(name string, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.st.Buckets[name]; ok {
		return ErrBucketExists
	}
	return s.commit(record{Op: opCreateBucket, Bucket: &Bucket{Name: name, Created: now.UTC()}})
}

// DeleteBucket removes an empty bucket (and any unfinished uploads in it).
func (s *Store) DeleteBucket(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.st.Buckets[name]; !ok {
		return ErrNoSuchBucket
	}
	if len(s.st.Objects[name]) > 0 {
		return ErrBucketNotEmpty
	}
	return s.commit(record{Op: opDeleteBucket, Name: name})
}

// HasBucket reports whether a bucket exists.
func (s *Store) HasBucket(name string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.st.Buckets[name]
	return ok
}

// Buckets lists all buckets by name.
func (s *Store) Buckets() []Bucket {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Bucket, 0, len(s.st.Buckets))
	for _, b := range s.st.Buckets {
		out = append(out, b)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// BucketStat is a bucket with its object count and total size.
type BucketStat struct {
	Bucket
	Objects int   `json:"objects"`
	Bytes   int64 `json:"bytes"`
}

// BucketStats lists all buckets by name, with counts and sizes.
func (s *Store) BucketStats() []BucketStat {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]BucketStat, 0, len(s.st.Buckets))
	for _, b := range s.st.Buckets {
		bs := BucketStat{Bucket: b, Objects: len(s.st.Objects[b.Name])}
		for _, o := range s.st.Objects[b.Name] {
			bs.Bytes += o.Size
		}
		out = append(out, bs)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// ---- Objects ----

// PutObject stores (or replaces) an object's entry.
func (s *Store) PutObject(o Object) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.st.Buckets[o.Bucket]; !ok {
		return ErrNoSuchBucket
	}
	return s.commit(record{Op: opPutObject, Object: &o})
}

// GetObject returns an object's entry.
func (s *Store) GetObject(bucket, key string) (Object, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if _, ok := s.st.Buckets[bucket]; !ok {
		return Object{}, ErrNoSuchBucket
	}
	o, ok := s.st.Objects[bucket][key]
	if !ok {
		return Object{}, ErrNoSuchKey
	}
	return o, nil
}

// DeleteObject removes an object's entry. Deleting a missing key is not an
// error (S3 behaves the same way). It reports whether the key existed.
func (s *Store) DeleteObject(bucket, key string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.st.Buckets[bucket]; !ok {
		return false, ErrNoSuchBucket
	}
	if _, ok := s.st.Objects[bucket][key]; !ok {
		return false, nil
	}
	return true, s.commit(record{Op: opDeleteObject, Name: bucket, Key: key})
}

// ListObjects returns the objects in a bucket whose keys start with prefix
// and sort after the key "after", in key order.
func (s *Store) ListObjects(bucket, prefix, after string) ([]Object, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if _, ok := s.st.Buckets[bucket]; !ok {
		return nil, ErrNoSuchBucket
	}
	var out []Object
	for k, o := range s.st.Objects[bucket] {
		if strings.HasPrefix(k, prefix) && k > after {
			out = append(out, o)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

// ---- Multipart uploads ----

// CreateUpload starts a multipart upload.
func (s *Store) CreateUpload(u Upload) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.st.Buckets[u.Bucket]; !ok {
		return ErrNoSuchBucket
	}
	u.Parts = nil
	return s.commit(record{Op: opCreateUpload, Upload: &u})
}

// Upload returns an upload in progress.
func (s *Store) Upload(id string) (Upload, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	u, ok := s.st.Uploads[id]
	if !ok {
		return Upload{}, ErrNoSuchUpload
	}
	parts := make(map[int]Part, len(u.Parts))
	for n, p := range u.Parts {
		parts[n] = p
	}
	u.Parts = parts
	return u, nil
}

// PutPart records an uploaded part, replacing any earlier part with the
// same number.
func (s *Store) PutPart(uploadID string, p Part) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.st.Uploads[uploadID]; !ok {
		return ErrNoSuchUpload
	}
	return s.commit(record{Op: opPutPart, UploadID: uploadID, Part: &p})
}

// CompleteUpload turns an upload into an object, in one log record, so a
// crash can never leave both or neither.
func (s *Store) CompleteUpload(uploadID string, o Object) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.st.Uploads[uploadID]; !ok {
		return ErrNoSuchUpload
	}
	if _, ok := s.st.Buckets[o.Bucket]; !ok {
		return ErrNoSuchBucket
	}
	return s.commit(record{Op: opCompleteUpload, UploadID: uploadID, Object: &o})
}

// AbortUpload drops an upload and its parts.
func (s *Store) AbortUpload(uploadID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.st.Uploads[uploadID]; !ok {
		return ErrNoSuchUpload
	}
	return s.commit(record{Op: opDeleteUpload, UploadID: uploadID})
}

// ---- Chunk locations ----

// AddLocations records that nodes hold a copy of a chunk.
func (s *Store) AddLocations(hash string, nodes []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var missing []string
	for _, n := range nodes {
		if !slices.Contains(s.st.Locations[hash], n) && !slices.Contains(missing, n) {
			missing = append(missing, n)
		}
	}
	if len(missing) == 0 {
		return nil // nothing new: keep the log small
	}
	return s.commit(record{Op: opAddLocations, Hash: hash, Nodes: missing})
}

// RemoveLocation records that a node no longer holds a chunk.
func (s *Store) RemoveLocation(hash, node string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !slices.Contains(s.st.Locations[hash], node) {
		return nil
	}
	return s.commit(record{Op: opRemoveLocation, Hash: hash, Name: node})
}

// ForgetChunk drops every location of a chunk (after it was deleted).
func (s *Store) ForgetChunk(hash string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.st.Locations[hash]; !ok {
		return nil
	}
	return s.commit(record{Op: opForgetChunk, Hash: hash})
}

// Locations returns the nodes recorded as holding a chunk.
func (s *Store) Locations(hash string) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Clone(s.st.Locations[hash])
}

// AllLocations returns a copy of every chunk's locations.
func (s *Store) AllLocations() map[string][]string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string][]string, len(s.st.Locations))
	for h, n := range s.st.Locations {
		out[h] = slices.Clone(n)
	}
	return out
}

// Referenced returns every chunk that some object or unfinished upload
// still needs, with its size. Anything else is garbage.
func (s *Store) Referenced() map[string]int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := map[string]int64{}
	for _, objs := range s.st.Objects {
		for _, o := range objs {
			for _, c := range o.Chunks {
				out[c.Hash] = c.Size
			}
		}
	}
	for _, u := range s.st.Uploads {
		for _, p := range u.Parts {
			for _, c := range p.Chunks {
				out[c.Hash] = c.Size
			}
		}
	}
	return out
}

// Stats summarises the notebook.
type Stats struct {
	Buckets int   `json:"buckets"`
	Objects int   `json:"objects"`
	Bytes   int64 `json:"bytes"`   // total size of all objects
	Uploads int   `json:"uploads"` // multipart uploads in progress
	Chunks  int   `json:"chunks"`  // distinct chunks with at least one copy
}

// Stats counts what the notebook holds.
func (s *Store) Stats() Stats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := Stats{Buckets: len(s.st.Buckets), Uploads: len(s.st.Uploads), Chunks: len(s.st.Locations)}
	for _, objs := range s.st.Objects {
		st.Objects += len(objs)
		for _, o := range objs {
			st.Bytes += o.Size
		}
	}
	return st
}
