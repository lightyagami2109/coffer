package meta

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

var now = time.Date(2026, 12, 7, 9, 0, 0, 0, time.UTC)

func open(t *testing.T, dir string) *Store {
	t.Helper()
	s, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return s
}

func obj(bucket, key string, chunks ...string) Object {
	o := Object{Bucket: bucket, Key: key, ETag: "e", Modified: now}
	for _, h := range chunks {
		o.Chunks = append(o.Chunks, Chunk{Hash: h, Size: 1})
		o.Size++
	}
	return o
}

func TestBucketsAndObjects(t *testing.T) {
	s := open(t, t.TempDir())

	if err := s.PutObject(obj("b", "k")); !errors.Is(err, ErrNoSuchBucket) {
		t.Fatalf("put into missing bucket: %v", err)
	}
	if err := s.CreateBucket("b", now); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateBucket("b", now); !errors.Is(err, ErrBucketExists) {
		t.Fatalf("duplicate bucket: %v", err)
	}
	s.PutObject(obj("b", "photos/1.jpg", "h1"))
	s.PutObject(obj("b", "photos/2.jpg", "h2"))
	s.PutObject(obj("b", "notes.txt", "h3"))

	got, err := s.GetObject("b", "photos/1.jpg")
	if err != nil || got.Chunks[0].Hash != "h1" {
		t.Fatalf("GetObject = %+v, %v", got, err)
	}
	if _, err := s.GetObject("b", "nope"); !errors.Is(err, ErrNoSuchKey) {
		t.Errorf("missing key: %v", err)
	}

	list, _ := s.ListObjects("b", "photos/", "")
	if len(list) != 2 || list[0].Key != "photos/1.jpg" {
		t.Errorf("list with prefix = %v", keys(list))
	}
	list, _ = s.ListObjects("b", "", "notes.txt")
	if len(list) != 2 || list[0].Key != "photos/1.jpg" {
		t.Errorf("list after notes.txt = %v", keys(list))
	}

	if err := s.DeleteBucket("b"); !errors.Is(err, ErrBucketNotEmpty) {
		t.Errorf("delete non-empty bucket: %v", err)
	}
	for _, k := range []string{"photos/1.jpg", "photos/2.jpg", "notes.txt"} {
		if existed, err := s.DeleteObject("b", k); !existed || err != nil {
			t.Fatalf("delete %s: %v %v", k, existed, err)
		}
	}
	if existed, _ := s.DeleteObject("b", "notes.txt"); existed {
		t.Error("second delete reported the key as existing")
	}
	if err := s.DeleteBucket("b"); err != nil {
		t.Errorf("delete empty bucket: %v", err)
	}
}

func keys(objs []Object) []string {
	var k []string
	for _, o := range objs {
		k = append(k, o.Key)
	}
	return k
}

func TestSurvivesRestartWithoutClose(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	s.CreateBucket("b", now)
	s.PutObject(obj("b", "k", "h1", "h2"))
	s.AddLocations("h1", []string{"n1", "n2"})
	// No Close: as if the power went out. Only the log has the changes.

	s2 := open(t, dir)
	got, err := s2.GetObject("b", "k")
	if err != nil || len(got.Chunks) != 2 {
		t.Fatalf("after crash: %+v, %v", got, err)
	}
	if locs := s2.Locations("h1"); !slices.Equal(locs, []string{"n1", "n2"}) {
		t.Errorf("locations after crash = %v", locs)
	}
}

func TestTornLastLineIsCutOff(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	s.CreateBucket("b", now)
	s.PutObject(obj("b", "safe", "h1"))

	// Simulate a crash in the middle of writing the next record.
	f, _ := os.OpenFile(filepath.Join(dir, "wal.log"), os.O_WRONLY|os.O_APPEND, 0)
	f.WriteString(`0badc0de {"op":"put_object","obj`)
	f.Close()

	s2 := open(t, dir)
	if s2.Recovered == 0 {
		t.Error("expected the broken tail to be reported")
	}
	if _, err := s2.GetObject("b", "safe"); err != nil {
		t.Fatalf("acknowledged data lost: %v", err)
	}
	// Writing after recovery must work, and survive another restart.
	if err := s2.PutObject(obj("b", "after", "h2")); err != nil {
		t.Fatal(err)
	}
	s3 := open(t, dir)
	if _, err := s3.GetObject("b", "after"); err != nil {
		t.Fatalf("write after recovery lost: %v", err)
	}
}

func TestCorruptLineStopsReplay(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	s.CreateBucket("b", now)
	s.PutObject(obj("b", "one", "h1"))
	s.PutObject(obj("b", "two", "h2"))

	// Flip one byte inside the second record: its checksum no longer matches.
	path := filepath.Join(dir, "wal.log")
	b, _ := os.ReadFile(path)
	lines := 0
	for i := range b {
		if b[i] == '\n' {
			lines++
			if lines == 1 {
				b[i+20] ^= 0x01
				break
			}
		}
	}
	os.WriteFile(path, b, 0o644)

	s2 := open(t, dir)
	if s2.HasBucket("b") != true {
		t.Fatal("record before the damage was lost")
	}
	if _, err := s2.GetObject("b", "one"); err == nil {
		t.Error("a damaged record was applied")
	}
}

func TestCompaction(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	s.compactEvery = 5
	s.CreateBucket("b", now)
	for i := range 23 {
		s.PutObject(obj("b", fmt.Sprint("k", i), fmt.Sprint("h", i)))
	}
	if s.walRecords >= 5 {
		t.Errorf("log was not compacted: %d records", s.walRecords)
	}
	s2 := open(t, dir)
	if st := s2.Stats(); st.Objects != 23 {
		t.Errorf("after compaction + restart: %+v", st)
	}
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
	if info, _ := os.Stat(filepath.Join(dir, "wal.log")); info.Size() != 0 {
		t.Errorf("Close should leave an empty log, got %d bytes", info.Size())
	}
	s3 := open(t, dir)
	if st := s3.Stats(); st.Objects != 23 {
		t.Errorf("from snapshot only: %+v", st)
	}
}

func TestMultipartUpload(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	s.CreateBucket("b", now)
	s.CreateUpload(Upload{ID: "u1", Bucket: "b", Key: "big", Created: now})
	s.PutPart("u1", Part{Number: 2, ETag: "p2", Chunks: []Chunk{{"h2", 1}}})
	s.PutPart("u1", Part{Number: 1, ETag: "p1", Chunks: []Chunk{{"h1", 1}}})

	if ref := s.Referenced(); len(ref) != 2 {
		t.Errorf("parts of an unfinished upload must count as referenced: %v", ref)
	}
	u, err := s.Upload("u1")
	if err != nil || len(u.Parts) != 2 {
		t.Fatalf("Upload = %+v, %v", u, err)
	}
	if err := s.CompleteUpload("u1", obj("b", "big", "h1", "h2")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Upload("u1"); !errors.Is(err, ErrNoSuchUpload) {
		t.Error("upload still listed after completion")
	}

	s2 := open(t, dir) // the whole flow must replay correctly
	if o, err := s2.GetObject("b", "big"); err != nil || len(o.Chunks) != 2 {
		t.Fatalf("after restart: %+v %v", o, err)
	}

	s2.CreateUpload(Upload{ID: "u2", Bucket: "b", Key: "x", Created: now})
	if err := s2.AbortUpload("u2"); err != nil {
		t.Fatal(err)
	}
	if err := s2.PutPart("u2", Part{Number: 1}); !errors.Is(err, ErrNoSuchUpload) {
		t.Errorf("part for aborted upload: %v", err)
	}
}

func TestLocations(t *testing.T) {
	s := open(t, t.TempDir())
	s.AddLocations("h", []string{"n1", "n2"})
	s.AddLocations("h", []string{"n2", "n3"})
	if got := s.Locations("h"); !slices.Equal(got, []string{"n1", "n2", "n3"}) {
		t.Errorf("Locations = %v", got)
	}
	before := s.walRecords
	s.AddLocations("h", []string{"n1"}) // nothing new
	if s.walRecords != before {
		t.Error("a no-op AddLocations wrote to the log")
	}
	s.RemoveLocation("h", "n2")
	if got := s.Locations("h"); !slices.Equal(got, []string{"n1", "n3"}) {
		t.Errorf("after remove = %v", got)
	}
	s.ForgetChunk("h")
	if got := s.Locations("h"); len(got) != 0 {
		t.Errorf("after forget = %v", got)
	}
}

func TestClosedStoreRefusesWrites(t *testing.T) {
	s := open(t, t.TempDir())
	s.CreateBucket("b", now)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.PutObject(obj("b", "k")); !errors.Is(err, ErrClosed) {
		t.Errorf("write after Close: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Errorf("second Close: %v", err)
	}
}

func TestBucketStats(t *testing.T) {
	s := open(t, t.TempDir())
	s.CreateBucket("b", now)
	s.CreateBucket("a", now)
	s.PutObject(obj("b", "x", "h1", "h2"))
	s.PutObject(obj("b", "y", "h3"))
	st := s.BucketStats()
	if len(st) != 2 || st[0].Name != "a" || st[1].Objects != 2 || st[1].Bytes != 3 {
		t.Errorf("BucketStats = %+v", st)
	}
}
