package storage

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// newTestDisk gives each test its own empty folder, deleted afterwards.
func newTestDisk(t *testing.T, opts Options) *Disk {
	t.Helper()
	d, err := NewDisk(t.TempDir(), opts)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func hashOf(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

func TestPutThenGet(t *testing.T) {
	d := newTestDisk(t, Options{})
	data := []byte("hello coffer")

	sum, n, err := d.Put(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if n != int64(len(data)) || sum != hashOf(data) {
		t.Fatalf("Put = %s, %d; want %s, %d", sum, n, hashOf(data), len(data))
	}

	rc, err := d.Get(sum)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	defer rc.Close()
	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Errorf("got %q, want %q", got, data)
	}
}

func TestSameBytesStoredOnce(t *testing.T) {
	d := newTestDisk(t, Options{})
	sum1, _, _ := d.Put(bytes.NewReader([]byte("same")))
	sum2, _, _ := d.Put(bytes.NewReader([]byte("same")))
	if sum1 != sum2 {
		t.Fatalf("same bytes gave different hashes: %s vs %s", sum1, sum2)
	}
	if s := d.Stats(); s.Chunks != 1 || s.Used != 4 {
		t.Errorf("stats = %+v, want 1 chunk of 4 bytes", s)
	}
}

func TestPutExpectRejectsWrongBytes(t *testing.T) {
	d := newTestDisk(t, Options{})
	if _, err := d.PutExpect(bytes.NewReader([]byte("evil")), hashOf([]byte("good"))); !errors.Is(err, ErrMismatch) {
		t.Fatalf("got %v, want ErrMismatch", err)
	}
	if s := d.Stats(); s.Chunks != 0 {
		t.Errorf("a rejected chunk was kept: %+v", s)
	}
	if _, err := d.PutExpect(bytes.NewReader([]byte("good")), hashOf([]byte("good"))); err != nil {
		t.Fatalf("matching bytes rejected: %v", err)
	}
}

func TestCorruptionIsDetected(t *testing.T) {
	d := newTestDisk(t, Options{})
	sum, _, err := d.Put(bytes.NewReader([]byte("precious data")))
	if err != nil {
		t.Fatal(err)
	}

	// Simulate a failing disk: change the chunk's bytes behind Coffer's back.
	if err := os.WriteFile(d.path(sum), []byte("precious dato"), 0o644); err != nil {
		t.Fatal(err)
	}

	rc, err := d.Get(sum)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	if _, err := io.ReadAll(rc); !errors.Is(err, ErrCorrupt) {
		t.Errorf("got error %v, want ErrCorrupt", err)
	}
}

func TestGetUnknownOrInvalid(t *testing.T) {
	d := newTestDisk(t, Options{})
	missing := hashOf([]byte("never stored"))
	for _, name := range []string{missing, "../../etc/passwd", "ABC", ""} {
		if _, err := d.Get(name); !errors.Is(err, ErrNotFound) {
			t.Errorf("Get(%q): got %v, want ErrNotFound", name, err)
		}
	}
}

func TestDeleteAndList(t *testing.T) {
	d := newTestDisk(t, Options{})
	a, _, _ := d.Put(bytes.NewReader([]byte("aaaa")))
	b, _, _ := d.Put(bytes.NewReader([]byte("bb")))

	if err := d.Delete(a); err != nil {
		t.Fatal(err)
	}
	if err := d.Delete(a); err != nil {
		t.Fatalf("second delete should be a no-op: %v", err)
	}
	var seen []string
	d.List(func(sum string, size int64, _ time.Time) error {
		seen = append(seen, sum)
		return nil
	})
	if len(seen) != 1 || seen[0] != b {
		t.Errorf("List = %v, want only %s", seen, b)
	}
	if _, ok := d.Has(a); ok {
		t.Error("deleted chunk still reported by Has")
	}
	if s := d.Stats(); s.Used != 2 || s.Chunks != 1 {
		t.Errorf("stats after delete = %+v", s)
	}
}

func TestLimit(t *testing.T) {
	d := newTestDisk(t, Options{Limit: 10})
	if err := d.Check(8); err != nil {
		t.Fatalf("8 bytes should fit in 10: %v", err)
	}
	d.Put(bytes.NewReader(make([]byte, 8)))
	if err := d.Check(4); !errors.Is(err, ErrFull) {
		t.Errorf("8+4 > 10 should be ErrFull, got %v", err)
	}
}

func TestFreeSpaceGuard(t *testing.T) {
	// Ask for more free space than any test machine has: every write must be refused.
	d := newTestDisk(t, Options{MinFree: 1 << 62})
	if _, err := freeSpace(d.root); err != nil {
		t.Skip("free space is not available on this system")
	}
	if err := d.Check(1); !errors.Is(err, ErrFull) {
		t.Errorf("got %v, want ErrFull from the free-space guard", err)
	}
}

func TestUsageSurvivesRestart(t *testing.T) {
	root := t.TempDir()
	d, _ := NewDisk(root, Options{})
	d.Put(bytes.NewReader([]byte("12345")))

	// A leftover temp file from a "crash" must be cleaned up on restart.
	os.WriteFile(filepath.Join(root, "tmp", "chunk-leftover"), []byte("x"), 0o644)

	d2, err := NewDisk(root, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if s := d2.Stats(); s.Used != 5 || s.Chunks != 1 {
		t.Errorf("after restart stats = %+v, want 5 bytes in 1 chunk", s)
	}
	if left, _ := filepath.Glob(filepath.Join(root, "tmp", "*")); len(left) != 0 {
		t.Errorf("temp files not cleaned: %v", left)
	}
}
