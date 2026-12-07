package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/lightyagami2109/coffer/internal/storage"
)

func hashOf(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

// startNode runs a real node server on a random local port for one test.
func startNode(t *testing.T, opts storage.Options) (*Client, string) {
	t.Helper()
	root := t.TempDir()
	d, err := storage.NewDisk(root, opts)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(NewServer(d, nil).Handler())
	t.Cleanup(srv.Close)
	return NewClient(srv.URL, srv.Client()), root
}

func TestPutGetHasDeleteList(t *testing.T) {
	c, _ := startNode(t, storage.Options{})
	ctx := context.Background()
	data := []byte("chunk bytes")
	h := hashOf(data)

	if err := c.Put(ctx, h, bytes.NewReader(data), int64(len(data))); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if ok, _ := c.Has(ctx, h); !ok {
		t.Fatal("Has = false after Put")
	}
	rc, size, err := c.Get(ctx, h)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(rc)
	rc.Close()
	if !bytes.Equal(got, data) || size != int64(len(data)) {
		t.Errorf("Get = %q (%d), want %q", got, size, data)
	}

	list, err := c.List(ctx)
	if err != nil || len(list) != 1 || list[h].Size != int64(len(data)) {
		t.Fatalf("List = %v, %v", list, err)
	}
	st, _ := c.Status(ctx)
	if st.Chunks != 1 {
		t.Errorf("status = %+v", st)
	}

	if err := c.Delete(ctx, h); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Get(ctx, h); !errors.Is(err, ErrNotFound) {
		t.Errorf("Get after delete: %v, want ErrNotFound", err)
	}
}

func TestPutWrongHashIsRejected(t *testing.T) {
	c, _ := startNode(t, storage.Options{})
	err := c.Put(context.Background(), hashOf([]byte("a")), bytes.NewReader([]byte("b")), 1)
	if !errors.Is(err, ErrMismatch) {
		t.Fatalf("got %v, want ErrMismatch", err)
	}
}

func TestFullNodeRefuses(t *testing.T) {
	c, _ := startNode(t, storage.Options{Limit: 4})
	data := []byte("too big for four bytes")
	err := c.Put(context.Background(), hashOf(data), bytes.NewReader(data), int64(len(data)))
	if !errors.Is(err, ErrFull) {
		t.Fatalf("got %v, want ErrFull", err)
	}
}

func TestCorruptChunkIsDeletedOnRead(t *testing.T) {
	c, root := startNode(t, storage.Options{})
	ctx := context.Background()
	data := []byte("will rot")
	h := hashOf(data)
	c.Put(ctx, h, bytes.NewReader(data), int64(len(data)))

	// Flip the bytes on disk, same length.
	os.WriteFile(filepath.Join(root, "chunks", h[:2], h), []byte("will rat"), 0o644)

	rc, _, err := c.Get(ctx, h)
	if err == nil {
		io.ReadAll(rc) // the node aborts the response at the end
		rc.Close()
	}
	if ok, _ := c.Has(ctx, h); ok {
		t.Error("corrupt chunk should have been deleted by the node")
	}
}

func TestScrub(t *testing.T) {
	root := t.TempDir()
	d, _ := storage.NewDisk(root, storage.Options{})
	s := NewServer(d, nil)
	good, _, _ := d.Put(bytes.NewReader([]byte("good")))
	bad, _, _ := d.Put(bytes.NewReader([]byte("bad!")))
	os.WriteFile(filepath.Join(root, "chunks", bad[:2], bad), []byte("bad?"), 0o644)

	checked, nbad, err := s.Scrub()
	if err != nil || checked != 2 || nbad != 1 {
		t.Fatalf("Scrub = %d checked, %d bad, %v", checked, nbad, err)
	}
	if _, ok := d.Has(bad); ok {
		t.Error("scrub kept the corrupt chunk")
	}
	if _, ok := d.Has(good); !ok {
		t.Error("scrub deleted a healthy chunk")
	}
}
