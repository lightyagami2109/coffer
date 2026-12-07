package node

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/lightyagami2109/coffer/internal/storage"
)

// Errors a node can answer with. They mirror the storage package's errors,
// so callers can use errors.Is the same way on both sides of the network.
var (
	ErrNotFound = storage.ErrNotFound
	ErrMismatch = storage.ErrMismatch
	ErrFull     = storage.ErrFull
)

// Client talks to one storage node.
type Client struct {
	URL  string // e.g. http://127.0.0.1:9001
	HTTP *http.Client
}

// NewClient returns a client for the node at url.
func NewClient(url string, hc *http.Client) *Client {
	if hc == nil {
		hc = http.DefaultClient
	}
	return &Client{URL: strings.TrimRight(url, "/"), HTTP: hc}
}

func (c *Client) do(ctx context.Context, method, path string, body io.Reader, size int64) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.URL+path, body)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.ContentLength = size
	}
	return c.HTTP.Do(req)
}

// statusErr turns a node's error response into a Go error.
func statusErr(resp *http.Response) error {
	msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	text := strings.TrimSpace(string(msg))
	switch resp.StatusCode {
	case http.StatusNotFound:
		return ErrNotFound
	case http.StatusBadRequest:
		return fmt.Errorf("%w (%s)", ErrMismatch, text)
	case http.StatusInsufficientStorage:
		return fmt.Errorf("%w (%s)", ErrFull, text)
	}
	return fmt.Errorf("node: %s: %s", resp.Status, text)
}

// Put sends size bytes from r as the chunk named hash.
func (c *Client) Put(ctx context.Context, hash string, r io.Reader, size int64) error {
	resp, err := c.do(ctx, http.MethodPut, "/chunks/"+hash, r, size)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return statusErr(resp)
	}
	return nil
}

// Get opens a chunk for reading. The caller must close it, and must verify
// the hash itself: a node can be wrong.
func (c *Client) Get(ctx context.Context, hash string) (io.ReadCloser, int64, error) {
	resp, err := c.do(ctx, http.MethodGet, "/chunks/"+hash, nil, 0)
	if err != nil {
		return nil, 0, err
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		return nil, 0, statusErr(resp)
	}
	return resp.Body, resp.ContentLength, nil
}

// Has reports whether the node holds a chunk.
func (c *Client) Has(ctx context.Context, hash string) (bool, error) {
	resp, err := c.do(ctx, http.MethodHead, "/chunks/"+hash, nil, 0)
	if err != nil {
		return false, err
	}
	resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
		return true, nil
	case http.StatusNotFound:
		return false, nil
	}
	return false, fmt.Errorf("node: %s", resp.Status)
}

// Delete removes a chunk from the node.
func (c *Client) Delete(ctx context.Context, hash string) error {
	resp, err := c.do(ctx, http.MethodDelete, "/chunks/"+hash, nil, 0)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		return statusErr(resp)
	}
	return nil
}

// ChunkInfo is one line of a node's chunk list.
type ChunkInfo struct {
	Size     int64
	Modified time.Time
}

// List returns every chunk the node holds.
func (c *Client) List(ctx context.Context) (map[string]ChunkInfo, error) {
	resp, err := c.do(ctx, http.MethodGet, "/chunks", nil, 0)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, statusErr(resp)
	}
	out := make(map[string]ChunkInfo)
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		f := strings.Fields(sc.Text())
		if len(f) != 3 {
			return nil, fmt.Errorf("node: bad list line %q", sc.Text())
		}
		size, err1 := strconv.ParseInt(f[1], 10, 64)
		mod, err2 := strconv.ParseInt(f[2], 10, 64)
		if err1 != nil || err2 != nil {
			return nil, fmt.Errorf("node: bad list line %q", sc.Text())
		}
		out[f[0]] = ChunkInfo{Size: size, Modified: time.Unix(mod, 0)}
	}
	if err := sc.Err(); err != nil {
		return nil, err // the node cut the list short: do not trust it
	}
	return out, nil
}

// Status returns the node's usage and limits.
func (c *Client) Status(ctx context.Context) (storage.Stats, error) {
	var s storage.Stats
	resp, err := c.do(ctx, http.MethodGet, "/status", nil, 0)
	if err != nil {
		return s, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return s, statusErr(resp)
	}
	err = json.NewDecoder(resp.Body).Decode(&s)
	return s, err
}

// IsUnreachable reports whether err means the node could not be reached at
// all (down, or the network failed), as opposed to the node answering "no".
func IsUnreachable(err error) bool {
	return err != nil && !errors.Is(err, ErrNotFound) && !errors.Is(err, ErrMismatch) && !errors.Is(err, ErrFull)
}
