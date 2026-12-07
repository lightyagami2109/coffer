// Package chunker cuts a stream of bytes into fixed-size pieces ("chunks").
//
// It never holds a whole chunk in memory. Each chunk is handed to the caller
// as a reader, and the caller decides where the bytes go (disk now, the
// network in a later stage).
package chunker

import (
	"bufio"
	"errors"
	"fmt"
	"io"
)

// DefaultSize is 8 MiB. S3 requires every upload part except the last to be
// at least 5 MiB, and 8 MiB is the AWS CLI's default part size.
const DefaultSize int64 = 8 << 20 // 8 << 20 = 8 * 1024 * 1024

// Ref describes one stored chunk: its fingerprint and how many bytes it holds.
// The json tags control the field names when a Ref is saved to the notebook.
type Ref struct {
	Hash string `json:"hash"`
	Size int64  `json:"size"`
}

// PutFunc stores everything it reads from r and returns the chunk's hash and
// the number of bytes stored. Taking a function (instead of a concrete disk
// type) keeps the chunker independent of where chunks end up.
type PutFunc func(r io.Reader) (hash string, n int64, err error)

// Split reads r until it ends, cutting it into chunks of at most size bytes.
// Each chunk is passed to put, and Split returns the refs in order.
// An empty input produces zero chunks.
func Split(r io.Reader, size int64, put PutFunc) ([]Ref, error) {
	if size <= 0 {
		return nil, errors.New("chunker: size must be positive")
	}

	// bufio.Reader lets us Peek: look at the next byte without consuming it,
	// so we know whether another chunk exists before we start writing one.
	br := bufio.NewReader(r)
	var refs []Ref

	for {
		if _, err := br.Peek(1); err == io.EOF {
			return refs, nil // no bytes left: every chunk is stored
		} else if err != nil {
			return nil, fmt.Errorf("chunker: read: %w", err)
		}

		// LimitReader stops after size bytes, so put sees exactly one chunk.
		// The next loop iteration continues from where this one stopped.
		hash, n, err := put(io.LimitReader(br, size))
		if err != nil {
			return nil, fmt.Errorf("chunker: chunk %d: %w", len(refs), err)
		}
		refs = append(refs, Ref{Hash: hash, Size: n})
	}
}
