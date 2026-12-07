package gateway

import (
	"bufio"
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"hash"
	"hash/crc32"
	"hash/crc64"
	"io"
	"net/http"
	"strconv"
	"strings"
)

// Checksum algorithms S3 clients may send, by their header suffix
// (x-amz-checksum-crc32 and so on). Each value is base64 of the digest.
var checksumAlgorithms = map[string]func() hash.Hash{
	"crc32":     func() hash.Hash { return crc32.NewIEEE() },
	"crc32c":    func() hash.Hash { return crc32.New(crc32.MakeTable(crc32.Castagnoli)) },
	"crc64nvme": func() hash.Hash { return crc64.New(crc64NVMe) },
	"sha1":      sha1.New,
	"sha256":    sha256.New,
}

// CRC-64/NVME, the newest algorithm AWS SDKs use. Go's crc64 package takes
// the bit-reversed polynomial.
var crc64NVMe = crc64.MakeTable(0x9a6c9329ac4bc9b5)

// payload is the body of an upload request, prepared for storing:
//   - aws-chunked framing (used by newer AWS clients) is removed,
//   - an MD5 is computed for the ETag,
//   - every checksum the client sent (in headers, or in trailers after the
//     body) is computed on the way through and checked by verify.
type payload struct {
	r       io.Reader
	size    int64 // the size the client promised, or -1
	md5     hash.Hash
	checks  []*check
	chunked *chunkedReader
	readErr error // first error reading the client's body
}

type check struct {
	alg         string
	h           hash.Hash
	want        string // base64; empty until the trailer arrives
	fromTrailer bool
}

func newPayload(r *http.Request) (*payload, *s3Error) {
	p := &payload{md5: md5.New(), size: r.ContentLength}
	var body io.Reader = r.Body

	if strings.Contains(r.Header.Get("Content-Encoding"), "aws-chunked") ||
		strings.HasPrefix(r.Header.Get("x-amz-content-sha256"), "STREAMING-") {
		p.chunked = newChunkedReader(r.Body)
		body = p.chunked
		p.size = -1
		if v := r.Header.Get("x-amz-decoded-content-length"); v != "" {
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil || n < 0 {
				return nil, &errInvalidArgument
			}
			p.size = n
		}
	}

	for alg, newHash := range checksumAlgorithms {
		if v := r.Header.Get("x-amz-checksum-" + alg); v != "" {
			p.checks = append(p.checks, &check{alg: alg, h: newHash(), want: v})
		}
	}
	if t := strings.ToLower(strings.TrimSpace(r.Header.Get("x-amz-trailer"))); strings.HasPrefix(t, "x-amz-checksum-") {
		alg := strings.TrimPrefix(t, "x-amz-checksum-")
		newHash, ok := checksumAlgorithms[alg]
		if !ok || p.chunked == nil {
			return nil, &errInvalidArgument
		}
		p.checks = append(p.checks, &check{alg: alg, h: newHash(), fromTrailer: true})
	}

	writers := []io.Writer{p.md5}
	for _, c := range p.checks {
		writers = append(writers, c.h)
	}
	p.r = io.TeeReader(&errRecorder{r: body, err: &p.readErr}, io.MultiWriter(writers...))
	return p, nil
}

// verify runs after the whole body was read: n bytes arrived.
func (p *payload) verify(n int64, r *http.Request) *s3Error {
	if p.size >= 0 && n != p.size {
		return &errIncompleteBody
	}
	if want := r.Header.Get("Content-MD5"); want != "" && want != base64.StdEncoding.EncodeToString(p.md5.Sum(nil)) {
		return &errBadDigest
	}
	for _, c := range p.checks {
		if c.fromTrailer {
			c.want = p.chunked.trailer.Get("x-amz-checksum-" + c.alg)
			if c.want == "" {
				return &errBadDigest // announced but never sent
			}
		}
		if c.want != base64.StdEncoding.EncodeToString(c.h.Sum(nil)) {
			return &errBadDigest
		}
	}
	return nil
}

// echoChecksums tells the client which checksums Coffer verified.
func (p *payload) echoChecksums(h http.Header) {
	for _, c := range p.checks {
		h.Set("x-amz-checksum-"+c.alg, base64.StdEncoding.EncodeToString(c.h.Sum(nil)))
	}
}

// errRecorder remembers the first real error from reading the client's
// body, so a broken upload can be told apart from a failing storage node.
type errRecorder struct {
	r   io.Reader
	err *error
}

func (e *errRecorder) Read(p []byte) (int, error) {
	n, err := e.r.Read(p)
	if err != nil && err != io.EOF && *e.err == nil {
		*e.err = err
	}
	return n, err
}

// ---- aws-chunked ----
//
// Newer AWS clients frame upload bodies like this:
//
//	<size in hex>[;chunk-signature=…]\r\n
//	<that many bytes>\r\n
//	… more chunks …
//	0[;chunk-signature=…]\r\n
//	x-amz-checksum-crc32:<base64>\r\n   (optional trailers)
//	\r\n
//
// chunkedReader strips the framing and keeps the trailers.

var errBadChunk = errors.New("gateway: malformed aws-chunked body")

type chunkedReader struct {
	br       *bufio.Reader
	left     int64 // bytes left in the current chunk
	needCRLF bool  // a chunk's data ends with \r\n
	done     bool
	err      error
	trailer  http.Header
}

func newChunkedReader(r io.Reader) *chunkedReader {
	return &chunkedReader{br: bufio.NewReaderSize(r, 64<<10), trailer: http.Header{}}
}

func (c *chunkedReader) Read(p []byte) (int, error) {
	if c.err != nil {
		return 0, c.err
	}
	for c.left == 0 {
		if c.done {
			return 0, io.EOF
		}
		if err := c.next(); err != nil {
			c.err = err
			return 0, err
		}
	}
	if int64(len(p)) > c.left {
		p = p[:c.left]
	}
	n, err := c.br.Read(p)
	c.left -= int64(n)
	if err == io.EOF {
		err = io.ErrUnexpectedEOF // the body ended inside a chunk
	}
	if err != nil {
		c.err = err
	}
	return n, err
}

// next reads the header of the next chunk (and the trailers after the last).
func (c *chunkedReader) next() error {
	if c.needCRLF {
		a, err1 := c.br.ReadByte()
		b, err2 := c.br.ReadByte()
		if err1 != nil || err2 != nil || a != '\r' || b != '\n' {
			return errBadChunk
		}
		c.needCRLF = false
	}
	line, err := c.readLine()
	if err != nil {
		return errBadChunk
	}
	sizeHex, _, _ := strings.Cut(line, ";")
	size, err := strconv.ParseInt(strings.TrimSpace(sizeHex), 16, 64)
	if err != nil || size < 0 {
		return errBadChunk
	}
	if size > 0 {
		c.left, c.needCRLF = size, true
		return nil
	}
	for { // the final chunk: trailers until an empty line or the end of the body
		line, err := c.readLine()
		if err == io.EOF || (err == nil && line == "") {
			break
		}
		if err != nil {
			return errBadChunk
		}
		if k, v, ok := strings.Cut(line, ":"); ok {
			c.trailer.Set(strings.TrimSpace(k), strings.TrimSpace(v))
		}
	}
	c.done = true
	return nil
}

func (c *chunkedReader) readLine() (string, error) {
	line, err := c.br.ReadSlice('\n')
	if errors.Is(err, bufio.ErrBufferFull) {
		return "", errBadChunk // no honest header line is 64 KB long
	}
	if err == io.EOF && len(line) > 0 {
		err = nil // a last line without \r\n
	}
	return strings.TrimRight(string(line), "\r\n"), err
}
