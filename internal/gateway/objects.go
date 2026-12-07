package gateway

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"github.com/lightyagami2109/coffer/internal/meta"
)

// ---- Buckets ----

var bucketName = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)

func (g *Gateway) listBuckets(w http.ResponseWriter, r *http.Request) {
	res := listAllMyBucketsResult{Owner: cofferOwner}
	for _, b := range g.meta.Buckets() {
		res.Buckets = append(res.Buckets, bucketXML{Name: b.Name, CreationDate: s3Time(b.Created)})
	}
	writeXML(w, http.StatusOK, res)
}

func (g *Gateway) createBucket(w http.ResponseWriter, r *http.Request, bucket string) {
	if !bucketName.MatchString(bucket) || strings.Contains(bucket, "..") {
		writeError(w, r, errInvalidBucketName)
		return
	}
	io.Copy(io.Discard, io.LimitReader(r.Body, 1<<20)) // optional region config: not needed
	switch err := g.meta.CreateBucket(bucket, now()); {
	case errors.Is(err, meta.ErrBucketExists):
		writeError(w, r, errBucketExists)
	case err != nil:
		g.internal(w, r, err)
	default:
		w.Header().Set("Location", "/"+bucket)
		w.WriteHeader(http.StatusOK)
	}
}

func (g *Gateway) headBucket(w http.ResponseWriter, r *http.Request, bucket string) {
	if !g.meta.HasBucket(bucket) {
		writeError(w, r, errNoSuchBucket)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (g *Gateway) deleteBucket(w http.ResponseWriter, r *http.Request, bucket string) {
	switch err := g.meta.DeleteBucket(bucket); {
	case errors.Is(err, meta.ErrNoSuchBucket):
		writeError(w, r, errNoSuchBucket)
	case errors.Is(err, meta.ErrBucketNotEmpty):
		writeError(w, r, errBucketNotEmpty)
	case err != nil:
		g.internal(w, r, err)
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}

func (g *Gateway) bucketLocation(w http.ResponseWriter, r *http.Request, bucket string) {
	if !g.meta.HasBucket(bucket) {
		writeError(w, r, errNoSuchBucket)
		return
	}
	writeXML(w, http.StatusOK, locationResult{}) // empty means the default region
}

// ---- Listing ----

func (g *Gateway) listObjects(w http.ResponseWriter, r *http.Request, bucket string) {
	q := r.URL.Query()
	v2 := q.Get("list-type") == "2"
	prefix, delim := q.Get("prefix"), q.Get("delimiter")
	maxKeys := 1000
	if s := q.Get("max-keys"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 0 {
			writeError(w, r, errInvalidArgument)
			return
		}
		maxKeys = min(n, 1000)
	}
	// With encoding-type=url, keys are percent-encoded in the XML, so any
	// key (even one with characters XML cannot hold) survives the trip.
	enc := func(s string) string { return s }
	encType := ""
	if q.Get("encoding-type") == "url" {
		enc, encType = url.QueryEscape, "url"
	}

	after := q.Get("marker")
	if v2 {
		after = q.Get("start-after")
		if tok := q.Get("continuation-token"); tok != "" {
			b, err := base64.RawURLEncoding.DecodeString(tok)
			if err != nil {
				writeError(w, r, errInvalidArgument)
				return
			}
			after = string(b)
		}
	}

	objs, err := g.meta.ListObjects(bucket, prefix, after)
	if errors.Is(err, meta.ErrNoSuchBucket) {
		writeError(w, r, errNoSuchBucket)
		return
	}

	l := rollup(objs, prefix, delim, after, maxKeys)
	var contents []contentsXML
	var prefixes []prefixXML
	for _, p := range l.prefixes {
		prefixes = append(prefixes, prefixXML{Prefix: enc(p)})
	}
	for _, o := range l.objects {
		contents = append(contents, contentsXML{
			Key: enc(o.Key), LastModified: s3Time(o.Modified), ETag: quote(o.ETag),
			Size: o.Size, StorageClass: "STANDARD", Owner: cofferOwner,
		})
	}
	count, truncated, last := len(l.prefixes)+len(l.objects), l.truncated, l.last

	if v2 {
		res := listV2Result{
			Name: bucket, Prefix: enc(prefix), Delimiter: enc(delim), MaxKeys: maxKeys,
			EncodingType: encType, KeyCount: count, IsTruncated: truncated,
			ContinuationToken: q.Get("continuation-token"), StartAfter: enc(q.Get("start-after")),
			Contents: contents, CommonPrefixes: prefixes,
		}
		if truncated {
			res.NextContinuationToken = base64.RawURLEncoding.EncodeToString([]byte(last))
		}
		writeXML(w, http.StatusOK, res)
		return
	}
	res := listV1Result{
		Name: bucket, Prefix: enc(prefix), Marker: enc(q.Get("marker")), Delimiter: enc(delim),
		MaxKeys: maxKeys, EncodingType: encType, IsTruncated: truncated,
		Contents: contents, CommonPrefixes: prefixes,
	}
	if truncated {
		res.NextMarker = enc(last)
	}
	writeXML(w, http.StatusOK, res)
}

// ---- Objects ----

func (g *Gateway) putObject(w http.ResponseWriter, r *http.Request, bucket, key string) {
	if !g.meta.HasBucket(bucket) {
		writeError(w, r, errNoSuchBucket)
		return
	}
	g.gcMu.RLock()
	defer g.gcMu.RUnlock()

	p, e := newPayload(r)
	if e != nil {
		writeError(w, r, *e)
		return
	}
	chunks, size, err := g.storeStream(r.Context(), p.r)
	if err != nil {
		g.storeFailed(w, r, p, err)
		return
	}
	if e := p.verify(size, r); e != nil {
		writeError(w, r, *e) // the stored chunks are now garbage; GC removes them
		return
	}

	etag := hex.EncodeToString(p.md5.Sum(nil))
	ct := r.Header.Get("Content-Type")
	if ct == "" {
		ct = "binary/octet-stream" // S3's default
	}
	obj := meta.Object{Bucket: bucket, Key: key, Size: size, ETag: etag, ContentType: ct, Modified: now(), Chunks: chunks}
	if err := g.meta.PutObject(obj); err != nil {
		g.metaFailed(w, r, err)
		return
	}
	w.Header().Set("ETag", quote(etag))
	p.echoChecksums(w.Header())
	w.WriteHeader(http.StatusOK)
}

// copyObject makes a new object that points at the same chunks. No data
// moves: content addressing turns a copy into a notebook entry.
func (g *Gateway) copyObject(w http.ResponseWriter, r *http.Request, bucket, key string) {
	srcBucket, srcKey, ok := copySource(r)
	if !ok {
		writeError(w, r, errInvalidArgument)
		return
	}
	if !g.meta.HasBucket(bucket) {
		writeError(w, r, errNoSuchBucket)
		return
	}
	g.gcMu.RLock() // the source's chunks must not be collected mid-copy
	defer g.gcMu.RUnlock()

	o, err := g.meta.GetObject(srcBucket, srcKey)
	if err != nil {
		g.metaFailed(w, r, err)
		return
	}
	o.Bucket, o.Key, o.Modified = bucket, key, now()
	if strings.EqualFold(r.Header.Get("x-amz-metadata-directive"), "REPLACE") {
		if ct := r.Header.Get("Content-Type"); ct != "" {
			o.ContentType = ct
		}
	}
	if err := g.meta.PutObject(o); err != nil {
		g.metaFailed(w, r, err)
		return
	}
	writeXML(w, http.StatusOK, copyObjectResult{LastModified: s3Time(o.Modified), ETag: quote(o.ETag)})
}

// copySource reads the x-amz-copy-source header: "/bucket/key" or
// "bucket/key", URL-encoded, maybe with "?versionId=…".
func copySource(r *http.Request) (bucket, key string, ok bool) {
	src, err := url.PathUnescape(r.Header.Get("x-amz-copy-source"))
	if err != nil {
		return "", "", false
	}
	src, _, _ = strings.Cut(strings.TrimPrefix(src, "/"), "?versionId=")
	bucket, key, ok = strings.Cut(src, "/")
	return bucket, key, ok && key != ""
}

// getObject serves GET and HEAD, including byte ranges. Each chunk is
// fetched into a temp file and its hash checked before a single byte of it
// is sent, so a client never receives corrupt data. While one chunk is
// being sent, the next one is already being fetched.
func (g *Gateway) getObject(w http.ResponseWriter, r *http.Request, bucket, key string) {
	o, err := g.meta.GetObject(bucket, key)
	if err != nil {
		g.metaFailed(w, r, err)
		return
	}
	h := w.Header()
	h.Set("ETag", quote(o.ETag))
	h.Set("Last-Modified", o.Modified.UTC().Format(http.TimeFormat))
	h.Set("Accept-Ranges", "bytes")
	if inm := r.Header.Get("If-None-Match"); inm != "" && (inm == quote(o.ETag) || inm == "*") {
		w.WriteHeader(http.StatusNotModified) // the client's copy is current
		return
	}

	start, end, partial, ok := parseRange(r.Header.Get("Range"), o.Size)
	if !ok {
		h.Set("Content-Range", fmt.Sprintf("bytes */%d", o.Size))
		writeError(w, r, errInvalidRange)
		return
	}
	h.Set("Content-Type", o.ContentType)
	// S3 lets a request override response headers, e.g. to make a browser
	// download a file under a given name.
	q := r.URL.Query()
	for param, header := range map[string]string{
		"response-content-type":        "Content-Type",
		"response-content-disposition": "Content-Disposition",
		"response-cache-control":       "Cache-Control",
	} {
		if v := q.Get(param); v != "" {
			h.Set(header, v)
		}
	}
	h.Set("Content-Length", strconv.FormatInt(end-start+1, 10))
	status := http.StatusOK
	if partial {
		status = http.StatusPartialContent
		h.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, o.Size))
	}
	if r.Method == http.MethodHead {
		w.WriteHeader(status)
		return
	}

	// Which chunks, and which bytes of each, the range needs.
	type piece struct {
		c        meta.Chunk
		from, to int64 // byte offsets inside the chunk, end exclusive
	}
	var pieces []piece
	var off int64
	for _, c := range o.Chunks {
		cStart, cEnd := off, off+c.Size-1
		off += c.Size
		if cEnd < start || cStart > end {
			continue
		}
		pieces = append(pieces, piece{c, max(start, cStart) - cStart, min(end, cEnd) - cStart + 1})
	}

	// A small pipeline: one goroutine fetches chunks in order, at most one
	// ahead of the chunk being sent.
	ctx, cancel := context.WithCancel(r.Context())
	type fetched struct {
		sp  *spooled
		err error
		p   piece
	}
	ready := make(chan fetched, 1)
	go func() {
		defer close(ready)
		for _, p := range pieces {
			sp, err := g.fetchChunk(ctx, p.c, nil)
			select {
			case ready <- fetched{sp, err, p}:
			case <-ctx.Done():
				if sp != nil {
					sp.Close()
				}
				return
			}
			if err != nil {
				return
			}
		}
	}()
	defer func() {
		cancel()
		for f := range ready { // clean up anything fetched but not sent
			if f.sp != nil {
				f.sp.Close()
			}
		}
	}()

	started := false
	for f := range ready {
		if f.err != nil {
			if !started {
				writeError(w, r, errChunksUnavailable)
				return
			}
			// Headers are already sent. Cutting the connection is the only
			// honest signal left: the client sees a short body and retries.
			g.log.Printf("get %s/%s: chunk %s: %v", bucket, key, shortHash(f.p.c.Hash), f.err)
			panic(http.ErrAbortHandler)
		}
		if !started {
			w.WriteHeader(status)
			started = true
		}
		_, err := io.Copy(w, f.sp.section(f.p.from, f.p.to-f.p.from))
		f.sp.Close()
		if err != nil {
			return // the client went away
		}
	}
	if !started {
		w.WriteHeader(status) // an empty object
	}
}

// parseRange reads a "Range: bytes=…" header. It returns the inclusive
// byte range to send and whether it is partial. ok is false when the range
// cannot be satisfied. Forms it cannot use (several ranges) are ignored,
// which HTTP allows: the whole object is sent instead.
func parseRange(h string, size int64) (start, end int64, partial, ok bool) {
	whole := func() (int64, int64, bool, bool) { return 0, size - 1, false, true }
	spec, found := strings.CutPrefix(h, "bytes=")
	if h == "" || !found || strings.Contains(spec, ",") {
		return whole()
	}
	a, b, found := strings.Cut(strings.TrimSpace(spec), "-")
	if !found {
		return whole()
	}
	if a == "" { // "-n": the last n bytes
		n, err := strconv.ParseInt(b, 10, 64)
		if err != nil {
			return whole()
		}
		if n == 0 || size == 0 {
			return 0, 0, false, false
		}
		return max(size-n, 0), size - 1, true, true
	}
	start, err := strconv.ParseInt(a, 10, 64)
	if err != nil {
		return whole()
	}
	end = size - 1
	if b != "" {
		e, err := strconv.ParseInt(b, 10, 64)
		if err != nil || e < start {
			return whole()
		}
		end = min(e, size-1)
	}
	if start >= size {
		return 0, 0, false, false
	}
	return start, end, true, true
}

func (g *Gateway) deleteObject(w http.ResponseWriter, r *http.Request, bucket, key string) {
	if _, err := g.meta.DeleteObject(bucket, key); err != nil {
		g.metaFailed(w, r, err)
		return
	}
	// The chunks stay on the nodes until garbage collection checks that no
	// other object (a copy, or a file with identical pieces) still uses them.
	w.WriteHeader(http.StatusNoContent)
}

// deleteObjects is S3's batch delete (POST /bucket?delete), which
// `aws s3 rm --recursive` uses.
func (g *Gateway) deleteObjects(w http.ResponseWriter, r *http.Request, bucket string) {
	if !g.meta.HasBucket(bucket) {
		writeError(w, r, errNoSuchBucket)
		return
	}
	var req deleteRequest
	if e := readXMLBody(r, &req); e != nil {
		writeError(w, r, *e)
		return
	}
	var res deleteResult
	for _, o := range req.Objects {
		if _, err := g.meta.DeleteObject(bucket, o.Key); err != nil {
			res.Errors = append(res.Errors, deleteErrorXML{Key: o.Key, Code: "InternalError", Message: err.Error()})
			continue
		}
		if !req.Quiet {
			res.Deleted = append(res.Deleted, struct {
				Key string `xml:"Key"`
			}{o.Key})
		}
	}
	writeXML(w, http.StatusOK, res)
}

// readXMLBody decodes a small XML request body (at most 2 MB), checking
// any checksums the client sent with it.
func readXMLBody(r *http.Request, v any) *s3Error {
	p, e := newPayload(r)
	if e != nil {
		return e
	}
	b, err := io.ReadAll(io.LimitReader(p.r, 2<<20))
	if err != nil {
		return &errIncompleteBody
	}
	if e := p.verify(int64(len(b)), r); e != nil {
		return e
	}
	if xml.Unmarshal(b, v) != nil {
		return &errMalformedXML
	}
	return nil
}

// ---- error mapping ----

func (g *Gateway) metaFailed(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, meta.ErrNoSuchBucket):
		writeError(w, r, errNoSuchBucket)
	case errors.Is(err, meta.ErrNoSuchKey):
		writeError(w, r, errNoSuchKey)
	case errors.Is(err, meta.ErrNoSuchUpload):
		writeError(w, r, errNoSuchUpload)
	default:
		g.internal(w, r, err)
	}
}

// storeFailed explains why storing a body failed: the client's upload
// broke, the nodes were full, or too few nodes answered.
func (g *Gateway) storeFailed(w http.ResponseWriter, r *http.Request, p *payload, err error) {
	switch {
	case r.Context().Err() != nil:
		return // the client hung up; nobody is listening
	case p.readErr != nil:
		writeError(w, r, errIncompleteBody)
	case errors.Is(err, errFull):
		writeError(w, r, errStorageFull)
	case errors.Is(err, errQuorum):
		g.log.Printf("%s %s: %v", r.Method, r.URL.Path, err)
		writeError(w, r, errNoQuorum)
	case errors.Is(err, context.Canceled):
		return
	default:
		g.internal(w, r, err)
	}
}

func (g *Gateway) internal(w http.ResponseWriter, r *http.Request, err error) {
	g.log.Printf("%s %s: %v", r.Method, r.URL.Path, err)
	writeError(w, r, errInternal)
}
