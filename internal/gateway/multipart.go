package gateway

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/lightyagami2109/coffer/internal/meta"
)

// Multipart upload, as in S3: a big file is sent as numbered parts (the
// AWS CLI uses 8 MB parts, several in parallel), then "completed" into one
// object. Each part is stored as chunks right away; completing only joins
// the parts' chunk lists in the notebook, so no data is copied again.

func (g *Gateway) createUpload(w http.ResponseWriter, r *http.Request, bucket, key string) {
	ct := r.Header.Get("Content-Type")
	if ct == "" {
		ct = "binary/octet-stream"
	}
	u := meta.Upload{ID: randomID(16), Bucket: bucket, Key: key, ContentType: ct, Created: now()}
	if err := g.meta.CreateUpload(u); err != nil {
		g.metaFailed(w, r, err)
		return
	}
	writeXML(w, http.StatusOK, initiateUploadResult{Bucket: bucket, Key: key, UploadID: u.ID})
}

// upload finds the upload a request names and checks it belongs to the
// same bucket and key.
func (g *Gateway) upload(w http.ResponseWriter, r *http.Request, bucket, key string) (meta.Upload, bool) {
	u, err := g.meta.Upload(r.URL.Query().Get("uploadId"))
	if err != nil || u.Bucket != bucket || u.Key != key {
		writeError(w, r, errNoSuchUpload)
		return meta.Upload{}, false
	}
	return u, true
}

func (g *Gateway) uploadPart(w http.ResponseWriter, r *http.Request, bucket, key string) {
	n, err := strconv.Atoi(r.URL.Query().Get("partNumber"))
	if err != nil || n < 1 || n > 10000 {
		writeError(w, r, errInvalidArgument)
		return
	}
	u, ok := g.upload(w, r, bucket, key)
	if !ok {
		return
	}
	g.gcMu.RLock()
	defer g.gcMu.RUnlock()
	if r.Header.Get("x-amz-copy-source") != "" {
		g.uploadPartCopy(w, r, u, n)
		return
	}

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
		writeError(w, r, *e)
		return
	}
	etag := hex.EncodeToString(p.md5.Sum(nil))
	part := meta.Part{Number: n, ETag: etag, Size: size, Modified: now(), Chunks: chunks}
	if err := g.meta.PutPart(u.ID, part); err != nil {
		g.metaFailed(w, r, err) // e.g. aborted while this part was uploading
		return
	}
	w.Header().Set("ETag", quote(etag))
	p.echoChecksums(w.Header())
	w.WriteHeader(http.StatusOK)
}

func (g *Gateway) completeUpload(w http.ResponseWriter, r *http.Request, bucket, key string) {
	u, ok := g.upload(w, r, bucket, key)
	if !ok {
		return
	}
	var req completeUploadRequest
	if e := readXMLBody(r, &req); e != nil {
		writeError(w, r, *e)
		return
	}
	if len(req.Parts) == 0 {
		writeError(w, r, errMalformedXML)
		return
	}

	// S3's multipart ETag: the MD5 of all the parts' MD5s, then "-<count>".
	etagHash := md5.New()
	var chunks []meta.Chunk
	var size int64
	prev := 0
	for i, cp := range req.Parts {
		if cp.PartNumber <= prev {
			writeError(w, r, errInvalidPartOrder)
			return
		}
		prev = cp.PartNumber
		part, ok := u.Parts[cp.PartNumber]
		if !ok || strings.Trim(cp.ETag, `"`) != part.ETag {
			writeError(w, r, errInvalidPart)
			return
		}
		if i < len(req.Parts)-1 && part.Size < g.cfg.MinPartSize {
			writeError(w, r, errEntityTooSmall)
			return
		}
		raw, _ := hex.DecodeString(part.ETag)
		etagHash.Write(raw)
		chunks = append(chunks, part.Chunks...)
		size += part.Size
	}
	etag := fmt.Sprintf("%s-%d", hex.EncodeToString(etagHash.Sum(nil)), len(req.Parts))

	obj := meta.Object{Bucket: bucket, Key: key, Size: size, ETag: etag, ContentType: u.ContentType, Modified: now(), Chunks: chunks}
	g.gcMu.RLock()
	err := g.meta.CompleteUpload(u.ID, obj)
	g.gcMu.RUnlock()
	if err != nil {
		g.metaFailed(w, r, err)
		return
	}
	// Parts that were uploaded but left out of the list are now garbage.
	writeXML(w, http.StatusOK, completeUploadResult{
		Location: "/" + bucket + "/" + key, Bucket: bucket, Key: key, ETag: quote(etag),
	})
}

func (g *Gateway) abortUpload(w http.ResponseWriter, r *http.Request, bucket, key string) {
	u, ok := g.upload(w, r, bucket, key)
	if !ok {
		return
	}
	if err := g.meta.AbortUpload(u.ID); err != nil && !errors.Is(err, meta.ErrNoSuchUpload) {
		g.internal(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// uploadPartCopy fills a part with a byte range of an existing object
// (UploadPartCopy). The AWS CLI uses it to copy objects larger than 8 MB.
// Whole chunks inside the range are reused as they are; only a chunk cut
// by the edge of the range is read and stored again. With 8 MB parts and
// 8 MB chunks, the edges line up and the copy moves no data at all.
func (g *Gateway) uploadPartCopy(w http.ResponseWriter, r *http.Request, u meta.Upload, n int) {
	srcBucket, srcKey, ok := copySource(r)
	if !ok {
		writeError(w, r, errInvalidArgument)
		return
	}
	src, err := g.meta.GetObject(srcBucket, srcKey)
	if err != nil {
		g.metaFailed(w, r, err)
		return
	}
	start, end := int64(0), src.Size-1
	if h := r.Header.Get("x-amz-copy-source-range"); h != "" {
		s, e, partial, ok := parseRange(h, src.Size)
		if !ok || !partial {
			writeError(w, r, errInvalidArgument)
			return
		}
		start, end = s, e
	}

	chunks, err := g.sliceChunks(r.Context(), src, start, end)
	if err != nil {
		if errors.Is(err, errUnavailable) {
			writeError(w, r, errChunksUnavailable)
		} else {
			g.storeFailed(w, r, &payload{}, err)
		}
		return
	}
	// A part's ETag only has to identify the part; for a copied part it is
	// the MD5 of its chunk hashes, so no bytes need to be read.
	h := md5.New()
	var size int64
	for _, c := range chunks {
		h.Write([]byte(c.Hash))
		size += c.Size
	}
	etag := hex.EncodeToString(h.Sum(nil))
	part := meta.Part{Number: n, ETag: etag, Size: size, Modified: now(), Chunks: chunks}
	if err := g.meta.PutPart(u.ID, part); err != nil {
		g.metaFailed(w, r, err)
		return
	}
	writeXML(w, http.StatusOK, copyPartResult{LastModified: s3Time(part.Modified), ETag: quote(etag)})
}

// sliceChunks returns chunks holding exactly bytes start..end (inclusive)
// of object o.
func (g *Gateway) sliceChunks(ctx context.Context, o meta.Object, start, end int64) ([]meta.Chunk, error) {
	var out []meta.Chunk
	var off int64
	for _, c := range o.Chunks {
		cStart, cEnd := off, off+c.Size-1
		off += c.Size
		if cEnd < start || cStart > end {
			continue
		}
		if cStart >= start && cEnd <= end {
			out = append(out, c) // the whole chunk: reuse it
			continue
		}
		sp, err := g.fetchChunk(ctx, c, nil)
		if err != nil {
			return nil, err
		}
		from, to := max(start, cStart)-cStart, min(end, cEnd)-cStart+1
		piece, err := g.storeChunk(ctx, sp.section(from, to-from))
		sp.Close()
		if err != nil {
			return nil, err
		}
		out = append(out, piece)
	}
	return out, nil
}
