package gateway

import (
	"bytes"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"hash/crc32"
	"hash/crc64"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lightyagami2109/coffer/internal/console"
	"github.com/lightyagami2109/coffer/internal/meta"
	"github.com/lightyagami2109/coffer/internal/node"
	"github.com/lightyagami2109/coffer/internal/storage"
)

// ---- a whole cluster in one test process ----

// testNode is a real storage node whose disk can be swapped and which can
// be "switched off" (it then drops every connection, like a dead machine).
type testNode struct {
	url     string
	dir     string
	disk    *storage.Disk
	server  *node.Server
	handler atomic.Value // http.Handler
	down    atomic.Bool
}

func (n *testNode) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if n.down.Load() {
		panic(http.ErrAbortHandler) // connection dropped, no response
	}
	n.handler.Load().(http.Handler).ServeHTTP(w, r)
}

// wipe replaces the node's disk with a new, empty one: a replaced drive.
func (n *testNode) wipe(t *testing.T, opts storage.Options) {
	n.dir = t.TempDir()
	d, err := storage.NewDisk(n.dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	n.disk, n.server = d, node.NewServer(d, nil)
	n.handler.Store(n.server.Handler())
}

func (n *testNode) chunkPath(h string) string { return filepath.Join(n.dir, "chunks", h[:2], h) }

type cluster struct {
	t       *testing.T
	gw      *Gateway
	srv     *httptest.Server
	nodes   []*testNode
	store   *meta.Store
	metaDir string
	tempDir string
}

func newCluster(t *testing.T, opts storage.Options) *cluster {
	t.Helper()
	c := &cluster{t: t, metaDir: t.TempDir()}
	var urls []string
	for range 3 {
		n := &testNode{}
		n.wipe(t, opts)
		s := httptest.NewServer(n)
		t.Cleanup(s.Close)
		n.url = s.URL
		c.nodes = append(c.nodes, n)
		urls = append(urls, s.URL)
	}
	c.start(urls)
	return c
}

func (c *cluster) start(urls []string) {
	store, err := meta.Open(c.metaDir)
	if err != nil {
		c.t.Fatal(err)
	}
	c.tempDir = c.t.TempDir()
	gw, err := New(Config{
		Nodes: urls, Replicas: 3, WriteQuorum: 2,
		ChunkSize: 1024, MinPartSize: 2048, // tiny, so tests span many chunks
		TempDir: c.tempDir, Meta: store, Domain: "localhost",
		LocalOnly: true, Console: console.Handler(),
	})
	if err != nil {
		c.t.Fatal(err)
	}
	c.gw, c.store = gw, store
	c.srv = httptest.NewServer(gw)
	c.t.Cleanup(c.srv.Close)
}

// restartGateway closes the notebook and starts a fresh gateway on it,
// as after a reboot.
func (c *cluster) restartGateway() {
	c.srv.Close()
	if err := c.store.Close(); err != nil {
		c.t.Fatal(err)
	}
	var urls []string
	for _, n := range c.nodes {
		urls = append(urls, n.url)
	}
	c.start(urls)
}

type result struct {
	status int
	header http.Header
	body   []byte
}

func (r result) code() string { // the S3 error code, if any
	var e struct {
		Code string `xml:"Code"`
	}
	xml.Unmarshal(r.body, &e)
	return e.Code
}

func (c *cluster) do(method, path string, body []byte, hdr ...string) result {
	c.t.Helper()
	req, _ := http.NewRequest(method, c.srv.URL+path, bytes.NewReader(body))
	if body == nil {
		req.Body = nil
	}
	for i := 0; i+1 < len(hdr); i += 2 {
		if strings.EqualFold(hdr[i], "Host") {
			req.Host = hdr[i+1]
			continue
		}
		req.Header.Set(hdr[i], hdr[i+1])
	}
	resp, err := c.srv.Client().Do(req)
	if err != nil {
		c.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return result{resp.StatusCode, resp.Header, b}
}

func (c *cluster) must(want int, r result) result {
	c.t.Helper()
	if r.status != want {
		c.t.Fatalf("status %d, want %d; body: %s", r.status, want, r.body)
	}
	return r
}

func (c *cluster) repair() RepairReport {
	c.t.Helper()
	rep, err := c.gw.Repair(c.t.Context())
	if err != nil {
		c.t.Fatal(err)
	}
	return rep
}

// chunksOn counts chunk files a node holds.
func chunksOn(n *testNode) int { return n.disk.Stats().Chunks }

func randomBytes(n int, seed uint64) []byte {
	b := make([]byte, n)
	r := rand.NewChaCha8([32]byte{byte(seed), byte(seed >> 8)})
	r.Read(b)
	return b
}

func md5hex(b []byte) string {
	s := md5.Sum(b)
	return hex.EncodeToString(s[:])
}

// ---- tests ----

func TestBuckets(t *testing.T) {
	c := newCluster(t, storage.Options{})
	c.must(200, c.do("PUT", "/photos", nil))
	if r := c.do("PUT", "/photos", nil); r.status != 409 || r.code() != "BucketAlreadyOwnedByYou" {
		t.Errorf("duplicate bucket: %d %s", r.status, r.code())
	}
	if r := c.do("PUT", "/Bad_Name", nil); r.code() != "InvalidBucketName" {
		t.Errorf("bad name: %d %s", r.status, r.code())
	}
	c.must(200, c.do("HEAD", "/photos", nil))
	c.must(404, c.do("HEAD", "/missing", nil))

	r := c.must(200, c.do("GET", "/", nil))
	if !bytes.Contains(r.body, []byte("<Name>photos</Name>")) {
		t.Errorf("ListBuckets: %s", r.body)
	}
	c.must(200, c.do("PUT", "/photos/a.txt", []byte("x")))
	if r := c.do("DELETE", "/photos", nil); r.code() != "BucketNotEmpty" {
		t.Errorf("delete non-empty: %d %s", r.status, r.code())
	}
	c.must(204, c.do("DELETE", "/photos/a.txt", nil))
	c.must(204, c.do("DELETE", "/photos", nil))
	if r := c.do("DELETE", "/photos", nil); r.code() != "NoSuchBucket" {
		t.Errorf("delete missing: %d %s", r.status, r.code())
	}
}

func TestPutGetHead(t *testing.T) {
	c := newCluster(t, storage.Options{})
	c.must(200, c.do("PUT", "/bkt", nil))
	data := randomBytes(10_000, 1) // 10 chunks of 1 KB (the last is shorter)

	r := c.must(200, c.do("PUT", "/bkt/dir/file.bin", data, "Content-Type", "video/mp4"))
	if r.header.Get("ETag") != quote(md5hex(data)) {
		t.Errorf("ETag %s, want the MD5 %s", r.header.Get("ETag"), md5hex(data))
	}

	got := c.must(200, c.do("GET", "/bkt/dir/file.bin", nil))
	if !bytes.Equal(got.body, data) {
		t.Fatal("downloaded bytes differ from uploaded bytes")
	}
	if got.header.Get("Content-Type") != "video/mp4" {
		t.Errorf("Content-Type = %q", got.header.Get("Content-Type"))
	}

	h := c.must(200, c.do("HEAD", "/bkt/dir/file.bin", nil))
	if h.header.Get("Content-Length") != "10000" || len(h.body) != 0 {
		t.Errorf("HEAD: length %s, body %d bytes", h.header.Get("Content-Length"), len(h.body))
	}

	for i, n := range c.nodes { // 10 distinct chunks, 3 copies each
		if got := chunksOn(n); got != 10 {
			t.Errorf("node %d holds %d chunks, want 10", i, got)
		}
	}
	if r := c.do("GET", "/bkt/nope", nil); r.status != 404 || r.code() != "NoSuchKey" {
		t.Errorf("missing key: %d %s", r.status, r.code())
	}
	if r := c.do("PUT", "/nobucket/k", []byte("x")); r.code() != "NoSuchBucket" {
		t.Errorf("put into missing bucket: %s", r.code())
	}
}

func TestEmptyObject(t *testing.T) {
	c := newCluster(t, storage.Options{})
	c.must(200, c.do("PUT", "/bkt", nil))
	c.must(200, c.do("PUT", "/bkt/empty", []byte{}))
	r := c.must(200, c.do("GET", "/bkt/empty", nil))
	if len(r.body) != 0 || r.header.Get("ETag") != quote(md5hex(nil)) {
		t.Errorf("empty object: %d bytes, etag %s", len(r.body), r.header.Get("ETag"))
	}
}

func TestRanges(t *testing.T) {
	c := newCluster(t, storage.Options{})
	c.must(200, c.do("PUT", "/bkt", nil))
	data := randomBytes(10_000, 2)
	c.must(200, c.do("PUT", "/bkt/f", data))

	cases := []struct {
		hdr        string
		start, end int // inclusive
	}{
		{"bytes=0-99", 0, 99},
		{"bytes=1000-2999", 1000, 2999}, // crosses chunk boundaries
		{"bytes=1023-1024", 1023, 1024}, // exactly across one boundary
		{"bytes=9000-", 9000, 9999},
		{"bytes=-500", 9500, 9999},
		{"bytes=9990-20000", 9990, 9999}, // end past the object: clipped
	}
	for _, tc := range cases {
		r := c.must(206, c.do("GET", "/bkt/f", nil, "Range", tc.hdr))
		if !bytes.Equal(r.body, data[tc.start:tc.end+1]) {
			t.Errorf("%s: wrong bytes", tc.hdr)
		}
		want := fmt.Sprintf("bytes %d-%d/10000", tc.start, tc.end)
		if r.header.Get("Content-Range") != want {
			t.Errorf("%s: Content-Range %q, want %q", tc.hdr, r.header.Get("Content-Range"), want)
		}
	}
	if r := c.do("GET", "/bkt/f", nil, "Range", "bytes=10000-"); r.status != 416 {
		t.Errorf("range past the end: %d", r.status)
	}
	if r := c.do("GET", "/bkt/f", nil, "Range", "bytes=0-1,5-6"); r.status != 200 || len(r.body) != 10000 {
		t.Errorf("multi-range should fall back to the whole object: %d, %d bytes", r.status, len(r.body))
	}
}

type listResult struct {
	Contents []struct {
		Key string `xml:"Key"`
	} `xml:"Contents"`
	CommonPrefixes []struct {
		Prefix string `xml:"Prefix"`
	} `xml:"CommonPrefixes"`
	IsTruncated           bool   `xml:"IsTruncated"`
	NextContinuationToken string `xml:"NextContinuationToken"`
	NextMarker            string `xml:"NextMarker"`
	KeyCount              int    `xml:"KeyCount"`
}

func (c *cluster) list(query string) listResult {
	c.t.Helper()
	var res listResult
	r := c.must(200, c.do("GET", "/bkt?"+query, nil))
	if err := xml.Unmarshal(r.body, &res); err != nil {
		c.t.Fatal(err)
	}
	return res
}

func TestListObjects(t *testing.T) {
	c := newCluster(t, storage.Options{})
	c.must(200, c.do("PUT", "/bkt", nil))
	for _, k := range []string{"a/1", "a/2", "a/x/3", "b/1", "c", "d e"} {
		c.must(200, c.do("PUT", "/bkt/"+strings.ReplaceAll(k, " ", "%20"), []byte(k)))
	}

	res := c.list("list-type=2&delimiter=/")
	var got []string
	for _, p := range res.CommonPrefixes {
		got = append(got, p.Prefix)
	}
	for _, o := range res.Contents {
		got = append(got, o.Key)
	}
	if strings.Join(got, ",") != "a/,b/,c,d e" || res.KeyCount != 4 {
		t.Errorf("delimiter listing = %v (KeyCount %d)", got, res.KeyCount)
	}

	res = c.list("list-type=2&prefix=a/&delimiter=/")
	if len(res.Contents) != 2 || len(res.CommonPrefixes) != 1 || res.CommonPrefixes[0].Prefix != "a/x/" {
		t.Errorf("prefix a/ = %+v", res)
	}

	// Page through everything one key at a time.
	var all []string
	token := ""
	for page := 0; page < 20; page++ {
		q := "list-type=2&max-keys=1"
		if token != "" {
			q += "&continuation-token=" + token
		}
		res := c.list(q)
		for _, o := range res.Contents {
			all = append(all, o.Key)
		}
		if !res.IsTruncated {
			break
		}
		token = res.NextContinuationToken
	}
	if strings.Join(all, ",") != "a/1,a/2,a/x/3,b/1,c,d e" {
		t.Errorf("paged listing = %v", all)
	}

	// Paging with a delimiter must not repeat a folder on the next page.
	var seen []string
	token = ""
	for page := 0; page < 20; page++ {
		q := "list-type=2&max-keys=1&delimiter=/"
		if token != "" {
			q += "&continuation-token=" + token
		}
		res := c.list(q)
		for _, p := range res.CommonPrefixes {
			seen = append(seen, p.Prefix)
		}
		for _, o := range res.Contents {
			seen = append(seen, o.Key)
		}
		if !res.IsTruncated {
			break
		}
		token = res.NextContinuationToken
	}
	if strings.Join(seen, ",") != "a/,b/,c,d e" {
		t.Errorf("paged listing with delimiter = %v", seen)
	}

	// ListObjects version 1, with url encoding.
	res = c.list("prefix=d&encoding-type=url")
	if len(res.Contents) != 1 || res.Contents[0].Key != "d+e" {
		t.Errorf("v1 url-encoded = %+v", res.Contents)
	}
}

func TestCopyIsFree(t *testing.T) {
	c := newCluster(t, storage.Options{})
	c.must(200, c.do("PUT", "/bkt", nil))
	data := randomBytes(5000, 3)
	c.must(200, c.do("PUT", "/bkt/orig", data))
	before := chunksOn(c.nodes[0])

	r := c.must(200, c.do("PUT", "/bkt/copy", nil, "x-amz-copy-source", "/bkt/orig"))
	if !bytes.Contains(r.body, []byte(md5hex(data))) {
		t.Errorf("CopyObjectResult: %s", r.body)
	}
	if got := c.must(200, c.do("GET", "/bkt/copy", nil)); !bytes.Equal(got.body, data) {
		t.Fatal("copy has different bytes")
	}
	if after := chunksOn(c.nodes[0]); after != before {
		t.Errorf("copy stored new chunks: %d -> %d", before, after)
	}
}

func TestDeleteAndGarbageCollection(t *testing.T) {
	c := newCluster(t, storage.Options{})
	c.must(200, c.do("PUT", "/bkt", nil))
	data := randomBytes(4000, 4)
	c.must(200, c.do("PUT", "/bkt/one", data))
	c.must(200, c.do("PUT", "/bkt/two", data)) // same bytes: deduplicated
	if n := chunksOn(c.nodes[0]); n != 4 {
		t.Fatalf("dedup: node holds %d chunks, want 4", n)
	}

	c.must(204, c.do("DELETE", "/bkt/one", nil))
	if rep := c.repair(); rep.GarbageDeleted != 0 {
		t.Fatalf("GC deleted chunks still used by /b/two: %+v", rep)
	}
	if got := c.must(200, c.do("GET", "/bkt/two", nil)); !bytes.Equal(got.body, data) {
		t.Fatal("shared chunks were damaged")
	}

	c.must(204, c.do("DELETE", "/bkt/two", nil))
	rep := c.repair()
	if rep.GarbageDeleted != 12 { // 4 chunks x 3 copies
		t.Errorf("GC deleted %d copies, want 12: %+v", rep.GarbageDeleted, rep)
	}
	for i, n := range c.nodes {
		if chunksOn(n) != 0 {
			t.Errorf("node %d still holds %d chunks", i, chunksOn(n))
		}
	}
	if len(c.store.AllLocations()) != 0 {
		t.Error("notebook still lists deleted chunks")
	}
}

func TestBatchDelete(t *testing.T) {
	c := newCluster(t, storage.Options{})
	c.must(200, c.do("PUT", "/bkt", nil))
	c.must(200, c.do("PUT", "/bkt/x", []byte("1")))
	c.must(200, c.do("PUT", "/bkt/y", []byte("2")))
	body := []byte(`<Delete><Object><Key>x</Key></Object><Object><Key>y</Key></Object><Object><Key>never</Key></Object></Delete>`)
	r := c.must(200, c.do("POST", "/bkt?delete", body))
	if bytes.Count(r.body, []byte("<Deleted>")) != 3 {
		t.Errorf("DeleteResult: %s", r.body)
	}
	if res := c.list("list-type=2"); len(res.Contents) != 0 {
		t.Errorf("objects left: %+v", res.Contents)
	}
}

func TestMultipartUpload(t *testing.T) {
	c := newCluster(t, storage.Options{})
	c.must(200, c.do("PUT", "/bkt", nil))

	start := func() string {
		r := c.must(200, c.do("POST", "/bkt/big?uploads", nil))
		var res struct {
			UploadID string `xml:"UploadId"`
		}
		xml.Unmarshal(r.body, &res)
		return res.UploadID
	}
	part := func(id string, n int, data []byte) string {
		r := c.must(200, c.do("PUT", fmt.Sprintf("/bkt/big?partNumber=%d&uploadId=%s", n, id), data))
		return r.header.Get("ETag")
	}
	complete := func(id string, etags ...string) result {
		var b strings.Builder
		b.WriteString(`<CompleteMultipartUpload xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
		for i, e := range etags {
			fmt.Fprintf(&b, "<Part><PartNumber>%d</PartNumber><ETag>%s</ETag></Part>", i+1, e)
		}
		b.WriteString("</CompleteMultipartUpload>")
		return c.do("POST", "/bkt/big?uploadId="+id, []byte(b.String()))
	}

	p1, p2, p3 := randomBytes(3000, 5), randomBytes(3000, 6), randomBytes(500, 7)
	id := start()
	e3 := part(id, 3, p3) // parts can arrive in any order
	e1 := part(id, 1, p1)
	e2 := part(id, 2, p2)

	if r := complete(id, e1, `"wrong"`, e3); r.code() != "InvalidPart" {
		t.Errorf("wrong ETag: %s", r.code())
	}
	r := c.must(200, complete(id, e1, e2, e3))
	sum := md5.New()
	for _, p := range [][]byte{p1, p2, p3} {
		s := md5.Sum(p)
		sum.Write(s[:])
	}
	wantETag := quote(hex.EncodeToString(sum.Sum(nil)) + "-3")
	var done struct {
		ETag string `xml:"ETag"`
	}
	xml.Unmarshal(r.body, &done)
	if done.ETag != wantETag {
		t.Errorf("multipart ETag: %s, want %s", done.ETag, wantETag)
	}
	got := c.must(200, c.do("GET", "/bkt/big", nil))
	if !bytes.Equal(got.body, append(append(append([]byte{}, p1...), p2...), p3...)) {
		t.Fatal("completed object has the wrong bytes")
	}
	if r := complete(id, e1, e2, e3); r.code() != "NoSuchUpload" {
		t.Errorf("completing twice: %s", r.code())
	}

	// A part below the minimum size (except the last) is rejected.
	id2 := start()
	s1 := part(id2, 1, []byte("tiny"))
	s2 := part(id2, 2, p3)
	if r := complete(id2, s1, s2); r.code() != "EntityTooSmall" {
		t.Errorf("small part: %s", r.code())
	}
	// Aborting drops the upload; its parts become garbage.
	c.must(204, c.do("DELETE", "/bkt/big?uploadId="+id2, nil))
	if r := c.do("PUT", "/bkt/big?partNumber=3&uploadId="+id2, []byte("x")); r.code() != "NoSuchUpload" {
		t.Errorf("part after abort: %s", r.code())
	}
	c.repair()
	if refs := len(c.store.Referenced()); chunksOn(c.nodes[0]) != refs {
		t.Errorf("after GC node holds %d chunks, %d are referenced", chunksOn(c.nodes[0]), refs)
	}
}

func TestReadsSurviveANodeFailure(t *testing.T) {
	c := newCluster(t, storage.Options{})
	c.must(200, c.do("PUT", "/bkt", nil))
	data := randomBytes(6000, 8)
	c.must(200, c.do("PUT", "/bkt/f", data))

	for i := range c.nodes {
		c.nodes[i].down.Store(true) // any single node may die...
		got := c.must(200, c.do("GET", "/bkt/f", nil))
		if !bytes.Equal(got.body, data) {
			t.Fatalf("with node %d down: wrong bytes", i)
		}
		c.nodes[i].down.Store(false)
	}
	c.nodes[0].down.Store(true)
	c.nodes[1].down.Store(true) // ...and even two at once, with 3 copies
	if got := c.must(200, c.do("GET", "/bkt/f", nil)); !bytes.Equal(got.body, data) {
		t.Fatal("with two nodes down: wrong bytes")
	}
}

func TestWriteWithANodeDownThenRepair(t *testing.T) {
	c := newCluster(t, storage.Options{})
	c.must(200, c.do("PUT", "/bkt", nil))
	c.nodes[2].down.Store(true)

	data := randomBytes(3000, 9)
	c.must(200, c.do("PUT", "/bkt/f", data)) // 2 of 3 copies: meets the quorum
	if st := c.gw.Status(c.t.Context()); st.UnderReplicated != 3 || st.Nodes[2].Up {
		t.Fatalf("status = %+v", st)
	}
	rep := c.repair()
	if len(rep.NodesDown) != 1 || len(rep.Unavailable) != 0 || rep.StillUnderReplicated != 3 {
		t.Errorf("repair while down: %+v", rep)
	}

	c.nodes[2].down.Store(false) // the node comes back
	rep = c.repair()
	if rep.CopiesMade != 3 || rep.StillUnderReplicated != 0 {
		t.Errorf("repair after return: %+v", rep)
	}
	if chunksOn(c.nodes[2]) != 3 {
		t.Errorf("returned node holds %d chunks, want 3", chunksOn(c.nodes[2]))
	}

	// With two nodes down the quorum cannot be met: the upload is refused.
	c.nodes[0].down.Store(true)
	c.nodes[1].down.Store(true)
	// (New bytes: re-uploading known bytes would succeed, because every
	// chunk already has its copies. That is deduplication at work.)
	if r := c.do("PUT", "/bkt/g", randomBytes(3000, 99)); r.status != 503 {
		t.Errorf("upload with 2 of 3 nodes down: %d %s", r.status, r.body)
	}
	c.nodes[0].down.Store(false)
	c.nodes[1].down.Store(false)
	if rep := c.repair(); rep.GarbageDeleted == 0 {
		t.Errorf("the refused upload's lone copies should be garbage: %+v", rep)
	}
}

func TestWipedNodeIsRefilled(t *testing.T) {
	c := newCluster(t, storage.Options{})
	c.must(200, c.do("PUT", "/bkt", nil))
	c.must(200, c.do("PUT", "/bkt/f", randomBytes(8000, 10)))

	c.nodes[1].wipe(t, storage.Options{}) // the drive was replaced
	rep := c.repair()
	if rep.CopiesMissing != 8 || rep.CopiesMade != 8 {
		t.Errorf("repair of a wiped node: %+v", rep)
	}
	if chunksOn(c.nodes[1]) != 8 {
		t.Errorf("wiped node holds %d chunks, want 8", chunksOn(c.nodes[1]))
	}
}

func TestBitRotIsHealed(t *testing.T) {
	c := newCluster(t, storage.Options{})
	c.must(200, c.do("PUT", "/bkt", nil))
	data := randomBytes(2048, 11) // two chunks
	c.must(200, c.do("PUT", "/bkt/f", data))
	obj, _ := c.store.GetObject("bkt", "f")
	h := obj.Chunks[0].Hash

	// Rot the first chunk on two of the three nodes (same length, new bytes).
	for _, n := range c.nodes[:2] {
		b, _ := os.ReadFile(n.chunkPath(h))
		b[100] ^= 0xff
		os.WriteFile(n.chunkPath(h), b, 0o644)
	}
	// Reads still return the right bytes: bad copies fail the hash check.
	if got := c.must(200, c.do("GET", "/bkt/f", nil)); !bytes.Equal(got.body, data) {
		t.Fatal("served corrupt data")
	}

	// Each node's scrubber finds and deletes its rotten copy...
	for _, n := range c.nodes {
		n.server.Scrub()
	}
	// ...and repair restores them from the healthy one.
	rep := c.repair()
	if rep.CopiesMade != 2 {
		t.Errorf("repair after rot: %+v", rep)
	}
	want := sha256.Sum256(data[:1024])
	for i, n := range c.nodes {
		b, err := os.ReadFile(n.chunkPath(h))
		if err != nil || sha256.Sum256(b) != want {
			t.Errorf("node %d: chunk not healed (%v)", i, err)
		}
	}
}

func TestFullNodesRefuseUploads(t *testing.T) {
	c := newCluster(t, storage.Options{Limit: 2000})
	c.must(200, c.do("PUT", "/bkt", nil))
	c.must(200, c.do("PUT", "/bkt/fits", randomBytes(1500, 12)))
	r := c.do("PUT", "/bkt/too-big", randomBytes(3000, 13))
	if r.status != 507 || r.code() != "InsufficientStorage" {
		t.Errorf("upload to full nodes: %d %s", r.status, r.code())
	}
}

func TestNotebookSurvivesRestart(t *testing.T) {
	c := newCluster(t, storage.Options{})
	c.must(200, c.do("PUT", "/bkt", nil))
	data := randomBytes(5000, 14)
	c.must(200, c.do("PUT", "/bkt/f", data))
	c.restartGateway()
	if got := c.must(200, c.do("GET", "/bkt/f", nil)); !bytes.Equal(got.body, data) {
		t.Fatal("object lost across a gateway restart")
	}
}

func TestVirtualHostedStyle(t *testing.T) {
	c := newCluster(t, storage.Options{})
	c.must(200, c.do("PUT", "/", nil, "Host", "photos.localhost"))
	c.must(200, c.do("PUT", "/cat.jpg", []byte("meow"), "Host", "photos.localhost:9000"))
	if got := c.must(200, c.do("GET", "/photos/cat.jpg", nil)); string(got.body) != "meow" {
		t.Errorf("path-style read of a virtual-hosted write: %q", got.body)
	}
}

// awsChunked frames data the way newer AWS clients do, with a trailing
// checksum.
func awsChunked(data []byte, chunk int, trailer string) []byte {
	var b bytes.Buffer
	for len(data) > 0 {
		n := min(chunk, len(data))
		fmt.Fprintf(&b, "%x;chunk-signature=%064d\r\n", n, 0)
		b.Write(data[:n])
		b.WriteString("\r\n")
		data = data[n:]
	}
	b.WriteString("0\r\n")
	if trailer != "" {
		b.WriteString(trailer + "\r\n")
	}
	b.WriteString("\r\n")
	return b.Bytes()
}

func TestChecksumsAndAWSChunked(t *testing.T) {
	c := newCluster(t, storage.Options{})
	c.must(200, c.do("PUT", "/bkt", nil))
	data := randomBytes(5000, 15)
	crc := crc32.ChecksumIEEE(data)
	good := base64.StdEncoding.EncodeToString([]byte{byte(crc >> 24), byte(crc >> 16), byte(crc >> 8), byte(crc)})

	body := awsChunked(data, 2048, "x-amz-checksum-crc32:"+good)
	hdr := []string{
		"Content-Encoding", "aws-chunked",
		"x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
		"x-amz-decoded-content-length", "5000",
		"x-amz-trailer", "x-amz-checksum-crc32",
	}
	r := c.must(200, c.do("PUT", "/bkt/chunked", body, hdr...))
	if r.header.Get("x-amz-checksum-crc32") != good {
		t.Errorf("verified checksum not echoed: %q", r.header.Get("x-amz-checksum-crc32"))
	}
	if got := c.must(200, c.do("GET", "/bkt/chunked", nil)); !bytes.Equal(got.body, data) {
		t.Fatal("aws-chunked framing leaked into the stored bytes")
	}

	bad := awsChunked(data, 2048, "x-amz-checksum-crc32:AAAAAA==")
	if r := c.do("PUT", "/bkt/bad", bad, hdr...); r.code() != "BadDigest" {
		t.Errorf("wrong trailer checksum: %d %s", r.status, r.code())
	}
	if r := c.do("PUT", "/bkt/bad", data, "Content-MD5", "AAAAAAAAAAAAAAAAAAAAAA=="); r.code() != "BadDigest" {
		t.Errorf("wrong Content-MD5: %s", r.code())
	}
	sha := sha256.Sum256(data)
	c.must(200, c.do("PUT", "/bkt/sha", data, "x-amz-checksum-sha256", base64.StdEncoding.EncodeToString(sha[:])))
	if r := c.do("GET", "/bkt/bad", nil); r.status != 404 {
		t.Error("an upload with a bad checksum was kept")
	}
}

func TestCRC64NVMeTable(t *testing.T) {
	// The standard check value for CRC-64/NVME.
	if got := crc64.Checksum([]byte("123456789"), crc64NVMe); got != 0xae8b14860a799888 {
		t.Errorf("crc64nvme check = %x", got)
	}
}

func TestParseRange(t *testing.T) {
	cases := []struct {
		h          string
		size       int64
		start, end int64
		partial    bool
		ok         bool
	}{
		{"", 100, 0, 99, false, true},
		{"bytes=0-0", 100, 0, 0, true, true},
		{"bytes=50-", 100, 50, 99, true, true},
		{"bytes=-10", 100, 90, 99, true, true},
		{"bytes=-1000", 100, 0, 99, true, true},
		{"bytes=100-", 100, 0, 0, false, false},
		{"bytes=-0", 100, 0, 0, false, false},
		{"bytes=5-2", 100, 0, 99, false, true}, // invalid: ignored
		{"items=0-5", 100, 0, 99, false, true}, // unknown unit: ignored
	}
	for _, tc := range cases {
		s, e, p, ok := parseRange(tc.h, tc.size)
		if ok != tc.ok || (ok && (s != tc.start || e != tc.end || p != tc.partial)) {
			t.Errorf("parseRange(%q) = %d,%d,%v,%v", tc.h, s, e, p, ok)
		}
	}
}

func TestStatusEndpoint(t *testing.T) {
	c := newCluster(t, storage.Options{})
	c.must(200, c.do("PUT", "/bkt", nil))
	c.must(200, c.do("PUT", "/bkt/f", []byte("hello")))
	r := c.must(200, c.do("GET", "/_coffer/status", nil))
	if !bytes.Contains(r.body, []byte(`"objects": 1`)) || !bytes.Contains(r.body, []byte(`"up": true`)) {
		t.Errorf("status: %s", r.body)
	}
	c.must(200, c.do("POST", "/_coffer/repair", nil))
}

func TestConcurrentUploadsWhileRepairRuns(t *testing.T) {
	c := newCluster(t, storage.Options{})
	c.must(200, c.do("PUT", "/bkt", nil))

	stop := make(chan struct{})
	repairDone := make(chan struct{})
	go func() { // repair + garbage collection, over and over
		defer close(repairDone)
		for {
			select {
			case <-stop:
				return
			default:
				c.gw.Repair(c.t.Context())
			}
		}
	}()

	const workers = 8
	errs := make(chan error, workers)
	for w := range workers {
		go func() {
			for i := range 5 {
				key := fmt.Sprintf("/bkt/w%d-%d", w, i)
				// Every worker shares half its bytes with the others, so
				// dedup and GC constantly touch the same chunks.
				data := append(randomBytes(2048, 500), randomBytes(1500, uint64(w*100+i))...)
				req, _ := http.NewRequest("PUT", c.srv.URL+key, bytes.NewReader(data))
				resp, err := c.srv.Client().Do(req)
				if err != nil || resp.StatusCode != 200 {
					errs <- fmt.Errorf("put %s: %v %v", key, err, resp)
					return
				}
				resp.Body.Close()
				if i%2 == 1 { // delete some, creating garbage while others upload
					req, _ := http.NewRequest("DELETE", c.srv.URL+key, nil)
					if resp, err := c.srv.Client().Do(req); err == nil {
						resp.Body.Close()
					}
				}
			}
			errs <- nil
		}()
	}
	for range workers {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	<-repairDone

	// Every object that still exists must read back intact.
	res := c.list("list-type=2")
	if len(res.Contents) != workers*3 {
		t.Fatalf("%d objects left, want %d", len(res.Contents), workers*3)
	}
	for _, o := range res.Contents {
		var w, i int
		fmt.Sscanf(o.Key, "w%d-%d", &w, &i)
		want := append(randomBytes(2048, 500), randomBytes(1500, uint64(w*100+i))...)
		if got := c.must(200, c.do("GET", "/bkt/"+o.Key, nil)); !bytes.Equal(got.body, want) {
			t.Fatalf("%s: GC or dedup damaged the data", o.Key)
		}
	}
	// And after a final round, only referenced chunks remain.
	c.repair()
	refs := len(c.store.Referenced())
	for i, n := range c.nodes {
		if chunksOn(n) != refs {
			t.Errorf("node %d: %d chunks on disk, %d referenced", i, chunksOn(n), refs)
		}
	}
}

func TestUploadPartCopy(t *testing.T) {
	c := newCluster(t, storage.Options{})
	c.must(200, c.do("PUT", "/bkt", nil))
	data := randomBytes(5000, 16)
	c.must(200, c.do("PUT", "/bkt/src", data))
	before := chunksOn(c.nodes[0])

	r := c.must(200, c.do("POST", "/bkt/dst?uploads", nil))
	var up struct {
		UploadID string `xml:"UploadId"`
	}
	xml.Unmarshal(r.body, &up)
	copyPart := func(n int, rng string) string {
		r := c.must(200, c.do("PUT", fmt.Sprintf("/bkt/dst?partNumber=%d&uploadId=%s", n, up.UploadID), nil,
			"x-amz-copy-source", "/bkt/src", "x-amz-copy-source-range", rng))
		var res struct {
			ETag string `xml:"ETag"`
		}
		xml.Unmarshal(r.body, &res)
		return res.ETag
	}
	e1 := copyPart(1, "bytes=0-2047")    // two whole chunks: reused
	e2 := copyPart(2, "bytes=2048-4999") // whole chunks + the short last one
	body := fmt.Sprintf(`<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>%s</ETag></Part><Part><PartNumber>2</PartNumber><ETag>%s</ETag></Part></CompleteMultipartUpload>`, e1, e2)
	c.must(200, c.do("POST", "/bkt/dst?uploadId="+up.UploadID, []byte(body)))
	if got := c.must(200, c.do("GET", "/bkt/dst", nil)); !bytes.Equal(got.body, data) {
		t.Fatal("copied object differs")
	}
	if after := chunksOn(c.nodes[0]); after != before {
		t.Errorf("aligned copy stored new chunks: %d -> %d", before, after)
	}

	// An unaligned range must cut chunks and still give the right bytes.
	r = c.must(200, c.do("POST", "/bkt/odd?uploads", nil))
	xml.Unmarshal(r.body, &up)
	r = c.must(200, c.do("PUT", "/bkt/odd?partNumber=1&uploadId="+up.UploadID, nil,
		"x-amz-copy-source", "bkt/src", "x-amz-copy-source-range", "bytes=1000-3100"))
	var res struct {
		ETag string `xml:"ETag"`
	}
	xml.Unmarshal(r.body, &res)
	body = fmt.Sprintf(`<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>%s</ETag></Part></CompleteMultipartUpload>`, res.ETag)
	c.must(200, c.do("POST", "/bkt/odd?uploadId="+up.UploadID, []byte(body)))
	if got := c.must(200, c.do("GET", "/bkt/odd", nil)); !bytes.Equal(got.body, data[1000:3101]) {
		t.Fatal("unaligned part copy has the wrong bytes")
	}
}
