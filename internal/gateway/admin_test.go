package gateway

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lightyagami2109/coffer/internal/storage"
)

func TestBrowserAttacksAreRefused(t *testing.T) {
	c := newCluster(t, storage.Options{})
	c.must(200, c.do("PUT", "/bkt", nil))
	c.must(200, c.do("PUT", "/bkt/keep", []byte("precious")))

	// CSRF: a page on another site tries to delete or overwrite files.
	evil := "http://evil.example"
	if r := c.do("DELETE", "/bkt/keep", nil, "Origin", evil); r.status != 403 || r.code() != "AccessDenied" {
		t.Errorf("cross-site DELETE: %d %s", r.status, r.code())
	}
	if r := c.do("POST", "/bkt?delete", []byte(`<Delete><Object><Key>keep</Key></Object></Delete>`), "Origin", evil, "Content-Type", "text/plain"); r.status != 403 {
		t.Errorf("cross-site batch delete: %d", r.status)
	}
	if r := c.do("POST", "/_coffer/repair", nil, "Origin", evil); r.status != 403 {
		t.Errorf("cross-site admin call: %d", r.status)
	}
	if r := c.do("PUT", "/bkt/keep", []byte("x"), "Origin", "null"); r.status != 403 {
		t.Errorf("Origin null: %d", r.status)
	}

	// DNS rebinding: the attacker's own host name, pointed at 127.0.0.1.
	if r := c.do("GET", "/bkt/keep", nil, "Host", "evil.example:9000"); r.status != 403 {
		t.Errorf("foreign Host: %d", r.status)
	}

	// The real console (same origin) and S3 tools (no Origin) still work.
	same := "http://" + strings.TrimPrefix(c.srv.URL, "http://")
	c.must(200, c.do("PUT", "/bkt/console-upload", []byte("ok"), "Origin", same))
	c.must(200, c.do("GET", "/bkt/keep", nil, "Host", "localhost:9000"))
	if got := c.must(200, c.do("GET", "/bkt/keep", nil)); string(got.body) != "precious" {
		t.Fatalf("the refused requests changed data: %q", got.body)
	}
}

func TestConditionalGetAndDownloadHeaders(t *testing.T) {
	c := newCluster(t, storage.Options{})
	c.must(200, c.do("PUT", "/bkt", nil))
	data := randomBytes(3000, 20)
	etag := c.must(200, c.do("PUT", "/bkt/f.bin", data)).header.Get("ETag")

	r := c.must(304, c.do("GET", "/bkt/f.bin", nil, "If-None-Match", etag))
	if len(r.body) != 0 {
		t.Errorf("304 with a body of %d bytes", len(r.body))
	}
	c.must(200, c.do("GET", "/bkt/f.bin", nil, "If-None-Match", `"stale"`))

	r = c.must(200, c.do("GET", "/bkt/f.bin?response-content-disposition=attachment%3B%20filename%3D%22f.bin%22&response-content-type=application%2Fx-test", nil))
	if r.header.Get("Content-Disposition") != `attachment; filename="f.bin"` || r.header.Get("Content-Type") != "application/x-test" {
		t.Errorf("overrides: %q %q", r.header.Get("Content-Disposition"), r.header.Get("Content-Type"))
	}
	if !bytes.Equal(r.body, data) {
		t.Error("wrong bytes with overrides")
	}
}

func status(t *testing.T, c *cluster) Status {
	t.Helper()
	var st Status
	if err := json.Unmarshal(c.must(200, c.do("GET", "/_coffer/status", nil)).body, &st); err != nil {
		t.Fatal(err)
	}
	return st
}

func TestStatusCountsOnlyLiveCopies(t *testing.T) {
	c := newCluster(t, storage.Options{})
	c.must(200, c.do("PUT", "/bkt", nil))
	c.must(200, c.do("PUT", "/bkt/f", randomBytes(4096, 21))) // 4 chunks

	st := status(t, c)
	if st.NodesUp != 3 || st.Chunks != 4 || st.HealthyChunks != 4 || st.UnderReplicated != 0 {
		t.Fatalf("healthy cluster: %+v", st)
	}
	if st.PhysicalBytes != 3*4096 || st.LogicalBytes != 4096 {
		t.Errorf("bytes: logical %d physical %d", st.LogicalBytes, st.PhysicalBytes)
	}

	// Before the fix, chunks with a copy on a dead node still counted as
	// healthy, so the status looked fine while a node was down.
	c.nodes[1].down.Store(true)
	st = status(t, c)
	if st.NodesUp != 2 || st.HealthyChunks != 0 || st.UnderReplicated != 4 || st.UnavailableChunks != 0 {
		t.Errorf("one node down: %+v", st)
	}
	c.nodes[0].down.Store(true)
	c.nodes[2].down.Store(true)
	if st = status(t, c); st.UnavailableChunks != 4 {
		t.Errorf("all nodes down: %+v", st)
	}
}

func TestMetricsAndRepairHistory(t *testing.T) {
	c := newCluster(t, storage.Options{})
	c.must(200, c.do("PUT", "/bkt", nil))
	data := randomBytes(5000, 22)
	c.must(200, c.do("PUT", "/bkt/f", data))
	c.must(200, c.do("GET", "/bkt/f", nil))

	var m Metrics
	json.Unmarshal(c.must(200, c.do("GET", "/_coffer/metrics", nil)).body, &m)
	if m.Requests != 3 || m.BytesIn < 5000 || m.BytesOut < 5000 || m.Errors != 0 {
		t.Errorf("metrics: %+v", m)
	}
	c.do("GET", "/_coffer/status", nil) // admin calls are not counted
	json.Unmarshal(c.must(200, c.do("GET", "/_coffer/metrics", nil)).body, &m)
	if m.Requests != 3 {
		t.Errorf("admin calls were counted: %d requests", m.Requests)
	}

	c.repair() // scheduled, nothing to do: not kept
	c.must(200, c.do("POST", "/_coffer/repair", nil))
	var reps []RepairReport
	json.Unmarshal(c.must(200, c.do("GET", "/_coffer/repairs", nil)).body, &reps)
	if len(reps) != 1 || reps[0].Trigger != "manual" || reps[0].At.IsZero() {
		t.Errorf("history: %+v", reps)
	}
	if st := status(t, c); st.LastRepair == nil || st.LastRepair.Trigger != "manual" {
		t.Errorf("status last repair: %+v", st.LastRepair)
	}
}

func TestTrafficSlots(t *testing.T) {
	var tr traffic
	var now time.Time
	for { // keep the add and "now" in the same slot
		tr = traffic{}
		before := time.Now()
		tr.add(4000, 1000)
		if now = time.Now(); slotID(before) == slotID(now) {
			break
		}
	}
	r := tr.recent(now)
	if len(r) != 60 || r[59].In < 2000 || r[59].In > 4000 {
		t.Fatalf("the slot still filling: %+v (of %d)", r[len(r)-1], len(r))
	}
	r = tr.recent(now.Add(slotLen))
	if r[58].In != 2000 || r[58].Out != 500 || r[59] != (TrafficSample{}) {
		t.Errorf("last complete slot: %+v, want 2000 in, 500 out per second", r[58])
	}
	if r = tr.recent(now.Add(2*time.Minute - slotLen)); r[0].In != 2000 {
		t.Errorf("the slot left the window too early: %+v", r[0])
	}
	if r = tr.recent(now.Add(2 * time.Minute)); r[0] != (TrafficSample{}) || r[59] != (TrafficSample{}) {
		t.Errorf("a slot older than two minutes was reported: %+v", r[0])
	}
}

// A long upload must show in the metrics while it is still running.
func TestTrafficCountsWhileUploading(t *testing.T) {
	c := newCluster(t, storage.Options{})
	c.must(200, c.do("PUT", "/bkt", nil))
	pr, pw := io.Pipe()
	done := make(chan int)
	go func() {
		req, _ := http.NewRequest("PUT", c.srv.URL+"/bkt/slow", pr)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			done <- 0
			return
		}
		resp.Body.Close()
		done <- resp.StatusCode
	}()
	pw.Write(randomBytes(300<<10, 24))
	var m Metrics
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		json.Unmarshal(c.must(200, c.do("GET", "/_coffer/metrics", nil)).body, &m)
		if m.BytesIn >= 300<<10 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if m.BytesIn < 300<<10 {
		t.Errorf("bytes of an upload in progress not counted: %d", m.BytesIn)
	}
	pw.Close()
	if code := <-done; code != 200 {
		t.Errorf("upload: %d", code)
	}
}

func TestBrowseAndInspect(t *testing.T) {
	c := newCluster(t, storage.Options{})
	c.must(200, c.do("PUT", "/bkt", nil))
	for _, k := range []string{"a/1.txt", "a/2.txt", "top.txt"} {
		c.must(200, c.do("PUT", "/bkt/"+k, randomBytes(1500, 23)))
	}
	c.must(200, c.do("PUT", "/bkt/empty/", []byte{})) // a folder marker

	var root browseResult
	json.Unmarshal(c.must(200, c.do("GET", "/_coffer/browse?bucket=bkt", nil)).body, &root)
	if strings.Join(root.Folders, ",") != "a/,empty/" || len(root.Objects) != 1 || root.Objects[0].Copies != 3 || root.Objects[0].Chunks != 2 {
		t.Fatalf("root: %+v", root)
	}
	var all browseResult
	json.Unmarshal(c.must(200, c.do("GET", "/_coffer/browse?bucket=bkt&prefix=a/&recursive=1", nil)).body, &all)
	if len(all.Objects) != 2 {
		t.Errorf("recursive a/: %+v", all)
	}
	if r := c.do("GET", "/_coffer/browse?bucket=nope", nil); r.status != 404 {
		t.Errorf("missing bucket: %d", r.status)
	}

	var ins inspectResult
	json.Unmarshal(c.must(200, c.do("GET", "/_coffer/object?bucket=bkt&key=top.txt", nil)).body, &ins)
	if len(ins.Chunks) != 2 || strings.Join(ins.Chunks[0].Copies, ",") != "ok,ok,ok" || ins.ChunkSize != 1024 {
		t.Fatalf("inspect: %+v", ins)
	}

	c.nodes[2].down.Store(true)
	status(t, c) // refreshes what the gateway knows about node health
	json.Unmarshal(c.must(200, c.do("GET", "/_coffer/object?bucket=bkt&key=top.txt", nil)).body, &ins)
	if strings.Join(ins.Chunks[0].Copies, ",") != "ok,ok,down" || ins.NodesUp[2] {
		t.Errorf("inspect with node 3 down: %+v", ins.Chunks[0])
	}
	json.Unmarshal(c.must(200, c.do("GET", "/_coffer/browse?bucket=bkt", nil)).body, &root)
	if root.Objects[0].Copies != 2 {
		t.Errorf("browse copies with a node down: %d", root.Objects[0].Copies)
	}
}

func TestConsoleIsServedSafely(t *testing.T) {
	c := newCluster(t, storage.Options{})
	r := c.must(200, c.do("GET", "/_coffer/console/", nil))
	if !strings.HasPrefix(r.header.Get("Content-Type"), "text/html") || !bytes.Contains(r.body, []byte("<title>Coffer</title>")) {
		t.Fatalf("console page: %s", r.header.Get("Content-Type"))
	}
	for _, h := range []string{"Content-Security-Policy", "X-Content-Type-Options", "X-Frame-Options"} {
		if r.header.Get(h) == "" {
			t.Errorf("missing %s", h)
		}
	}
	if ct := c.must(200, c.do("GET", "/_coffer/console/app.js", nil)).header.Get("Content-Type"); !strings.HasPrefix(ct, "text/javascript") {
		t.Errorf("app.js served as %q", ct)
	}
	if ct := c.must(200, c.do("GET", "/_coffer/console/fonts/archivo.woff2", nil)).header.Get("Content-Type"); ct != "font/woff2" {
		t.Errorf("font served as %q", ct)
	}
	c.must(304, c.do("GET", "/_coffer/console/app.css", nil, "If-None-Match", c.do("GET", "/_coffer/console/app.css", nil).header.Get("ETag")))
	c.must(404, c.do("GET", "/_coffer/console/../../etc/passwd", nil))

	// A browser opening the endpoint lands on the console; S3 clients get XML.
	req, _ := http.NewRequest("GET", c.srv.URL+"/", nil)
	req.Header.Set("Accept", "text/html,application/xhtml+xml")
	noFollow := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := noFollow.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 302 || resp.Header.Get("Location") != "/_coffer/console/" {
		t.Errorf("browser at /: %d %s", resp.StatusCode, resp.Header.Get("Location"))
	}
	if r := c.must(200, c.do("GET", "/", nil)); !bytes.Contains(r.body, []byte("ListAllMyBucketsResult")) {
		t.Errorf("S3 client at /: %s", r.body)
	}
}

func TestAbandonedDownloadLeavesNoTempFiles(t *testing.T) {
	c := newCluster(t, storage.Options{})
	c.must(200, c.do("PUT", "/bkt", nil))
	c.must(200, c.do("PUT", "/bkt/big", randomBytes(64*1024, 24))) // 64 chunks

	resp, err := c.srv.Client().Get(c.srv.URL + "/bkt/big")
	if err != nil {
		t.Fatal(err)
	}
	io.ReadFull(resp.Body, make([]byte, 3000)) // read a little, then hang up
	resp.Body.Close()

	deadline := time.Now().Add(3 * time.Second)
	for {
		left, _ := os.ReadDir(c.tempDir)
		if len(left) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d temp files left behind after the client hung up", len(left))
		}
		time.Sleep(20 * time.Millisecond)
	}
}
