package main

import (
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"
)

// The client commands speak plain S3 over HTTP to the gateway. Coffer has
// no authentication yet, so no request signing is needed.

func gatewayURL() string {
	if u := os.Getenv("COFFER_GATEWAY"); u != "" {
		return strings.TrimRight(u, "/")
	}
	return "http://127.0.0.1:9000"
}

// objectURL builds a correctly escaped URL for /bucket/key.
func objectURL(bucket, key string, query url.Values) string {
	u := url.URL{Path: "/" + bucket}
	if key != "" {
		u.Path += "/" + key
	}
	u.RawQuery = query.Encode()
	return gatewayURL() + u.String()
}

// splitTarget turns "bucket/some/key" into ("bucket", "some/key").
func splitTarget(s string) (string, string) {
	b, k, _ := strings.Cut(strings.TrimPrefix(s, "s3://"), "/")
	return b, k
}

func call(method, u string, body io.Reader, size int64, hdr map[string]string) (*http.Response, error) {
	req, err := http.NewRequest(method, u, body)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.ContentLength = size
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("cannot reach the gateway at %s (is it running?): %w", gatewayURL(), err)
	}
	if resp.StatusCode >= 300 {
		defer resp.Body.Close()
		return nil, s3Err(resp)
	}
	return resp, nil
}

// s3Err turns an S3 error response into a readable Go error.
func s3Err(resp *http.Response) error {
	var e struct {
		Code    string `xml:"Code"`
		Message string `xml:"Message"`
	}
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if xml.Unmarshal(b, &e) == nil && e.Code != "" {
		return fmt.Errorf("%s: %s", e.Code, e.Message)
	}
	return fmt.Errorf("%s: %s", resp.Status, strings.TrimSpace(string(b)))
}

func needArgs(args []string, min, max int, use string) error {
	if len(args) < min || len(args) > max {
		return errors.New("usage: coffer " + use)
	}
	return nil
}

func runMB(args []string) error {
	if err := needArgs(args, 1, 1, "mb <bucket>"); err != nil {
		return err
	}
	resp, err := call(http.MethodPut, objectURL(args[0], "", nil), nil, 0, nil)
	if err != nil {
		return err
	}
	resp.Body.Close()
	fmt.Println("made bucket", args[0])
	return nil
}

func runRB(args []string) error {
	if err := needArgs(args, 1, 1, "rb <bucket>"); err != nil {
		return err
	}
	resp, err := call(http.MethodDelete, objectURL(args[0], "", nil), nil, 0, nil)
	if err != nil {
		return err
	}
	resp.Body.Close()
	fmt.Println("removed bucket", args[0])
	return nil
}

func runPut(args []string) error {
	if err := needArgs(args, 2, 2, "put <file> <bucket>[/<key>]"); err != nil {
		return err
	}
	file, target := args[0], args[1]
	bucket, key := splitTarget(target)
	if key == "" || strings.HasSuffix(key, "/") {
		key += filepath.Base(file)
	}
	f, err := os.Open(file)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	ct := mime.TypeByExtension(filepath.Ext(file))
	if ct == "" {
		ct = "application/octet-stream"
	}

	start := time.Now()
	resp, err := call(http.MethodPut, objectURL(bucket, key, nil), f, info.Size(), map[string]string{"Content-Type": ct})
	if err != nil {
		return err
	}
	resp.Body.Close()
	fmt.Printf("uploaded %s to %s/%s: %s\n", file, bucket, key, speed(info.Size(), time.Since(start)))
	return nil
}

func runGet(args []string) error {
	if err := needArgs(args, 1, 2, "get <bucket>/<key> [<out>]"); err != nil {
		return err
	}
	bucket, key := splitTarget(args[0])
	out := path.Base(key)
	if len(args) == 2 {
		out = args[1]
	}
	// O_EXCL: never overwrite one of your files by accident.
	f, err := os.OpenFile(out, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		f.Close()
		if !ok {
			os.Remove(out) // never leave a partial download behind
		}
	}()

	start := time.Now()
	resp, err := call(http.MethodGet, objectURL(bucket, key, nil), nil, 0, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	n, err := io.Copy(f, resp.Body)
	if err != nil {
		return fmt.Errorf("download cut off after %s: %w", human(n), err)
	}
	if resp.ContentLength >= 0 && n != resp.ContentLength {
		return fmt.Errorf("download cut off: got %s of %s", human(n), human(resp.ContentLength))
	}
	ok = true
	fmt.Printf("downloaded %s/%s to %s: %s\n", bucket, key, out, speed(n, time.Since(start)))
	return nil
}

func runRM(args []string) error {
	if err := needArgs(args, 1, 1, "rm <bucket>/<key>"); err != nil {
		return err
	}
	bucket, key := splitTarget(args[0])
	resp, err := call(http.MethodDelete, objectURL(bucket, key, nil), nil, 0, nil)
	if err != nil {
		return err
	}
	resp.Body.Close()
	fmt.Printf("deleted %s/%s\n", bucket, key)
	return nil
}

func runLS(args []string) error {
	if err := needArgs(args, 0, 1, "ls [<bucket>[/<prefix>]]"); err != nil {
		return err
	}
	if len(args) == 0 {
		var res struct {
			Buckets []struct {
				Name         string `xml:"Name"`
				CreationDate string `xml:"CreationDate"`
			} `xml:"Buckets>Bucket"`
		}
		if err := getXML(objectURL("", "", nil), &res); err != nil {
			return err
		}
		for _, b := range res.Buckets {
			fmt.Printf("%s  %s\n", short(b.CreationDate), b.Name)
		}
		return nil
	}

	bucket, prefix := splitTarget(args[0])
	token := ""
	for {
		q := url.Values{"list-type": {"2"}, "delimiter": {"/"}, "prefix": {prefix}}
		if token != "" {
			q.Set("continuation-token", token)
		}
		var res struct {
			Contents []struct {
				Key          string `xml:"Key"`
				Size         int64  `xml:"Size"`
				LastModified string `xml:"LastModified"`
			} `xml:"Contents"`
			CommonPrefixes []struct {
				Prefix string `xml:"Prefix"`
			} `xml:"CommonPrefixes"`
			IsTruncated           bool   `xml:"IsTruncated"`
			NextContinuationToken string `xml:"NextContinuationToken"`
		}
		if err := getXML(objectURL(bucket, "", q), &res); err != nil {
			return err
		}
		for _, p := range res.CommonPrefixes {
			fmt.Printf("%19s  %10s  %s\n", "", "DIR", p.Prefix)
		}
		for _, c := range res.Contents {
			fmt.Printf("%19s  %10s  %s\n", short(c.LastModified), human(c.Size), c.Key)
		}
		if !res.IsTruncated {
			return nil
		}
		token = res.NextContinuationToken
	}
}

func getXML(u string, v any) error {
	resp, err := call(http.MethodGet, u, nil, 0, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	return xml.NewDecoder(resp.Body).Decode(v)
}

// short turns 2026-12-07T09:00:00.000Z into 2026-12-07 09:00:00.
func short(ts string) string {
	if t, err := time.Parse(time.RFC3339, ts); err == nil {
		return t.Local().Format("2006-01-02 15:04:05")
	}
	return ts
}

func speed(n int64, d time.Duration) string {
	secs := max(d.Seconds(), 1e-6)
	return fmt.Sprintf("%s in %.2fs (%.1f MB/s)", human(n), secs, float64(n)/(1<<20)/secs)
}
