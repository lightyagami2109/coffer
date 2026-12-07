package main

import (
	"bytes"
	"crypto/md5"
	"encoding/binary"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"sort"
	"time"
)

// runBench uploads and downloads random objects through the gateway and
// reports throughput. The data is generated on the fly (never stored on
// your disk first), and everything is deleted afterwards.
func runBench(args []string) error {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	size := sizeFlag(fs, "size", "32MB", "size of each object")
	count := fs.Int("count", 3, "number of objects")
	fs.Parse(args)
	if *count < 1 || *size < 1 {
		return fmt.Errorf("count and size must be positive")
	}

	bucket := fmt.Sprintf("coffer-bench-%d", time.Now().UnixNano())
	if err := runMB([]string{bucket}); err != nil {
		return err
	}
	var keys []string
	defer func() { // clean up even if the benchmark fails
		for _, k := range keys {
			if resp, err := call(http.MethodDelete, objectURL(bucket, k, nil), nil, 0, nil); err == nil {
				resp.Body.Close()
			}
		}
		runRB([]string{bucket})
		// Free the chunks on the nodes now instead of at the next repair round.
		if resp, err := call(http.MethodPost, gatewayURL()+"/_coffer/repair", nil, 0, nil); err == nil {
			resp.Body.Close()
		}
		fmt.Println("cleaned up: benchmark data deleted")
	}()

	fmt.Printf("benchmark: %d objects of %s, 3 copies each\n", *count, human(*size))
	var up, down []float64
	sums := map[string][]byte{}
	for i := range *count {
		key := fmt.Sprintf("obj-%d", i)
		keys = append(keys, key)
		h := md5.New()
		body := io.TeeReader(io.LimitReader(randomData(uint64(i)), *size), h)
		start := time.Now()
		resp, err := call(http.MethodPut, objectURL(bucket, key, nil), body, *size, nil)
		if err != nil {
			return fmt.Errorf("upload %s: %w", key, err)
		}
		resp.Body.Close()
		up = append(up, mbps(*size, time.Since(start)))
		sums[key] = h.Sum(nil)
	}
	for _, key := range keys {
		start := time.Now()
		resp, err := call(http.MethodGet, objectURL(bucket, key, nil), nil, 0, nil)
		if err != nil {
			return fmt.Errorf("download %s: %w", key, err)
		}
		h := md5.New()
		n, err := io.Copy(h, resp.Body)
		resp.Body.Close()
		if err != nil || n != *size {
			return fmt.Errorf("download %s: got %d bytes, err=%v", key, n, err)
		}
		if !bytes.Equal(h.Sum(nil), sums[key]) {
			return fmt.Errorf("download %s: data does not match what was uploaded", key)
		}
		down = append(down, mbps(*size, time.Since(start)))
	}

	fmt.Printf("upload:   %s\n", summary(up))
	fmt.Printf("download: %s (every byte verified)\n", summary(down))
	return nil
}

// randomData is a fast stream of pseudo-random bytes. Random data cannot
// be deduplicated, so every byte really travels to the nodes.
func randomData(seed uint64) io.Reader {
	var key [32]byte
	binary.LittleEndian.PutUint64(key[:], seed+1)
	return rand.NewChaCha8(key)
}

func mbps(n int64, d time.Duration) float64 {
	return float64(n) / (1 << 20) / max(d.Seconds(), 1e-6)
}

func summary(v []float64) string {
	s := append([]float64(nil), v...)
	sort.Float64s(s)
	var total float64
	for _, x := range s {
		total += x
	}
	return fmt.Sprintf("avg %.1f MB/s (min %.1f, max %.1f)", total/float64(len(s)), s[0], s[len(s)-1])
}
