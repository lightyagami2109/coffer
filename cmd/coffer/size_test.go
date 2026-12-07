package main

import "testing"

func TestParseSize(t *testing.T) {
	cases := map[string]int64{
		"0": 0, "1024": 1024, "512MB": 512 << 20, "10GB": 10 << 30,
		"8MiB": 8 << 20, "1.5 GB": 3 << 29, "64k": 64 << 10,
	}
	for in, want := range cases {
		if got, err := parseSize(in); err != nil || got != want {
			t.Errorf("parseSize(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "lots", "-5MB", "MB"} {
		if _, err := parseSize(bad); err == nil {
			t.Errorf("parseSize(%q) should fail", bad)
		}
	}
}

func TestHuman(t *testing.T) {
	cases := map[int64]string{
		0: "0 B", 512: "512 B", 1536: "1.5 KB", 8 << 20: "8 MB", 230 << 20: "230 MB",
		3 << 29: "1.5 GB", 10<<30 - 1: "10 GB", 1 << 30: "1 GB",
	}
	for in, want := range cases {
		if got := human(in); got != want {
			t.Errorf("human(%d) = %q; want %q", in, got, want)
		}
	}
}

func TestEveryWords(t *testing.T) {
	cases := map[string]string{"1m0s": "every minute", "4s": "every 4 seconds", "1h0m0s": "every hour", "90s": "every 90 seconds", "2m0s": "every 2 minutes"}
	for in, want := range cases {
		if got := everyWords(in); got != want {
			t.Errorf("everyWords(%q) = %q; want %q", in, got, want)
		}
	}
}
