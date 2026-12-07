package main

import (
	"flag"
	"fmt"
	"strconv"
	"strings"
)

// parseSize reads sizes like "512MB", "10GB", "8MiB" or "1024".
// Units are powers of 1024 (so 1MB = 1,048,576 bytes), the way operating
// systems usually show file sizes.
func parseSize(s string) (int64, error) {
	s = strings.ToUpper(strings.TrimSpace(s))
	units := []struct {
		suffix string
		mult   int64
	}{
		{"TIB", 1 << 40}, {"GIB", 1 << 30}, {"MIB", 1 << 20}, {"KIB", 1 << 10},
		{"TB", 1 << 40}, {"GB", 1 << 30}, {"MB", 1 << 20}, {"KB", 1 << 10},
		{"T", 1 << 40}, {"G", 1 << 30}, {"M", 1 << 20}, {"K", 1 << 10}, {"B", 1},
	}
	mult := int64(1)
	for _, u := range units {
		if strings.HasSuffix(s, u.suffix) {
			s, mult = strings.TrimSpace(strings.TrimSuffix(s, u.suffix)), u.mult
			break
		}
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || f < 0 {
		return 0, fmt.Errorf("bad size %q (try 512MB or 10GB)", s)
	}
	return int64(f * float64(mult)), nil
}

type sizeValue struct{ n *int64 }

func (v sizeValue) String() string {
	if v.n == nil {
		return ""
	}
	return human(*v.n)
}

func (v sizeValue) Set(s string) error {
	n, err := parseSize(s)
	if err == nil {
		*v.n = n
	}
	return err
}

// sizeFlag defines a flag that accepts sizes like "512MB".
func sizeFlag(fs *flag.FlagSet, name, def, usage string) *int64 {
	n, err := parseSize(def)
	if err != nil {
		panic(err)
	}
	p := &n
	fs.Var(sizeValue{p}, name, usage+" (default "+def+")")
	return p
}

// human prints a byte count the way people read it, and the way the web
// console shows it: 512 B, 1.5 GB, 8 MB, 230 MB.
func human(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	v := float64(n) / float64(div)
	if v >= 9.95 {
		return fmt.Sprintf("%.0f %cB", v, "KMGTPE"[exp])
	}
	return strings.TrimSuffix(fmt.Sprintf("%.1f", v), ".0") + fmt.Sprintf(" %cB", "KMGTPE"[exp])
}
