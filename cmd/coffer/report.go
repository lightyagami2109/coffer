package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/lightyagami2109/coffer/internal/gateway"
)

// status and repair print a short readable report, or the gateway's raw
// JSON with -json (for scripts).

func runStatus(args []string) error {
	fs := flag.NewFlagSet("status", flag.ExitOnError)
	asJSON := fs.Bool("json", false, "print the raw JSON from the gateway")
	fs.Parse(args)
	body, err := adminCall(http.MethodGet, "/_coffer/status")
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(body)
	}
	var st gateway.Status
	if err := json.Unmarshal(body, &st); err != nil {
		return err
	}
	printStatus(os.Stdout, st)
	return nil
}

func runRepair(args []string) error {
	fs := flag.NewFlagSet("repair", flag.ExitOnError)
	asJSON := fs.Bool("json", false, "print the raw JSON from the gateway")
	fs.Parse(args)
	body, err := adminCall(http.MethodPost, "/_coffer/repair")
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(body)
	}
	var r gateway.RepairReport
	if err := json.Unmarshal(body, &r); err != nil {
		return err
	}
	fmt.Printf("%s (%s)\n", capital(repairSummary(r)), r.Took)
	if len(r.Lost) > 0 {
		fmt.Printf("%d %s no copy anywhere; files using them can't be recovered.\n", len(r.Lost), pick(len(r.Lost), "chunk has", "chunks have"))
	}
	if r.StillUnderReplicated > 0 {
		fmt.Printf("%d %s still short of a copy (a node may be offline or full).\n", r.StillUnderReplicated, pick(r.StillUnderReplicated, "chunk is", "chunks are"))
	}
	if r.GCSkipped {
		fmt.Println("Cleanup waited, because uploads were running. It runs next round.")
	}
	return nil
}

func adminCall(method, p string) ([]byte, error) {
	resp, err := call(method, gatewayURL()+p, nil, 0, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	return io.ReadAll(resp.Body)
}

func printJSON(body []byte) error {
	var v any
	if err := json.Unmarshal(body, &v); err != nil {
		return err
	}
	out, _ := json.MarshalIndent(v, "", "  ")
	fmt.Println(string(out))
	return nil
}

func printStatus(w io.Writer, st gateway.Status) {
	fmt.Fprintf(w, "Coffer at %s\n", gatewayURL())
	fmt.Fprintln(w, headline(st))
	if st.Objects > 0 {
		fmt.Fprintf(w, "%s in %s: %s stored, %s on disk.\n",
			count(st.Objects, "file", "files"), count(st.Buckets, "bucket", "buckets"),
			human(st.LogicalBytes), human(st.PhysicalBytes))
	}
	fmt.Fprintln(w)

	tw := tabwriter.NewWriter(w, 0, 0, 3, ' ', 0)
	fmt.Fprintln(tw, "NODE\tSTATE\tUSED\tCHUNKS\tDRIVE FREE")
	for i, n := range st.Nodes {
		if !n.Up {
			fmt.Fprintf(tw, "%d  %s\toffline\t-\t-\t-\n", i+1, hostOf(n.URL))
			continue
		}
		used := human(n.Used)
		if n.Limit > 0 {
			used += " of " + human(n.Limit)
		}
		fmt.Fprintf(tw, "%d  %s\tonline\t%s\t%d\t%s\n", i+1, hostOf(n.URL), used, n.Chunks, human(int64(n.Free)))
	}
	tw.Flush()
	fmt.Fprintln(w)

	if st.RepairEvery == "" {
		fmt.Fprintln(w, "Automatic repair is off. Run \"coffer repair\" to check and fix copies.")
	} else {
		line := "Repair runs " + everyWords(st.RepairEvery)
		if r := st.LastRepair; r != nil {
			line += fmt.Sprintf("; the last recorded round, %s, %s", ago(r.At), repairSummary(*r))
		}
		fmt.Fprintln(w, line+".")
	}
}

// headline says how healthy the data is, in one sentence. The web console
// says the same thing at the top of its overview.
func headline(st gateway.Status) string {
	var down []string
	for i, n := range st.Nodes {
		if !n.Up {
			down = append(down, fmt.Sprintf("Node %d", i+1))
		}
	}
	switch {
	case st.NodesUp == 0:
		return "No storage node is reachable: files can't be read or written until one is back."
	case st.UnavailableChunks > 0:
		return fmt.Sprintf("%d %s no reachable copy, until %s is back online.",
			st.UnavailableChunks, pick(st.UnavailableChunks, "chunk has", "chunks have"), strings.Join(down, " or "))
	case len(down) > 0:
		return fmt.Sprintf("%s %s offline. Every file is still readable.", strings.Join(down, " and "), pick(len(down), "is", "are"))
	case st.UnderReplicated > 0:
		return fmt.Sprintf("%d %s short of a copy. Run \"coffer repair\" to fix it now.",
			st.UnderReplicated, pick(st.UnderReplicated, "chunk is", "chunks are"))
	case st.Objects == 0:
		return fmt.Sprintf("Coffer is empty. All %d nodes are online.", len(st.Nodes))
	default:
		return fmt.Sprintf("Healthy: every chunk has all %d copies.", st.Replicas)
	}
}

// repairSummary says what a repair round did, as a clause: "made 5 new
// copies and removed 2 unused copies".
func repairSummary(r gateway.RepairReport) string {
	var did []string
	if r.CopiesMade > 0 {
		did = append(did, "made "+count(r.CopiesMade, "new copy", "new copies"))
	}
	if r.GarbageDeleted > 0 {
		did = append(did, "removed "+count(r.GarbageDeleted, "unused copy", "unused copies"))
	}
	if r.CopiesFound > 0 {
		did = append(did, "found "+count(r.CopiesFound, "unlisted copy", "unlisted copies"))
	}
	if len(did) == 0 {
		return "checked " + count(r.ChunksChecked, "chunk", "chunks") + " and found nothing to fix"
	}
	if len(did) == 1 {
		return did[0]
	}
	return strings.Join(did[:len(did)-1], ", ") + " and " + did[len(did)-1]
}

// repairLog is the line the gateway logs after a round that changed
// something.
func repairLog(r gateway.RepairReport) string {
	s := capital(repairSummary(r))
	if len(r.NodesDown) > 0 {
		s += fmt.Sprintf("; %s offline", count(len(r.NodesDown), "node", "nodes"))
	}
	if r.StillUnderReplicated > 0 {
		s += fmt.Sprintf("; %s still short of a copy", count(r.StillUnderReplicated, "chunk", "chunks"))
	}
	if len(r.Lost) > 0 {
		s += fmt.Sprintf("; %s LOST (no copy anywhere)", count(len(r.Lost), "chunk", "chunks"))
	}
	return s + " (" + r.Took + ")"
}

// everyWords turns a Go duration like "1m0s" into "every minute".
func everyWords(d string) string {
	dur, err := time.ParseDuration(d)
	if err != nil {
		return "every " + d
	}
	for _, u := range []struct {
		d          time.Duration
		one, other string
	}{{time.Hour, "hour", "hours"}, {time.Minute, "minute", "minutes"}, {time.Second, "second", "seconds"}} {
		if dur >= u.d && dur%u.d == 0 {
			if n := int(dur / u.d); n > 1 {
				return fmt.Sprintf("every %d %s", n, u.other)
			}
			return "every " + u.one
		}
	}
	return "every " + dur.String()
}

func hostOf(u string) string {
	return strings.TrimPrefix(strings.TrimPrefix(u, "http://"), "https://")
}

func ago(t time.Time) string {
	d := time.Since(t)
	switch {
	case d < 5*time.Second:
		return "just now"
	case d < time.Minute:
		return fmt.Sprintf("%d s ago", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%d min ago", int(d.Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("%d h ago", int(d.Hours()))
	}
	return t.Local().Format("2 Jan 15:04")
}

func pick(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}

func count(n int, one, many string) string { return fmt.Sprintf("%d %s", n, pick(n, one, many)) }

func capital(s string) string {
	if s == "" {
		return s
	}
	return strings.ToUpper(s[:1]) + s[1:]
}
