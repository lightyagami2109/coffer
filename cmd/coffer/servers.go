package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lightyagami2109/coffer/internal/console"
	"github.com/lightyagami2109/coffer/internal/gateway"
	"github.com/lightyagami2109/coffer/internal/meta"
	"github.com/lightyagami2109/coffer/internal/node"
	"github.com/lightyagami2109/coffer/internal/storage"
)

type nodeFlags struct {
	limit   *int64
	minFree *int64
	scrub   *time.Duration
}

func addNodeFlags(fs *flag.FlagSet) nodeFlags {
	return nodeFlags{
		limit:   sizeFlag(fs, "limit", "512MB", "most data one node may hold (0 = no limit)"),
		minFree: sizeFlag(fs, "min-free", "10GB", "refuse writes that would leave less free disk than this (0 = off)"),
		scrub:   fs.Duration("scrub-every", time.Hour, "how often each node re-checks all its chunks for corruption (0 = never)"),
	}
}

type gatewayFlags struct {
	replicas, quorum *int
	repairEvery      *time.Duration
	domain           *string
}

func addGatewayFlags(fs *flag.FlagSet) gatewayFlags {
	return gatewayFlags{
		replicas:    fs.Int("replicas", 3, "copies of every chunk"),
		quorum:      fs.Int("write-quorum", 2, "copies that must succeed before an upload is accepted"),
		repairEvery: fs.Duration("repair-every", time.Minute, "how often to run repair and garbage collection (0 = never)"),
		domain:      fs.String("domain", "localhost", "accept virtual-hosted requests to <bucket>.<domain> (empty = path style only)"),
	}
}

// runNode runs one storage node until Ctrl-C.
func runNode(args []string) error {
	fs := flag.NewFlagSet("node", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:9001", "address to listen on")
	dir := fs.String("dir", "data/node1", "folder for this node's chunks")
	nf := addNodeFlags(fs)
	fs.Parse(args)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var bg sync.WaitGroup
	srv, err := newNode(ctx, *addr, *dir, nf, logger("node "+*addr), &bg)
	if err != nil {
		return err
	}
	lns, err := listen("-addr", srv)
	if err != nil {
		return err
	}
	fmt.Printf("Coffer storage node on http://%s, keeping chunks in %s. Press Ctrl-C to stop.\n", *addr, *dir)
	err = serve(ctx, []*http.Server{srv}, lns)
	stop()
	bg.Wait()
	fmt.Println("Stopped.")
	return err
}

// runGateway runs the S3 gateway until Ctrl-C.
func runGateway(args []string) error {
	fs := flag.NewFlagSet("gateway", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:9000", "address to listen on")
	dir := fs.String("dir", "data/gateway", "folder for the metadata store and temp files")
	nodes := fs.String("nodes", "http://127.0.0.1:9001,http://127.0.0.1:9002,http://127.0.0.1:9003", "comma-separated storage node URLs")
	gf := addGatewayFlags(fs)
	fs.Parse(args)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var bg sync.WaitGroup
	srv, closeMeta, err := newGateway(ctx, *addr, *dir, strings.Split(*nodes, ","), gf, logger("gateway"), &bg)
	if err != nil {
		return err
	}
	lns, err := listen("-addr", srv)
	if err == nil {
		fmt.Printf("Coffer gateway is running.\n")
		fmt.Printf("  Console:      http://%s/_coffer/console/\n", *addr)
		fmt.Printf("  S3 endpoint:  http://%s\n", *addr)
		fmt.Printf("Press Ctrl-C to stop.\n")
		err = serve(ctx, []*http.Server{srv}, lns)
	}
	// Stop the repair loop and wait for it before closing the notebook, so
	// no repair is still writing to it.
	stop()
	bg.Wait()
	closeMeta()
	if lns != nil {
		fmt.Println("Stopped.")
	}
	return err
}

// runDev runs three nodes and the gateway in one process: the quickest way
// to try Coffer on one machine.
func runDev(args []string) error {
	fs := flag.NewFlagSet("dev", flag.ExitOnError)
	dir := fs.String("dir", "data", "folder for all data")
	port := fs.Int("port", 9000, "gateway port; nodes use the next three ports")
	nf := addNodeFlags(fs)
	gf := addGatewayFlags(fs)
	fs.Parse(args)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var bg sync.WaitGroup

	var servers []*http.Server
	var urls []string
	for i := 1; i <= 3; i++ {
		addr := fmt.Sprintf("127.0.0.1:%d", *port+i)
		srv, err := newNode(ctx, addr, filepath.Join(*dir, fmt.Sprintf("node%d", i)), nf, logger(fmt.Sprintf("node%d", i)), &bg)
		if err != nil {
			return err
		}
		servers = append(servers, srv)
		urls = append(urls, "http://"+addr)
	}
	gwAddr := fmt.Sprintf("127.0.0.1:%d", *port)
	gw, closeMeta, err := newGateway(ctx, gwAddr, filepath.Join(*dir, "gateway"), urls, gf, logger("gateway"), &bg)
	if err != nil {
		return err
	}
	servers = append(servers, gw)

	lns, err := listen("-port", servers...)
	if err == nil {
		fmt.Printf("Coffer is running.\n")
		fmt.Printf("  Console:      http://%s/_coffer/console/\n", gwAddr)
		fmt.Printf("  S3 endpoint:  http://%s\n", gwAddr)
		fmt.Printf("  Nodes:        %s\n", strings.Join(urls, " "))
		fmt.Printf("Data in %s. Press Ctrl-C to stop.\n", *dir)
		err = serve(ctx, servers, lns)
	}
	stop()
	bg.Wait()
	closeMeta()
	if lns != nil {
		fmt.Println("Stopped. Your data stays in " + *dir + ".")
	}
	return err
}

func newNode(ctx context.Context, addr, dir string, nf nodeFlags, lg *log.Logger, bg *sync.WaitGroup) (*http.Server, error) {
	d, err := storage.NewDisk(dir, storage.Options{Limit: *nf.limit, MinFree: uint64(*nf.minFree)})
	if err != nil {
		return nil, err
	}
	ns := node.NewServer(d, lg)
	if *nf.scrub > 0 {
		bg.Add(1)
		go func() {
			defer bg.Done()
			every(ctx, *nf.scrub, func() {
				if checked, bad, err := ns.Scrub(); err != nil || bad > 0 {
					lg.Printf("scrub: %d chunks checked, %d corrupt removed, err=%v", checked, bad, err)
				}
			})
		}()
	}
	return newServer(addr, ns.Handler()), nil
}

func newGateway(ctx context.Context, addr, dir string, nodes []string, gf gatewayFlags, lg *log.Logger, bg *sync.WaitGroup) (*http.Server, func(), error) {
	store, err := meta.Open(filepath.Join(dir, "meta"))
	if err != nil {
		return nil, nil, err
	}
	if store.Recovered > 0 {
		lg.Printf("metadata log: cut %d bytes of an interrupted write (nothing acknowledged was lost)", store.Recovered)
	}
	tmp := filepath.Join(dir, "tmp")
	os.RemoveAll(tmp) // leftovers from a crash
	local := isLoopback(addr)
	if !local {
		lg.Printf("warning: listening on %s with no authentication: anyone who can reach it can read and delete data", addr)
	}
	g, err := gateway.New(gateway.Config{
		Nodes: nodes, Replicas: *gf.replicas, WriteQuorum: *gf.quorum,
		TempDir: tmp, Meta: store, Logger: lg, Domain: *gf.domain,
		LocalOnly: local, RepairEvery: *gf.repairEvery, Console: console.Handler(),
	})
	if err != nil {
		store.Close()
		return nil, nil, err
	}
	if *gf.repairEvery > 0 {
		bg.Add(1)
		go func() {
			defer bg.Done()
			every(ctx, *gf.repairEvery, func() {
				rep, err := g.Repair(ctx)
				if err != nil && ctx.Err() == nil {
					lg.Printf("repair: %v", err)
				} else if rep.Changed() {
					lg.Printf("repair: %s", repairLog(rep))
				}
			})
		}()
	}
	closeMeta := func() {
		if err := store.Close(); err != nil {
			lg.Printf("close metadata: %v", err)
		}
	}
	return newServer(addr, g), closeMeta, nil
}

// newServer sets timeouts that protect against slow or idle clients, but
// none on reading or writing bodies: big uploads take as long as they take.
func newServer(addr string, h http.Handler) *http.Server {
	return &http.Server{Addr: addr, Handler: h, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute}
}

// isLoopback reports whether addr only listens on this machine.
func isLoopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// listen opens every server's port before anything is announced, so a
// busy port is reported plainly rather than after "Coffer is running".
// flagHint names the flag that picks other ports.
func listen(flagHint string, servers ...*http.Server) ([]net.Listener, error) {
	var lns []net.Listener
	for _, s := range servers {
		ln, err := net.Listen("tcp", s.Addr)
		if err != nil {
			for _, l := range lns {
				l.Close()
			}
			if errors.Is(err, syscall.EADDRINUSE) {
				return nil, fmt.Errorf("%s is already in use. Is Coffer already running? Stop it first, or choose other ports with %s", s.Addr, flagHint)
			}
			return nil, err
		}
		lns = append(lns, ln)
	}
	return lns, nil
}

// serve runs servers until ctx ends (Ctrl-C), then shuts them down
// gracefully: requests in progress get up to 10 seconds to finish.
func serve(ctx context.Context, servers []*http.Server, lns []net.Listener) error {
	errc := make(chan error, len(servers))
	for i, s := range servers {
		go func() { errc <- s.Serve(lns[i]) }()
	}
	var err error
	select {
	case <-ctx.Done():
		fmt.Println("\nStopping. Requests in progress get up to 10 seconds to finish...")
	case err = <-errc:
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, s := range servers {
		s.Shutdown(shutdown)
	}
	return err
}

// every runs fn on a timer until ctx ends.
func every(ctx context.Context, d time.Duration, fn func()) {
	t := time.NewTicker(d)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			fn()
		}
	}
}

func logger(prefix string) *log.Logger {
	return log.New(os.Stderr, prefix+": ", log.Ltime)
}
