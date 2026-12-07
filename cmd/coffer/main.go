// Command coffer is Coffer's single binary: the servers and a small client.
//
// Servers:
//
//	coffer dev                 run 3 nodes + the gateway in one process (local development)
//	coffer node    [flags]     run one storage node
//	coffer gateway [flags]     run the S3 gateway
//
// Client (talks to the gateway at $COFFER_GATEWAY, default http://127.0.0.1:9000):
//
//	coffer mb <bucket>                     make a bucket
//	coffer put <file> <bucket>[/<key>]     upload a file
//	coffer get <bucket>/<key> [<out>]      download a file
//	coffer ls [<bucket>[/<prefix>]]        list buckets, or files in a bucket
//	coffer rm <bucket>/<key>               delete a file
//	coffer rb <bucket>                     delete an empty bucket
//	coffer status                          health of the gateway and every node
//	coffer repair                          run a repair + garbage-collection round now
//	coffer bench [flags]                   measure upload and download speed
//
// Run any command with -h to see its flags.
package main

import (
	"fmt"
	"os"
)

const usage = `usage: coffer <command> [arguments]

servers:
  dev        run 3 storage nodes and the gateway in one process
  node       run one storage node
  gateway    run the S3 gateway

client (gateway at $COFFER_GATEWAY, default http://127.0.0.1:9000):
  mb <bucket>                    make a bucket
  put <file> <bucket>[/<key>]    upload a file
  get <bucket>/<key> [<out>]     download a file
  ls [<bucket>[/<prefix>]]       list buckets or files
  rm <bucket>/<key>              delete a file
  rb <bucket>                    delete an empty bucket
  status                         health of the gateway and every node
  repair                         run a repair round now
  bench                          measure upload and download speed

Run "coffer <command> -h" for a command's flags.`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2) // exit code 2 = used wrongly, by convention
	}
	commands := map[string]func([]string) error{
		"dev": runDev, "node": runNode, "gateway": runGateway,
		"mb": runMB, "rb": runRB, "put": runPut, "get": runGet, "ls": runLS, "rm": runRM,
		"status": runStatus, "repair": runRepair, "bench": runBench,
	}
	run, ok := commands[os.Args[1]]
	if !ok {
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
	if err := run(os.Args[2:]); err != nil {
		fmt.Fprintln(os.Stderr, "coffer:", err)
		os.Exit(1)
	}
}
