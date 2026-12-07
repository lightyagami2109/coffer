# Coffer

**An S3-compatible distributed object store, written in Go with zero dependencies.**

Coffer stores files the way Amazon S3 does: it cuts them into 8 MB chunks, names each chunk by its SHA-256 fingerprint, keeps 3 copies on different storage nodes, and heals itself when a node dies, a disk is replaced, or bytes rot on disk. The official AWS CLI works with it unchanged, and a built-in web console shows every file, chunk, copy and node.

```
                ┌──────────────────────────┐
  AWS CLI  ───► │  Gateway (S3 API)        │ ──► Metadata store
  coffer CLI    │  chunking, checksums,    │     (write-ahead log + snapshots)
                │  placement, repair, GC   │
                └────────────┬─────────────┘
              every chunk copied to 3 nodes (quorum 2)
          ┌──────────────────┼──────────────────┐
          ▼                  ▼                  ▼
   Storage node 1     Storage node 2     Storage node 3
   chunks named by    chunks named by    chunks named by
   SHA-256 hash       SHA-256 hash       SHA-256 hash
```

## What it does

| Area | What Coffer does |
| --- | --- |
| **S3 API** | Buckets; PutObject, GetObject (with byte ranges), HeadObject, DeleteObject, batch delete; ListObjects v1 and v2 (prefixes, delimiters, paging); CopyObject; multipart uploads, including UploadPartCopy. Path-style and virtual-hosted-style requests. |
| **Integrity** | Every chunk is named by its SHA-256 hash and verified on every write and every read. Client checksums (Content-MD5, CRC32, CRC32C, CRC64-NVME, SHA-1, SHA-256, in headers or in aws-chunked trailers) are verified before an upload is accepted. A client never receives a byte that failed its hash check. |
| **Durability** | 3 copies of every chunk, placed by rendezvous hashing. Uploads succeed once 2 copies are safe (write quorum), so one node can be down. |
| **Self-healing** | A repair loop compares the metadata with what nodes really hold, re-copies missing chunks, and deletes garbage. Each node's scrubber re-hashes its chunks and deletes rotten copies, which repair then replaces. |
| **Metadata** | An in-memory store backed by a write-ahead log (fsync per change, CRC32 per record, torn-write recovery) and periodic snapshots. Survives `kill -9`. |
| **Efficiency** | Streams everything: memory stays flat whatever the file size. Identical chunks are stored once, so copying an object, even a 30 MB one, costs no extra space. |
| **Safety limits** | Per-node storage limit (default 512 MB) and a free-space guard (default: refuse writes if the drive would drop below 10 GB free). |
| **Web console** | Built into the binary (plain HTML, CSS and JavaScript, no build step). Shows the system's health in one sentence, each node's usage, live traffic, and a file browser with drag-and-drop uploads (folders too), downloads and deletes. The inspector draws every chunk of a file and which node holds each copy. Light and dark themes, works on phones, keyboard accessible. |
| **Browser security** | Refuses cross-site requests (CSRF) and, when listening on localhost, requests addressed to any other host name (DNS rebinding). The console runs under a strict Content Security Policy, and every file name is escaped before it reaches the page. |
| **Speed** | Up to 4 chunks of an upload are copied to nodes in parallel while the next is read, and downloads fetch the next chunk while sending the current one. |

## Quick start

Requires Go 1.24 or newer (`brew install go`). No other dependencies.

```sh
go test ./...                              # 62 tests: unit, integration, failure scenarios
go build -o coffer ./cmd/coffer            # one binary for everything

./coffer dev                               # 3 nodes + gateway
```

Then open **http://127.0.0.1:9000** in a browser: it goes straight to the console. The same address is the S3 endpoint for tools.

In a second terminal:

```sh
./coffer mb photos
./coffer put ~/Pictures/cat.jpg photos/     # upload
./coffer ls photos
./coffer get photos/cat.jpg /tmp/cat.jpg    # download (every chunk verified)
./coffer status                             # health in one line, then each node (add -json for scripts)
./coffer repair                             # check every chunk now and fix what's missing
./coffer bench -size 32MB -count 3          # throughput; cleans up after itself
```

Press Ctrl-C to stop. Delete all stored data with `rm -rf data`.

### With the AWS CLI

Coffer has no authentication yet, so any access key works:

```sh
export AWS_ACCESS_KEY_ID=coffer AWS_SECRET_ACCESS_KEY=coffer AWS_DEFAULT_REGION=us-east-1
aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://demo
aws --endpoint-url http://127.0.0.1:9000 s3 cp video.mp4 s3://demo/videos/   # multipart above 8 MB
aws --endpoint-url http://127.0.0.1:9000 s3 ls s3://demo --recursive
aws --endpoint-url http://127.0.0.1:9000 s3 sync ./folder s3://demo/folder/
```

## Try breaking it

Run the pieces as separate processes, so you can kill them:

```sh
./coffer node -addr 127.0.0.1:9001 -dir data/node1 &
./coffer node -addr 127.0.0.1:9002 -dir data/node2 &
./coffer node -addr 127.0.0.1:9003 -dir data/node3 &
./coffer gateway -repair-every 5s &
./coffer mb test && ./coffer put somefile test/
```

| Break this | What happens |
| --- | --- |
| `kill -9` one node | Reads and writes keep working. `coffer status` shows the node down and the chunks with only 2 copies. |
| Restart it with an empty folder (`-dir data/node2-new`) | Within one repair round, every missing chunk is copied back. |
| `kill -9` the gateway, then start it again | The write-ahead log is replayed. Nothing acknowledged is lost. |
| Flip a byte in a file under `data/node1/chunks/` | Downloads still return correct data (the bad copy fails its hash check). The node deletes the rotten copy and repair rebuilds it. |
| Kill two nodes | Reads still work (one copy is enough). Uploads are refused with 503: only 1 of the 2 required copies could be stored. |

## Measured results

From a test run on a 2-core Linux machine, `coffer dev` with all 3 nodes on one disk:

| | Result |
| --- | --- |
| Upload, 5 × 64 MB, 3 copies each, fsync per chunk | 154 MB/s average (119 MB/s before parallel chunk copies) |
| Download, every chunk's hash verified | 425 MB/s average (351 MB/s before prefetching) |
| Peak memory of gateway + 3 nodes after moving 960 MB | 15 MB |
| 30 MB server-side copy and move (AWS CLI) | 0 bytes of extra storage |

Run `./coffer bench` to measure your own machine.

## How it works

**Upload.** The gateway reads the body through a hasher (for the ETag and any client checksum), cuts it into 8 MB chunks, and parks each chunk in a temp file while computing its SHA-256. It ranks the nodes for that hash with rendezvous hashing and sends the chunk to the top 3 in parallel. If a node fails, the next node in rank order is tried. With at least 2 copies stored, the chunk counts as safe. When the whole body is in and every checksum matches, the object is written to the metadata store. If the checksum fails, nothing is recorded and the stored chunks become garbage for GC.

**Download.** For each chunk in the requested range, the gateway fetches a copy into a temp file and checks its hash before sending a byte. A missing or corrupt copy is dropped from the metadata and the next copy is tried.

**Repair and garbage collection** (every minute by default, or `coffer repair`):
1. Ask every node for its chunk list.
2. Delete chunks no object or unfinished upload references. This only runs when no upload is in progress (a lock uploads hold for reading), so a chunk is never deleted just before an upload starts using it.
3. Fix the metadata where it disagrees with the nodes.
4. Copy any chunk with fewer than 3 healthy copies to other nodes.

**Metadata store.** Every change is appended to `wal.log` as `<crc32> <json>\n` and fsynced before it is applied in memory and acknowledged. On startup, the latest snapshot is loaded and the log replayed. A torn last line (a crash mid-write) fails its CRC and is cut off. Every 10,000 changes, and on shutdown, a snapshot is written (temp file + rename) and the log emptied.

## Limitations

These are known and deliberate for now:

- **No authentication.** Requests are not signed or checked, so servers listen on 127.0.0.1 by default and refuse requests from other web pages. AWS Signature V4 (and a console login) is the next step.
- **One gateway.** The metadata lives in one process. Several gateways would need a replicated metadata store (Raft).
- **Metadata in memory.** Fine for millions of objects, not for billions.
- **3 full copies.** Erasure coding (for example 4 data + 2 parity pieces) would give similar durability for half the disk.
- **On one machine, all nodes share one disk.** That proves the logic (placement, failover, repair) but not real durability. For that, run the nodes on separate machines:
  `coffer gateway -addr 0.0.0.0:9000 -nodes http://10.0.0.11:9001,http://10.0.0.12:9001,http://10.0.0.13:9001`

## Project layout

```
cmd/coffer/            the binary: dev, node, gateway, client commands, bench
internal/chunker/      cuts a stream into fixed-size chunks
internal/storage/      content-addressed chunk files, limits, free-space guard
internal/node/         storage node HTTP server, scrubber, and its client
internal/placement/    rendezvous hashing
internal/meta/         metadata store: write-ahead log + snapshots
internal/gateway/      S3 API, replication, verified reads, multipart, repair, GC, admin API
internal/console/      the web console, embedded into the binary
```

The console's admin API (JSON, same origin only): `/_coffer/status`, `/_coffer/metrics` (totals plus the last two minutes of traffic in 2-second slots), `/_coffer/buckets`, `/_coffer/browse`, `/_coffer/object`, `/_coffer/repairs`, and `POST /_coffer/repair`. Every change the console makes goes through the normal S3 API.

Fonts: Archivo and IBM Plex Mono, both under the SIL Open Font License (see `internal/console/static/fonts/`).
