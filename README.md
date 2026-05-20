# go-raft

A Go implementation of the [Raft consensus algorithm](https://raft.github.io/raft.pdf) with a replicated key-value store. Nodes communicate over HTTP; the leader accepts client writes and replicates log entries to followers.

## Features

- Leader election with randomized election timeouts
- Log replication with fast backtracking on conflicts
- Commit index advancement (majority replication, current-term entries)
- Persistent term/voted-for metadata and log (optional disk storage)
- HTTP API for Raft RPCs and KV operations

## Architecture

```mermaid
flowchart TB
    subgraph client [Client]
        HTTP[HTTP client]
    end

    subgraph node [Raft node]
        Server[HTTP Server]
        KV[KVStore]
        Raft[Raft core]
        Log[RaftLog]
        Server --> KV
        Server --> Raft
        KV --> Raft
        Raft --> Log
        Raft -->|commitCh| KV
    end

    subgraph peers [Other nodes]
        P2[Peer 2]
        P3[Peer N]
    end

    HTTP -->|/kv/*| Server
    Raft -->|RequestVote / AppendEntries| P2
    Raft --> P3
```

### Components

| File | Role |
|------|------|
| `raft.go` | Core Raft state machine: elections, replication, commit, apply loop |
| `log.go` | Append-only replicated log with optional JSON persistence |
| `rpc.go` | RPC message types and node configuration |
| `state_machine.go` | `KVStore` — proposes commands to Raft and applies committed entries |
| `server.go` | HTTP server exposing client and Raft RPC endpoints |
| `cmd/node/main.go` | CLI entrypoint to run a cluster node |

### Request flow (write)

1. Client sends `POST /kv/set` to a node.
2. If the node is leader, `KVStore` proposes a `Command` via `Raft.Submit`.
3. Leader appends to its log and replicates with `AppendEntries` RPCs.
4. Once a majority has replicated an entry from the current term, the leader advances `commitIndex`.
5. `applyCommitted` sends committed entries on `commitCh`; `KVStore` applies them and unblocks the client.

Reads (`GET /kv/get`) are served from the local state machine without going through Raft (not linearizable).

## Requirements

- Go 1.25+ (see `go.mod`)
- `curl` for manual testing (optional)

## Build

```bash
go build -o raft-node ./cmd/node
```

## Run a cluster

Start one process per node. Each node needs a unique `-id`, `-addr`, and a `-peers` list of **all other** nodes (`id:http://host:port`).

**Node 1**

```bash
./raft-node \
  -id=1 -addr=:8001 \
  -peers="2:http://127.0.0.1:8002,3:http://127.0.0.1:8003" \
  -storage=/tmp/raft-data
```

**Node 2**

```bash
./raft-node \
  -id=2 -addr=:8002 \
  -peers="1:http://127.0.0.1:8001,3:http://127.0.0.1:8003" \
  -storage=/tmp/raft-data
```

**Node 3**

```bash
./raft-node \
  -id=3 -addr=:8003 \
  -peers="1:http://127.0.0.1:8001,2:http://127.0.0.1:8002" \
  -storage=/tmp/raft-data
```

Or without installing:

```bash
go run ./cmd/node -id=1 -addr=:8001 -peers="2:http://127.0.0.1:8002,3:http://127.0.0.1:8003"
```

Give nodes a moment to elect a leader (watch stderr logs for `Becoming Leader`).

### CLI flags

| Flag | Default | Description |
|------|---------|-------------|
| `-id` | `1` | Unique node ID in the cluster |
| `-addr` | `:8001` | Listen address (`host:port`) |
| `-peers` | _(empty)_ | Comma-separated `id:url` peers (excluding self) |
| `-storage` | _(empty)_ | Directory prefix for persistent state; omit for in-memory only |

Persistent files per node (when `-storage` is set):

- `{storage}/node-{id}.meta` — current term and voted-for
- `{storage}/node-{id}.log` — replicated log entries

## HTTP API

### Client (KV)

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/status` | Node ID, current term, whether this node is leader |
| `GET` | `/kv/get?key=<key>` | Read key from local state machine |
| `POST` | `/kv/set` | Body: `{"key":"...","value":"..."}` — must hit the **leader** |
| `DELETE` | `/kv/delete?key=<key>` | Delete key — must hit the **leader** |

### Raft (internal)

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/raft/request-vote` | Candidate election RPC |
| `POST` | `/raft/append-entries` | Leader heartbeat / log replication RPC |

## Testing

### Compile check

```bash
go build ./...
go vet ./...
```

There are no automated unit tests yet; use a local multi-node run and `curl` for integration checks.

### Manual integration test

1. Start three nodes (commands above) in separate terminals.
2. Find the leader:

```bash
curl -s http://127.0.0.1:8001/status
curl -s http://127.0.0.1:8002/status
curl -s http://127.0.0.1:8003/status
```

Look for `"is_leader": true`.

3. Write through the leader (example: node 1):

```bash
curl -s -X POST http://127.0.0.1:8001/kv/set \
  -H 'Content-Type: application/json' \
  -d '{"key":"foo","value":"bar"}'
```

4. Read from any node (replication should propagate the write):

```bash
curl -s 'http://127.0.0.1:8002/kv/get?key=foo'
curl -s 'http://127.0.0.1:8003/kv/get?key=foo'
```

Expected: `{"key":"foo","value":"bar"}` on followers after commit.

5. Writes to a non-leader should fail with HTTP 503 and body `not the leader`.

### Failure behavior (informal)

- Stop the leader process; after an election timeout, another node should become leader.
- Restart a stopped node; it should catch up via `AppendEntries` from the current leader.

## Project layout

```
.
├── cmd/node/main.go   # Runnable node binary
├── raft.go            # Raft implementation
├── log.go             # Replicated log
├── rpc.go             # Types and config
├── state_machine.go   # KV state machine
├── server.go          # HTTP layer
└── go.mod
```

## Limitations

- **No linearizable reads** — `GET` does not use Raft read indices or leases.
- **HTTP RPC only** — no TLS or authentication between nodes or clients.
- **Single-threaded locking** — fine for learning and small clusters, not tuned for production load.
- **No cluster membership changes** — fixed peer set at startup.
- **No snapshots** — log grows until manually managed.

## References

- [In Search of an Understandable Consensus Algorithm (Raft)](https://raft.github.io/raft.pdf)
- [Raft user study site](https://raft.github.io/)

## License

No license file is included yet; add one if you plan to distribute this project.
