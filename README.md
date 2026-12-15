# Distributed Object Store

A Go service that stores binary objects across four workers. Clients use an HTTP
API to upload, download, list, delete, and update object metadata. The controller
splits uploads into 1,000,000-byte chunks and stores two copies of each chunk on
different workers. It verifies SHA-256 checksums during downloads, retries reads
from another replica when a copy is unavailable or corrupt, and repairs replicas
when a verified copy survives.

## Choose a deployment

| | SQLite | Raft |
| --- | --- | --- |
| Compose file | [`compose.yaml`](compose.yaml) | [`compose.raft.yaml`](compose.raft.yaml) |
| Controllers | One controller with a persistent SQLite database | Three controllers with replicated metadata and a two-controller quorum |
| Client endpoint | `localhost:8080` by default | Elected leader on port `8080`, `8082`, or `8083` by default |
| Controller failure | Restart the controller with its existing volume | The two surviving controllers can elect a leader |
| Deletion | Removes chunk files and metadata. Retry if a worker is unavailable. | Commits a logical deletion and retains chunk files. |

Both deployments store chunk files on the four workers. Each service has its own
named volume. Run one deployment at a time with the default ports.
`docker compose down` preserves the volumes. Adding `-v` removes the stored data.

## Quick start with SQLite

From the repository root, use Docker with Compose, `curl`, and `jq`.

```bash
docker compose up --build -d --wait
API="http://localhost:${CONTROLLER_PORT:-8080}"
curl -fsS "$API/internal/workers" | jq '.workers[] | {worker_id, status}'
```

Wait until the endpoint reports four healthy workers before running the example.
The following commands upload a file with custom metadata, read its manifest,
and compare the downloaded bytes with the original.

```bash
EXAMPLE_DIR=$(mktemp -d)
printf 'Hello from the object store\n' > "$EXAMPLE_DIR/original.txt"

OBJECT_ID=$(curl -fsS \
  -F "file=@$EXAMPLE_DIR/original.txt;type=text/plain" \
  -F 'metadata={"source":"quickstart"}' \
  "$API/api/v1/objects" | jq -er '.object_id')

curl -fsS "$API/api/v1/objects/$OBJECT_ID/metadata" | jq .
curl -fsS "$API/api/v1/objects/$OBJECT_ID" -o "$EXAMPLE_DIR/download.txt"
cmp "$EXAMPLE_DIR/original.txt" "$EXAMPLE_DIR/download.txt"
```

Delete the example object and stop the stack when finished.

```bash
curl -fsS -X DELETE "$API/api/v1/objects/$OBJECT_ID"
docker compose down
```

## Run with Raft

```bash
docker compose -f compose.raft.yaml up --build -d --wait
for port in "${RAFT_CONTROLLER1_PORT:-8080}" "${RAFT_CONTROLLER2_PORT:-8082}" "${RAFT_CONTROLLER3_PORT:-8083}"; do
  curl -fsS "http://localhost:$port/internal/leader" | jq --arg port "$port" '. + {port: $port}'
done
```

Set `API` to the URL of the controller reporting `"is_leader": true`. Rerun
discovery if an election is still in progress. Check `/internal/workers` on the
leader and wait for four healthy workers before uploading.
Followers return `503` with `Retry-After` and a `leader_id` when known. If an
upload loses its connection during failover, check the object list before
retrying because the manifest may already have committed.

Keep each controller's Raft volume across restarts. The deployment has a fixed
three-voter configuration. With fewer than two controllers available, object
requests cannot establish quorum. Stop the stack with
`docker compose -f compose.raft.yaml down`.

## Object API

| Method | Path | Behavior |
| --- | --- | --- |
| `POST` | `/api/v1/objects` | Upload one multipart `file` and an optional `metadata` JSON string map. Returns `201` with the object ID and manifest. |
| `GET` | `/api/v1/objects` | List visible objects. |
| `GET` | `/api/v1/objects/{object_id}` | Return the original bytes and content type. |
| `GET` | `/api/v1/objects/{object_id}/metadata` | Return checksums, ordered chunks, replica locations, and custom metadata. |
| `PATCH` | `/api/v1/objects/{object_id}/metadata` | Merge string values from `{"custom_metadata":{"key":"value"}}`. |
| `DELETE` | `/api/v1/objects/{object_id}` | Return `204` when deletion completes for the selected backend. |

## Storage and recovery

- **Writes.** A worker checks a chunk's size and SHA-256 before publishing the
  file atomically. The controller publishes the manifest after every chunk has
  two acknowledged copies. In Raft mode the manifest also commits through quorum.
- **Reads and repair.** The controller reconstructs a download in chunk order
  and verifies the complete object before sending it. A background pass checks
  replicas and restores redundancy from a surviving valid copy. Losing both
  copies of any chunk makes its object unrecoverable.
- **Cleanup.** SQLite uses tombstones to track unfinished deletions. An explicit
  startup garbage-collection request can inventory all four workers and reclaim
  confirmed orphan chunks. Raft keeps worker files from logical deletes, failed
  uploads, and stale placements. See the [SQLite GC walkthrough](Demo.md#9-gc-dry-run).
- **Deployment limits.** The HTTP services assume a trusted network and ship
  without authentication or TLS. Uploads are capped at 1 GiB including multipart
  overhead. Large uploads and verified downloads use temporary disk space.

## Development and further reading

Run the default checks with Go 1.27.4 or newer. The race detector also needs a C
compiler.

```bash
go test ./...
go test -race ./...
go vet ./...
```

Run the Raft Compose integration suite to exercise leader failover and quorum
loss.

```bash
OBJECTSTORE_RAFT_E2E=1 go test ./tests -run '^TestRaftCompose$' -v -count=1 -timeout=12m
```

The entry points live in [`cmd/controller`](cmd/controller) and
[`cmd/worker`](cmd/worker). [`internal/controller`](internal/controller) handles
the object API, placement, and repair. [`internal/metadata`](internal/metadata)
contains the metadata backends. [`internal/worker`](internal/worker) and
[`internal/storage`](internal/storage) handle worker HTTP and chunk files.

- [Demo and integration tests](Demo.md) cover worker failure, corrupt replicas,
  persistence, garbage collection, and retrying partial deletion.
- [Benchmark procedure](benchmarks/README.md) explains how to reproduce TCP
  delay, loss, bandwidth, and controller failover experiments.
- [Benchmark results](benchmarks/results/README.md) include charts, raw data,
  and recovery timings for SQLite and Raft.
