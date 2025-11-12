# Assumptions (rough)

* Vector dimension: **768** (float32 → 3,072 bytes per vector).
* Working dataset: **~10M vectors** (≈30 GB raw vector payload) to start.
* Read/write ratio: **90% reads / 10% writes** (common for embeddings).
* Per-node cluster: start with **3 nodes** for HA; plan to scale to 5–9 nodes and multi-shard architecture.
* Query type: **top-k ANN** (HNSW), sometimes with scalar filters (SQL `WHERE`).
* Deployment: containerized cloud VMs (no shared-block filesystem), S3 (or object store) available for snapshot storage.
* Strong consistency for writes is preferred (clients want confirmed writes), but stale follower reads are acceptable for faster queries.

If any of those assumptions are wrong, tell me which — I’ll adjust. Otherwise, here’s the roadmap.

# High-level design decision (recommended)

**Architecture = shardable, strong-write-consensus (Raft) + local ANN index per node + index snapshot shipping.**

Why:

* Your vector index (HNSW) is embedded in SQLite. Raft is a natural fit for ordering mutation commands (INSERT/DELETE) so every node can replay them and keep a consistent SQL state and index.
* HNSW insertion order and RNG may make perfect bitwise determinism hard — therefore combine **command replay** for correctness and **index snapshot shipping** from leader to followers to ensure identical/fast index state and faster recovery.
* Shard by keyspace (hash or tenant) — each shard is a separate Raft group, enabling horizontal scaling.

# Phase-by-phase roadmap

## Phase 0 — Local single-node correctness & deterministic behavior

**Goals:** make index rebuild deterministic or make snapshot/export reliable.

* Ensure vectorlite/HNSW can:

  * Export/serialize the index to disk (index file) and load it back reliably.
  * Or, if you prefer replay, make HNSW deterministic by fixing random seeds and removing non-deterministic behaviors (if possible).
* Use SQLite WAL mode and test atomicity of writes. Expose an API in the extension to dump/restore index files (index snapshot + metadata).
* Create an integration test: insert N vectors, export index, restore DB + index to a fresh node, run queries — compare results.

**Deliverables:** index serialize/deserialize API, deterministic replay knobs, unit tests for dump/restore.

---

## Phase 1 — Single Raft group (leader + followers) — strong-consistency writes

**Goals:** implement consensus so writes are durable & ordered; followers can serve reads (stale) or be redirected.
**Pattern:** Command-level Raft. Leader proposes commands; FSM.Apply executes SQL on SQLite and updates index.

**Design details**

* Use a mature Go Raft library (e.g. `hashicorp/raft` or `etcd/raft`) in a small control-plane process co-located with SQLite process (or embedded in same binary).
* Represent commands as compact protobuf messages (not raw SQL): `{Op: Insert/Delete, Table: name, RowID, Embedding}` or `{SQL: "...", params}`. Prefer structured commands because they’re easier to validate & evolve.
* **FSM.Apply** behavior (on commit): execute command against the local SQLite DB through SQLite C API (via `cgo` binding), let the vectorlite extension update its HNSW index as part of the same SQLite transaction (so DB and index are in-sync).

  * Important: Do **not** execute writes locally before proposing — propose to Raft and apply in FSM only after commit.
* Snapshotting: leader periodically creates snapshots (SQLite backup + serialized index file) and the Raft snapshot store ships them to followers.

  * Snapshot content = SQLite DB file (checkpointed) + index file(s) exported via extension API.
  * Store snapshots in a shared object store (S3) or allow Raft snapshot transfer via streaming.
* Followers on restart: restore latest snapshot, then replay log entries.

**Deliverables:** small cluster (3 nodes) where clients POST insert requests to any node → node forwards to leader or returns leader address → leader proposals via Raft → committed and applied to local SQLite and HNSW.

---

## Phase 2 — Read scaling & follower optimizations

**Goals:** reduce leader read bottleneck, provide low-latency reads.
**Options:**

* **Leader reads for strongly consistent results:** route reads to leader or use Raft ReadIndex (or linearizable reads).
* **Stale follower reads for latency:** allow followers to serve queries with `max_staleness` parameter. Good for low-latency but possibly stale.
* **Read-fanout architecture:** query multiple replicas per-shard in parallel and merge top-k results (use heuristics to limit per-replica candidates).

**Index snapshot tuning:**

* Periodic index export on leader after large batches of writes — followers swap to leader snapshot to ensure query performance parity.
* Optionally, maintain a small incremental index on followers for near-real-time inserts and merge with periodic leader snapshots.

**Deliverables:** read routing policy, query aggregator that merges partial results across replicas, API flags for consistency vs latency.

---

## Phase 3 — Sharding (scale horizontally)

**Goals:** split dataset across shards, each shard is its own Raft group.
**Options for shard key:**

* **Hash-based (consistent hash)** on vector ID or tenant ID (good uniformity).
* **Range-based** on numeric IDs if queries often involve ranges.

**Architecture:**

* **Shard map**: a small central metadata service (itself Raft-backed) maps key → shard. Initially the shard map can be static config.
* **Shard placement**: each shard has 3–5 replicas. Nodes can host multiple shards.
* **Client routing**: clients query a gateway/coordinator that looks up shard map and routes the request to the correct shard leader(s).
* **Cross-shard search**: for global queries, gateway fan-outs the ANN query to all shards (or a selected subset) and merges results (keep top-k across shards).

  * To optimize, use **shard pruning** via metadata filters or precomputed vector-to-shard bloom filters.

**Data rebalancing:**

* When adding shards or moving ranges: snapshot the shard on source leader, transfer snapshot to target nodes, bootstrap Raft group in new nodes, update shard map via a configuration Raft command, then start serving traffic.

**Deliverables:** shard manager + coordinator, cross-shard query merging, rebalancer that transfers snapshots.

---

## Phase 4 — Performance tuning & advanced features

**Goals:** make production-ready: caching, compression, incremental snapshots, security, monitoring.

* **Index optimizations:** compress vectors on disk, quantize if acceptable (e.g. 8-bit), tune HNSW parameters (efConstruction, efSearch).
* **Snapshot chunking** and parallel transfer to reduce downtime during rebalance.
* **Cold/warm storage:** create tiering: hot shards in memory, cold shards on disk.
* **Backups & point-in-time recovery:** periodically persist snapshots to S3 and keep a change-log of commands.
* **Security:** TLS for raft & client RPCs, mutual auth, RBAC for SQL.
* **Observability:** metrics (Raft: term, leader, commitIndex; query latency; index memory; snapshot durations) + tracing + alerts.

**Deliverables:** production checklist, monitoring dashboards, HA failover drills.

# Concrete implementation notes (Raft + SQLite + vectorlite)

### Command vs WAL shipping

* **Prefer command-level Raft** (structured insert/delete commands) for simplicity and cross-platform correctness. This ensures the same ordered mutations apply on followers.
* **WAL shipping** (shipping raw SQLite WAL frames) is possible but brittle: depends on SQLite's binary format and WAL checkpoints; more complex for HNSW side-car index.

### FSM.Apply pseudocode

(This must run the SQLite ops using the same API the extension expects.)

```go
// Pseudocode in Go for raft FSM.Apply
func (f *FSM) Apply(logEntry *raft.Log) interface{} {
    var cmd Command // protobuf: Op/ID/Embedding/Metadata/SQL
    mustDecode(logEntry.Data, &cmd)

    // Begin SQLite transaction
    tx, err := f.sqliteDB.Begin()
    if err != nil { return err }

    // Execute structured operation via vectorlite extension API:
    switch cmd.Op {
    case InsertOp:
        // vectorlite handles storing vector & updating HNSW inside same tx
        _, err = tx.Exec("INSERT INTO my_vectors(rowid, vector_embedding, meta) VALUES (?, ?, ?)",
                         cmd.ID, cmd.VectorBytes, cmd.Meta)
    case DeleteOp:
        _, err = tx.Exec("DELETE FROM my_vectors WHERE rowid = ?", cmd.ID)
    }

    if err != nil {
        tx.Rollback()
        return err
    }
    // Commit makes both SQLite state and extension index consistent.
    err = tx.Commit()
    if err != nil { return err }
    return nil
}
```

### Snapshots (what to snapshot)

* Snapshot components:

  1. **SQLite DB file** (backup/consistent copy via sqlite3_backup API or checkpoint+copy).
  2. **HNSW/index file** exported by vectorlite (binary blob).
  3. **Shard metadata** (mapping, last applied index/term).
* Snapshot restore: stop query service, overwrite local DB + index files, reopen DB and index, then continue.

### Determinism & HNSW

* If HNSW insertion behavior is not deterministic, rely on **leader-built index snapshots**. Let followers serve queries after they receive the index snapshot to match leader query characteristics.
* Alternatively, ensure the extension can be built so replays produce equivalent topology by seeding RNG predictably and avoiding non-deterministic merges.

# Operational & testing checklist

## Tests to write

* Leader failure & leader election: ensure writes continue (commit only after majority).
* Snapshot/restore: take snapshot while writing, restore on follower, verify queries match.
* Partition tests: simulate network partition and test split-brain safety.
* Rebalance: move shard between nodes, verify no data loss and queries succeed.
* Load test: ingest high-throughput inserts and measure index rebuild times.

## Metrics to capture

* Raft: currentTerm, leader, commitIndex, lastApplied.
* Snapshot: last snapshot time, size, duration.
* Index: memory usage, nodes in HNSW, efConstruction/efSearch values.
* Query: p50/p95/p99 latency, QPS, top-k accuracy.

## Backup & DR

* Periodic snapshots uploaded to S3 (keep last N).
* Store manifest mapping snapshots to raft log index/term.
* Test restore from cold backup to new cluster.

# Trade-offs (short)

* **Command-replay + snapshots**: more complex but generally safest for embedded index.
* **Bulk WAL shipping**: potentially faster to replicate bytes, but brittle and harder to integrate with side-car index files.
* **Sharding**: increases complexity (rebalancer, shard map) but is required for large-scale vectors.

# Technology stack (recommended)

* **Raft**: `github.com/hashicorp/raft` or `go.etcd.io/etcd/raft/v3` (Hashicorp easier to get running).
* **SQLite binding**: `modernc.org/sqlite` or `github.com/mattn/go-sqlite3` (cgo); use the C sqlite API for backups/restore.
* **Vector extension**: your `vectorlite` extension inside SQLite (already).
* **Snapshot store**: S3 compatible (minio) or local FS for tests.
* **API**: gRPC for inter-node communication + HTTP/gRPC gateway for client queries.
* **Orchestration**: Kubernetes (StatefulSets) or Docker-compose for dev.

# First 3 practical steps to prototype (what I can provide now)

1. **Phase 0 proof:** add `ExportIndex(path)` & `ImportIndex(path)` APIs to `vectorlite` and test dump/restore locally.
2. **Phase 1 skeleton:** small Go program that:

   * embeds SQLite with vectorlite,
   * integrates `hashicorp/raft`,
   * implements FSM.Apply which executes structured protobuf commands against SQLite (no index snapshotting yet).
   * runs 3 processes locally and demonstrates insert → raft commit → follower apply.
3. **End-to-end test harness:** automated script that:

   * spins up 3 nodes, inserts N vectors, kills leader, brings it back, verifies data consistency & performs an index snapshot/restore.

If you want, I’ll produce a **Phase 1 prototype** (Go code: Raft cluster + FSM that applies structured vector insert/delete commands to SQLite + vectorlite). I can also produce the **Export/Import index** pseudo-code for vectorlite if you want to modify the extension.

Which prototype would you like me to generate first:
A) **Index export/import** (C/SQLite extension changes pseudo-code + tests) — good Phase 0; or
B) **Raft + SQLite FSM skeleton in Go** (Phase 1 end-to-end prototype)?

(If you prefer, I can skip asking and just produce **B** immediately.)
