# Rust MongoDB-compatible database server

A native Rust server that speaks the MongoDB wire protocol. It is built to work
with **unmodified official MongoDB drivers** over
`mongodb://localhost:27017`.

Correctness > compatibility > reliability > performance.

## Layout

| Crate | Purpose |
|---|---|
| `crates/bson` | Hand-written BSON 1.1: values, encoding, canonical sort order |
| `crates/wire-protocol` | `OP_MSG`, `OP_QUERY`, `OP_REPLY`, framing and checksums |
| `crates/query-engine` | MQL matching, paths, updates, projection, sort |
| `crates/indexing` | B-tree indexes: compound, unique, sparse, partial, TTL, hidden, multikey |
| `crates/storage` | Persistent logs, WAL, crash recovery, catalog, cache, maintenance |
| `crates/aggregation` | Pipeline stages, accumulators and expressions |
| `crates/auth` | SCRAM-SHA-1/256, users, built-in roles and authorization |
| `crates/replication` | Oplog entries, resume tokens, change-stream cursor |
| `crates/monitoring` | Counters, histograms, `serverStatus`/`dbStats`/`collStats` |
| `crates/server` | Command dispatch, cursors, sessions, transactions, CRUD |
| `crates/mongod` | `rustmongod` binary: CLI, tokio listener, per-connection tasks |

## Build

Cargo cannot reach the network on this machine, so always build offline:

```powershell
$env:CARGO_NET_OFFLINE='true'
cargo build -p mongod
```

The binary is `target/debug/rustmongod.exe` (or `target/release/rustmongod.exe`).

## Run

```powershell
.\target\debug\rustmongod.exe --port 27017 --dbpath .\data --bind_ip 127.0.0.1
```

Flags: `--port`, `--dbpath`, `--bind_ip` (comma-separated), `--bind_ip_all`,
`--logpath`, `--auth`, `--maxIncomingConnections`,
`--wiredTigerCacheSizeGB`, `--help`. `--fork` is rejected (Windows has no
daemon fork); run the process under a supervisor instead.

Connect with any official driver:

```js
const client = new MongoClient('mongodb://127.0.0.1:27017/?directConnection=true');
await client.connect();
await client.db('app').collection('docs').insertOne({ _id: 1, hello: 'world' });
```

## Footprint

The release binary is ~2.6 MB, idles at ~6.5 MB RSS and 6-9 OS threads, and
starts in milliseconds. Defaults are tuned for a laptop-scale server:

- tokio worker threads: `min(cores, 4)`; override with `RUSTMONGOD_WORKERS`.
- document cache budget: 16 MiB; override with `--wiredTigerCacheSizeGB`.
- one background maintenance thread per process (checkpoint/compaction/TTL).
- documents are never all held in RAM: storage keeps per-document locators and
  reads payloads with positional I/O through the bounded cache.

## Tests

Rust unit and integration tests:

```powershell
$env:CARGO_NET_OFFLINE='true'; cargo test --workspace
```

Official Node driver compatibility suite (13 areas, including auth,
transactions, concurrency and crash recovery):

```powershell
cd tests\node
npm install
node --test compat.test.mjs
```

Benchmark harness:

```powershell
cd tests\node
node bench.mjs --docs=20000
```

## Documentation

- `docs/COMPATIBILITY.md` — what is supported and the explicit unsupported list.
- `docs/BENCHMARKS.md` — reproducible harness and sample results.

## Notes

- Users persist in `admin.system.users`; with `--auth`, the first `createUser`
  on an empty user store bootstraps an administrator.
- Committed writes survive abrupt termination; recovery scans data logs and
  replays the WAL. This is covered by the compatibility suite.
- Dependency-light and offline-buildable by design. New crates must already
  exist in the local cargo registry cache.
