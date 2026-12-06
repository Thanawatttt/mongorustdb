# Benchmarks

These numbers are a smoke-level baseline for regression detection, not a
comparison against MongoDB. They are machine-specific and depend on storage
sync settings, build profile, and the OS page cache.

## Harness

`tests/node/bench.mjs` starts a fresh `rustmongod`, runs a fixed workload with
the official Node driver, and prints per-phase throughput as JSON.

```powershell
$env:CARGO_NET_OFFLINE='true'; cargo build -p mongod
cd tests/node
npm install
node bench.mjs --docs=20000
```

Release build (much faster; also validates the release profile):

```powershell
$env:CARGO_NET_OFFLINE='true'; cargo build --release -p mongod
cd tests/node
$env:BENCH_EXE='target/release/rustmongod.exe'
node bench.mjs --docs=20000
```

Workload:
- `insertMany` in batches of 1000, `ordered: false`.
- 2000 random point reads by `_id`.
- 200 hinted range queries on a `group` index, `limit(100)`.
- 2000 `updateOne` operations with `$inc`.
- 10 `$group` aggregations over 100 groups.
- One full `find({}).toArray()` scan.

The default server configuration uses `sync_on_commit: true`, so insert and
update throughput includes WAL fsyncs.

## Sample result

Windows 11, Rust 1.100.0, release build (`cargo build --release -p mongod`),
20,000 documents, local loopback, default lightweight runtime (4 worker
threads, 16 MiB document cache):

```
insertMany                      20000 ops    14112.5 ms     1417 ops/s
findOne by _id                   2000 ops      432.2 ms     4627 ops/s
indexed range find                200 ops      643.5 ms      311 ops/s
updateOne $inc                   2000 ops     2018.3 ms      991 ops/s
aggregate group/count              10 ops      443.7 ms       23 ops/s
toArray full scan                   1 ops      137.9 ms
```

The debug build is roughly 2–4x slower on the same workload and is only meant
for correctness runs.

Interpretation:
- Insert throughput is dominated by per-batch durability (`fsync` per batch).
- Point reads benefit from the `_id_` index and the bounded document cache.
- Range queries fetch up to 100 documents per query through positional reads;
  this is I/O-bound on the debug build.
- The aggregation phase includes building 100 groups ten times; it is a
  functional smoke test rather than an optimized analytic path.
- A full scan reads every document through the locator; there is no query
  projection pushdown beyond field projection.

Record release-build numbers when changing storage layout, the WAL, the cache,
or the query planner. Use the same `--docs` value and machine when comparing.
