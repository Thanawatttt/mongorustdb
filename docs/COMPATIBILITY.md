# Compatibility

This server speaks the MongoDB wire protocol directly and is exercised by the
unmodified official Node.js driver (`mongodb` v6) in `tests/node/compat.test.mjs`.
The suite covers 13 areas: connect string, database/collection creation, BSON
types, CRUD, query operators, update operators, aggregation, indexes, error
responses, authentication, transactions, concurrency, and restart recovery.

Run it with:

```powershell
$env:CARGO_NET_OFFLINE='true'; cargo build -p mongod
cd tests/node; npm install
node --test compat.test.mjs
```

`maxWireVersion` is 17 (MongoDB 6.0). Only the simple collation is implemented.

## Supported

### Wire protocol
- `OP_MSG` with body section 0 and document sequence section 1, including the
  optional CRC-32C checksum on decode.
- `OP_QUERY` limited to the `$cmd` namespace (legacy handshake) and `OP_REPLY`.
- Streaming `hello` (`topologyVersion` + `maxAwaitTimeMS` + `exhaustAllowed`)
  with `moreToCome` replies, so the driver monitor uses the streaming protocol.
- 48 MB frame cap and torn-frame rejection.

### Handshake and sessions
- `hello` / `isMaster` / `ismaster`: `maxWireVersion` 17, `minWireVersion` 0,
  `topologyVersion`, `connectionId`, `logicalSessionTimeoutMinutes`,
  `compression: []`, and per-connection `connectionStatus`.
- `lsid` is stored per connection; `txnNumber` is validated against the active
  transaction. `endSessions` is accepted as a no-op.

### BSON
- Every BSON 1.1 type, including `Decimal128`, `ObjectId`, `Timestamp`,
  `DBPointer`, code-with-scope, and `MinKey`/`MaxKey`.
- Insertion-ordered documents with duplicate keys preserved.
- MongoDB's canonical cross-type sort order for comparisons, including numeric
  type unification and NaN handling.
- `Decimal128` values are stored, encoded, and compared as their 16-byte value,
  and round-trip through drivers. Decimal128 *arithmetic* is not implemented.

### CRUD and queries
- `insert`, `update`, `delete`, `find`, `findAndModify`, `bulkWrite`, `count`,
  `distinct`, `aggregate`, `getMore`, `killCursors`.
- Ordered and unordered write batches, `writeErrors`, upserts, replacement
  documents, `_id` immutability, and duplicate-key errors (code 11000).
- `find` options: `filter`, `sort`, `projection`, `skip`, `limit`,
  `batchSize`/`singleBatch`, and `hint` by index name or key pattern.
- `explain` for `find`, returning `queryPlanner` (`IXSCAN`/`COLLSCAN` with
  `SORT`/`SKIP`/`LIMIT` input stages) and `executionStats`.
- Query operators: `$eq $ne $gt $gte $lt $lte $in $nin $and $or $not $nor
  $exists $type $regex $elemMatch $all $size $mod`, dotted paths with array
  traversal, and type bracketing.
- Update operators: `$set $unset $inc $mul $min $max $rename $push $pull
  $addToSet $pop $currentDate $setOnInsert $bit`, plus `$each/$slice/$sort/
  $position` push modifiers and query-form `$pull`.
- Conflicting operators on the same path are rejected with code 40
  (`ConflictingUpdateOperators`), matching MongoDB.
- Implicit collection creation on insert/upsert.
- Read-modify-write commands (`update`, `delete`, `findAndModify`, `bulkWrite`)
  serialize per collection, so concurrent `$inc` updates do not lose increments.

### Aggregation
Stages: `$match` (including `$expr`), `$project`, `$group`, `$sort`, `$limit`,
`$skip`, `$unwind`, `$lookup` (localField/foreignField and `let`+pipeline),
`$count`, `$addFields`, `$set`, `$unset`, `$replaceRoot`, `$replaceWith`,
`$sortByCount`.

Accumulators: `$sum $avg $min $max $first $last $push $addToSet $count
$mergeObjects`, with int/double promotion.

Expressions: arithmetic, comparison, boolean, `$cond`/`$switch`/`$let`, string
operators, array/set operators, `$map`/`$filter`/`$reduce`/`$range`, object
operators, type conversion, date parts, and `$dateToString`.

### Indexes
- Ascending/descending single-field and compound indexes, unique, sparse,
  partial (`partialFilterExpression`), TTL (`expireAfterSeconds`), hidden, and
  multikey (array) indexes.
- Index maintenance is transactional with the write batch; unique violations
  abort the whole batch before any mutation is applied.
- Hinted or planner-selected indexes always return a candidate superset that
  the matcher re-checks.

### Authentication and roles
- SCRAM-SHA-256 and SCRAM-SHA-1 (`saslStart`/`saslContinue`) and legacy
  `authenticate`.
- `createUser`, `dropUser`, `usersInfo`; users persist in `admin.system.users`
  and are reloaded at startup.
- Built-in roles: `read`, `readWrite`, `dbAdmin`, `userAdmin`, `root`.
- With `--auth`, the first `createUser` on an empty user store is allowed
  unauthenticated (bootstrap). Every other command requires login.

### Transactions
- Transactions start with `startTransaction: true` on the first command or the
  `startTransaction` command; `txnNumber` must match.
- Writes are buffered as a session overlay and committed as one storage batch,
  so cross-collection commit is atomic. `abortTransaction` discards the overlay.
- Uncommitted changes are invisible to other sessions.

### Change streams
- `aggregate` with a leading `$changeStream`, scoped to one collection or one
  database.
- `resumeAfter` / `startAfter`, `operationTypes`, and `fullDocument` modes
  (`default`, `updateLookup`, `whenAvailable`, `required`).
- `getMore` returns new events and `postBatchResumeToken`.
- Backed by a persisted `local.oplog.rs` collection.

### Administration and monitoring
- `listDatabases`, `listCollections`, `listIndexes`, `createIndexes`,
  `dropIndexes`, `create`, `drop`, `dropDatabase`, `collStats`, `dbStats`,
  `serverStatus`, `ping`, `buildInfo`, `getParameter`, `hostInfo`,
  `getCmdLineOpts`, `whatsmyuri`, `getLastError`.
- `dropDatabase` on a missing database returns `ok: 1`, like MongoDB.
- `serverStatus` reports connections, uptime, and surfaced storage counters.

### Persistence
- Per-collection append-only CRC-protected record logs with positional I/O and
  an in-memory locator; the whole database is not held in RAM.
- Global WAL with one record per batch for cross-collection atomicity.
- Recovery scans logs, truncates torn tails, replays WAL records above the
  applied LSN, and rebuilds indexes.
- Atomically replaced CRC-protected catalog and per-collection metadata.
- Bounded FIFO document cache with a byte budget.
- Background maintenance: checkpoint, compaction, and TTL expiry.
- Abrupt process termination is recovered from the WAL; this is tested.

### CLI
`--port`, `--dbpath`, `--bind_ip` (comma-separated), `--bind_ip_all`, `--logpath`,
`--auth`, `--maxIncomingConnections`, `--wiredTigerCacheSizeGB` (maps to the
in-memory document cache budget), `--help`.

## Not supported (explicit)

These return an error or are ignored. Do not assume MongoDB behavior for them.

- **Compression**: `OP_COMPRESSED`, snappy/zstd/zlib negotiation. The server
  advertises `compression: []`.
- **Decimal128 arithmetic**: storage/round-trip/compare only.
- **Non-simple collations**; collation-aware indexes, queries, and comparisons.
- **`$expr` in `find` filters** (`$expr` works inside aggregation `$match`).
- **`$where`, `$text`, `$jsonSchema`** query operators.
- **Positional update paths** `$`, `$[]`, and `arrayFilters`.
- **Pipeline updates** (`update` with an array pipeline).
- **`$out` and `$merge`** stages, and `$facet`, `$bucket`, `$bucketAuto`,
  `$sample`, `$graphLookup`, `$setWindowFields`, `$densify`, `$fill`,
  `$unionWith`, `$documents`, `$geoNear`, `$search`.
- **Index types other than ascending/descending**: no text, hashed, wildcard,
  2d, 2dsphere, or geo indexes. Unsupported index options are rejected at
  creation.
- **Partial indexes in the query planner**: they are maintained and enforce
  uniqueness, but the planner skips them; they are still listable.
- **`explain` for commands other than `find`** (aggregate, update, delete);
  cursor explain options are not honored.
- **`renameCollection`, `validate`, `reIndex`, `compact`, `profiler`,
  `killOp`, `mapReduce`**.
- **Cluster-wide change streams** and `startAtOperationTime`; use
  `resumeAfter`/`startAfter` with a database- or collection-scoped stream.
- **Blocking change-stream `getMore`** (`awaitData`/`maxAwaitTimeMS`): empty
  batches are returned immediately. Drivers poll again, so this is observed as
  higher latency, not incorrectness.
- **Retryable writes and causal consistency**: `txnNumber`/`lsid` are accepted,
  but duplicate retry detection, `afterClusterTime`, and `$clusterTime` gossip
  are not implemented.
- **Read/write concern semantics**: fields are accepted and echoed, but
  `w: majority`, `j: true`, and non-local read concerns are not enforced.
- **Session catalog and timeouts**: `lsid`s live only on the connection;
  `endSessions` is a no-op.
- **`--fork`**: rejected with a clear message (including on Windows).
- **Authorization granularity**: built-in roles only; no custom roles,
  inherited roles, or per-collection privileges.
- **GridFS, `serverStatus` sub-sections, and untested driver helpers** are not
  claimed. GridFS uses ordinary CRUD and may work, but has no dedicated test.
