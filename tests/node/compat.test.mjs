import test, { before, after } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import net from 'node:net';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  MongoClient,
  ObjectId,
  Decimal128,
  Long,
  Timestamp,
  Binary,
  BSONRegExp,
} from 'mongodb';

const here = path.dirname(fileURLToPath(import.meta.url));
const root = path.resolve(here, '..', '..');
const exe = path.join(root, 'target', 'debug', 'rustmongod.exe');
const scratch = path.join(root, 'target', 'it-suite');

function wait(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function portOpen(port) {
  return await new Promise((resolve) => {
    const socket = net.connect({ host: '127.0.0.1', port });
    socket.setTimeout(250);
    socket.once('connect', () => {
      socket.destroy();
      resolve(true);
    });
    socket.once('timeout', () => {
      socket.destroy();
      resolve(false);
    });
    socket.once('error', () => resolve(false));
  });
}

async function waitForPort(port, deadlineMs = 15000) {
  const start = Date.now();
  while (Date.now() - start < deadlineMs) {
    if (await portOpen(port)) return;
    await wait(100);
  }
  throw new Error(`server on port ${port} did not start`);
}

async function waitForPortClosed(port, deadlineMs = 5000) {
  const start = Date.now();
  while (Date.now() - start < deadlineMs) {
    if (!(await portOpen(port))) return;
    await wait(50);
  }
}

async function startServer({ port, dbpath, auth = false, clean = true, attempts = 20 }) {
  if (clean) fs.rmSync(dbpath, { recursive: true, force: true });
  fs.mkdirSync(dbpath, { recursive: true });
  const args = ['--port', String(port), '--dbpath', dbpath, '--bind_ip', '127.0.0.1'];
  if (auth) args.push('--auth');
  let lastOutput = '';
  for (let attempt = 0; attempt < attempts; attempt += 1) {
    const child = spawn(exe, args, { stdio: ['ignore', 'pipe', 'pipe'] });
    let output = '';
    child.stdout.on('data', (chunk) => { output += chunk.toString(); });
    child.stderr.on('data', (chunk) => { output += chunk.toString(); });
    const exited = new Promise((resolve) => child.once('exit', resolve));
    try {
      await waitForPort(port);
    } catch {
      lastOutput = output;
      if (child.exitCode === null) child.kill();
      await Promise.race([exited, wait(1000)]);
      await waitForPortClosed(port, 1000);
      await wait(100 * (attempt + 1));
      continue;
    }
    const client = new MongoClient(`mongodb://127.0.0.1:${port}/?directConnection=true`, {
      serverSelectionTimeoutMS: 5000,
      monitorCommands: false,
    });
    try {
      await client.connect();
    } catch {
      lastOutput = output;
      try { await client.close(); } catch {}
      if (child.exitCode === null) child.kill();
      await Promise.race([exited, wait(1000)]);
      await waitForPortClosed(port, 1000);
      await wait(100 * (attempt + 1));
      continue;
    }
    return {
      child,
      client,
      port,
      dbpath,
      auth,
      get output() { return output; },
      async stop() {
        try { await client.close(); } catch {}
        if (child.exitCode === null) child.kill();
        await Promise.race([exited, wait(5000)]);
        await waitForPortClosed(port, 3000);
      },
    };
  }
  throw new Error(
    `server on port ${port} did not start after ${attempts} attempts\nserver output:\n${lastOutput}`,
  );
}

const plainPort = 27021;
let plain;

before(async () => {
  fs.mkdirSync(scratch, { recursive: true });
  plain = await startServer({ port: plainPort, dbpath: path.join(scratch, 'plain') });
});

after(async () => {
  await plain?.stop();
});

test('connect string and handshake identify a standalone MongoDB 6.0 server', async () => {
  const hello = await plain.client.db('admin').command({ hello: 1 });
  assert.equal(hello.ok, 1);
  assert.equal(hello.isWritablePrimary, true);
  assert.equal(hello.maxWireVersion, 17);
  assert.ok(hello.topologyVersion);
  assert.equal(hello.setName, undefined);
  const status = await plain.client.db('admin').command({ serverStatus: 1 });
  assert.equal(status.ok, 1);
  assert.ok(status.uptime >= 0);
  assert.ok(status.connections);
});

test('databases and collections are created implicitly and listed', async () => {
  const db = plain.client.db('created');
  await db.dropDatabase();
  await db.collection('implicit').insertOne({ _id: 1 });
  const names = (await db.listCollections().toArray()).map((info) => info.name);
  assert.ok(names.includes('implicit'));
  const databases = (await plain.client.db('admin').command({ listDatabases: 1 })).databases;
  assert.ok(databases.some((entry) => entry.name === 'created'));
});

test('BSON types round-trip through the official driver', async () => {
  const db = plain.client.db('types');
  await db.dropDatabase();
  const coll = db.collection('values');
  const oid = new ObjectId();
  const when = new Date('2024-02-03T04:05:06.789Z');
  const big = Long.fromString('9223372036854775806');
  const stamp = new Timestamp({ t: 1700000000, i: 7 });
  const document = {
    _id: 'types',
    oid,
    when,
    big,
    small: 42,
    ratio: 1.5,
    bytes: new Binary(Buffer.from([1, 2, 3, 255]), 0),
    rx: new BSONRegExp('^ab+c$', 'i'),
    stamp,
    decimal: Decimal128.fromString('1.2500'),
    nested: { a: [1, 'two', null, true] },
    nothing: null,
  };
  await coll.insertOne(document);
  const found = await coll.findOne({ _id: 'types' });
  assert.ok(found.oid.equals(oid));
  assert.equal(found.when.toISOString(), when.toISOString());
  assert.ok(found.big.equals(big));
  assert.equal(found.small, 42);
  assert.equal(found.ratio, 1.5);
  assert.deepEqual([...found.bytes.buffer], [1, 2, 3, 255]);
  assert.ok(found.rx instanceof RegExp);
  assert.equal(found.rx.source, '^ab+c$');
  assert.equal(found.rx.flags, 'i');
  assert.equal(found.stamp.t, stamp.t);
  assert.equal(found.stamp.i, stamp.i);
  assert.equal(found.decimal.toString(), '1.2500');
  assert.deepEqual(found.nested, document.nested);
  assert.equal(found.nothing, null);
});

test('CRUD supports insert, find, replace, update, upsert and delete', async () => {
  const coll = plain.client.db('crud').collection('items');
  await coll.deleteMany({});
  const many = await coll.insertMany([
    { _id: 1, name: 'one', qty: 1 },
    { _id: 2, name: 'two', qty: 2 },
  ]);
  assert.equal(many.insertedCount, 2);
  assert.deepEqual((await coll.find({ qty: { $gte: 2 } }).toArray()).map((d) => d._id), [2]);
  await coll.replaceOne({ _id: 1 }, { _id: 1, name: 'uno', qty: 10 });
  const replaced = await coll.findOne({ _id: 1 });
  assert.equal(replaced.name, 'uno');
  assert.equal(replaced.qty, 10);
  const updated = await coll.updateMany({ qty: { $lt: 11 } }, { $set: { seen: true } });
  assert.equal(updated.modifiedCount, 2);
  const upsert = await coll.updateOne({ _id: 3 }, { $set: { name: 'three' } }, { upsert: true });
  assert.equal(upsert.upsertedCount, 1);
  assert.equal(upsert.upsertedId, 3);
  const fm = await coll.findOneAndDelete({ _id: 3 });
  assert.equal(fm._id, 3);
  assert.equal(await coll.countDocuments({}), 2);
});

test('query operators match MongoDB semantics', async () => {
  const coll = plain.client.db('queries').collection('docs');
  await coll.deleteMany({});
  await coll.insertMany([
    { _id: 1, n: 1, tags: ['a', 'b'], nested: { x: 5 }, items: [{ k: 1 }, { k: 2 }] },
    { _id: 2, n: 2, tags: ['b'], nested: { x: 9 }, other: true },
    { _id: 3, n: 3, tags: [], nested: { x: 12 } },
    { _id: 4, n: 4, title: 'hello world' },
  ]);
  const ids = async (filter) => (await coll.find(filter).sort({ _id: 1 }).toArray()).map((d) => d._id);
  assert.deepEqual(await ids({ n: { $in: [1, 3] } }), [1, 3]);
  assert.deepEqual(await ids({ n: { $nin: [1, 3] } }), [2, 4]);
  assert.deepEqual(await ids({ title: { $regex: 'hello' } }), [4]);
  assert.deepEqual(await ids({ tags: 'a' }), [1]);
  assert.deepEqual(await ids({ tags: { $all: ['a', 'b'] } }), [1]);
  assert.deepEqual(await ids({ tags: { $size: 0 } }), [3]);
  assert.deepEqual(await ids({ items: { $elemMatch: { k: { $gt: 1 } } } }), [1]);
  assert.deepEqual(await ids({ other: { $exists: true } }), [2]);
  assert.deepEqual(await ids({ n: { $type: 'int' } }), [1, 2, 3, 4]);
  assert.deepEqual(await ids({ $and: [{ n: { $gte: 2 } }, { n: { $lte: 3 } }] }), [2, 3]);
  assert.deepEqual(await ids({ $or: [{ n: 1 }, { n: 4 }] }), [1, 4]);
  assert.deepEqual(await ids({ n: { $not: { $gt: 2 } } }), [1, 2]);
  assert.deepEqual(await ids({ 'nested.x': { $gt: 8 } }), [2, 3]);
  const tags = await coll.distinct('tags');
  assert.deepEqual([...tags].sort(), ['a', 'b']);
});

test('update operators behave as documented', async () => {
  const coll = plain.client.db('updates').collection('docs');
  await coll.deleteMany({});
  await coll.insertOne({
    _id: 1,
    n: 10,
    m: 3,
    lo: 10,
    hi: 1,
    bits: 1,
    old: 'x',
    tags: ['b', 'a'],
    nested: { keep: 1, drop: 2 },
  });
  await coll.updateOne({ _id: 1 }, {
    $inc: { n: 5 },
    $mul: { m: 2 },
    $min: { lo: 5 },
    $max: { hi: 5 },
    $unset: { nested: '' },
    $rename: { old: 'renamed' },
    $push: { tags: { $each: ['c', 'd'], $sort: 1, $slice: 3 } },
    $currentDate: { updatedAt: true },
    $bit: { bits: { and: 1 } },
  });
  await coll.updateOne({ _id: 1 }, { $addToSet: { tags: 'a' } });
  const doc = await coll.findOne({ _id: 1 });
  assert.equal(doc.n, 15);
  assert.equal(doc.m, 6);
  assert.equal(doc.lo, 5);
  assert.equal(doc.hi, 5);
  assert.equal(doc.old, undefined);
  assert.equal(doc.renamed, 'x');
  assert.equal(doc.nested, undefined);
  assert.deepEqual(doc.tags, ['a', 'b', 'c']);
  assert.ok(doc.updatedAt instanceof Date);
  assert.equal(doc.bits, 1);
  await coll.updateOne({ _id: 1 }, { $pull: { tags: 'b' } });
  await coll.updateOne({ _id: 1 }, { $pop: { tags: 1 } });
  const pulled = await coll.findOne({ _id: 1 });
  assert.deepEqual(pulled.tags, ['a']);
});

test('aggregation pipeline supports lookup, group, unwind and projections', async () => {
  const db = plain.client.db('agg');
  await db.dropDatabase();
  const authors = db.collection('authors');
  const books = db.collection('books');
  await authors.insertMany([
    { _id: 1, name: 'ada' },
    { _id: 2, name: 'grace' },
  ]);
  await books.insertMany([
    { _id: 10, author: 1, title: 'a', sales: 5, tags: ['x', 'y'] },
    { _id: 11, author: 1, title: 'b', sales: 7, tags: ['y'] },
    { _id: 12, author: 2, title: 'c', sales: 11, tags: [] },
  ]);
  const joined = await books.aggregate([
    { $lookup: { from: 'authors', localField: 'author', foreignField: '_id', as: 'writer' } },
    { $unwind: '$writer' },
    { $group: { _id: '$writer.name', total: { $sum: '$sales' }, titles: { $push: '$title' } } },
    { $sort: { _id: 1 } },
    { $project: { _id: 0, name: '$_id', total: 1, titles: 1 } },
  ]).toArray();
  assert.deepEqual(joined, [
    { name: 'ada', total: 12, titles: ['a', 'b'] },
    { name: 'grace', total: 11, titles: ['c'] },
  ]);
  const counted = await books.aggregate([{ $match: { author: 1 } }, { $count: 'n' }]).toArray();
  assert.deepEqual(counted, [{ n: 2 }]);
  const added = await books.aggregate([
    { $addFields: { doubled: { $multiply: ['$sales', 2] } } },
    { $replaceRoot: { newRoot: { $mergeObjects: [{ _id: '$_id' }, { doubled: '$doubled' }] } } },
    { $sort: { _id: 1 } },
  ]).toArray();
  assert.deepEqual(added, [{ _id: 10, doubled: 10 }, { _id: 11, doubled: 14 }, { _id: 12, doubled: 22 }]);
});

test('indexes can be created, listed, hinted, and enforce uniqueness', async () => {
  const coll = plain.client.db('indexes').collection('docs');
  await coll.deleteMany({});
  await coll.insertMany([
    { _id: 1, email: 'a@example.com', age: 30, city: 'x' },
    { _id: 2, email: 'b@example.com', age: 40, city: 'y' },
  ]);
  const name = await coll.createIndex({ email: 1 }, { unique: true, name: 'email_unique' });
  assert.equal(name, 'email_unique');
  await coll.createIndex({ age: -1, city: 1 }, { name: 'age_city' });
  await coll.createIndex({ city: 1 }, { name: 'partial_city', partialFilterExpression: { age: { $gt: 35 } } });
  const indexNames = (await coll.listIndexes().toArray()).map((index) => index.name);
  assert.ok(indexNames.includes('_id_'));
  assert.ok(indexNames.includes('email_unique'));
  assert.ok(indexNames.includes('age_city'));
  assert.ok(indexNames.includes('partial_city'));
  const hinted = await coll.find({ age: { $gte: 35 } }).hint('age_city').sort({ age: -1 }).toArray();
  assert.deepEqual(hinted.map((doc) => doc._id), [2]);
  const explained = await coll
    .find({ age: { $gte: 35 } })
    .hint('age_city')
    .sort({ age: -1 })
    .explain('executionStats');
  assert.equal(explained.queryPlanner.winningPlan.inputStage.stage, 'IXSCAN');
  assert.equal(explained.queryPlanner.winningPlan.inputStage.indexName, 'age_city');
  assert.equal(explained.executionStats.nReturned, 1);
  await assert.rejects(
    () => coll.insertOne({ _id: 3, email: 'a@example.com', age: 50, city: 'z' }),
    (error) => error.code === 11000,
  );
  await coll.dropIndex('age_city');
  assert.ok(!(await coll.listIndexes().toArray()).some((index) => index.name === 'age_city'));
});

test('errors use MongoDB shapes and codes', async () => {
  await assert.rejects(
    () => plain.client.db('errors').command({ notARealCommand: 1 }),
    (error) => error.code === 59 && error.codeName === 'CommandNotFound',
  );
  await assert.rejects(
    () => plain.client.db('errors').command({ drop: 'missing_collection' }),
    (error) => error.code === 26 && error.codeName === 'NamespaceNotFound',
  );
  const coll = plain.client.db('errors').collection('docs');
  await coll.deleteMany({});
  await coll.insertOne({ _id: 1 });
  const unordered = await coll.insertMany([{ _id: 1 }, { _id: 2 }], { ordered: false }).catch((error) => error);
  assert.equal(unordered.code, 11000);
  assert.ok(Array.isArray(unordered.writeErrors));
  assert.equal(unordered.result.insertedCount, 1);
});

test('sessions support commit, abort and isolation', async () => {
  const coll = plain.client.db('txn').collection('docs');
  await coll.deleteMany({});
  await coll.insertOne({ _id: 'base', v: 0 });
  const session = plain.client.startSession();
  try {
    await session.withTransaction(async () => {
      await coll.insertOne({ _id: 'committed', v: 1 }, { session });
      await coll.updateOne({ _id: 'base' }, { $set: { v: 5 } }, { session });
    });
    assert.equal((await coll.findOne({ _id: 'committed' })).v, 1);
    assert.equal((await coll.findOne({ _id: 'base' })).v, 5);
    await assert.rejects(() => session.withTransaction(async () => {
      await coll.insertOne({ _id: 'aborted', v: 2 }, { session });
      throw new Error('rollback');
    }), /rollback/);
    assert.equal(await coll.findOne({ _id: 'aborted' }), null);
  } finally {
    await session.endSession();
  }
});

test('concurrent writes remain durable and atomic', async () => {
  const coll = plain.client.db('concurrency').collection('docs');
  await coll.deleteMany({});
  await coll.insertOne({ _id: 'counter', n: 0 });
  await Promise.all(Array.from({ length: 16 }, async (_, worker) => {
    for (let i = 0; i < 10; i += 1) {
      await coll.insertOne({ _id: `w${worker}-${i}`, worker, i });
    }
  }));
  assert.equal(await coll.countDocuments({}), 161);
  await Promise.all(Array.from({ length: 50 }, () => coll.updateOne({ _id: 'counter' }, { $inc: { n: 1 } })));
  assert.equal((await coll.findOne({ _id: 'counter' })).n, 50);
  const workerCounts = await coll.aggregate([
    { $match: { worker: { $exists: true } } },
    { $group: { _id: '$worker', n: { $sum: 1 } } },
    { $sort: { _id: 1 } },
  ]).toArray();
  assert.equal(workerCounts.length, 16);
  assert.ok(workerCounts.every((entry) => entry.n === 10));
});

test('authentication requires SCRAM login and persists users across restart', async () => {
  const port = 27022;
  const dbpath = path.join(scratch, 'auth');
  let server = await startServer({ port, dbpath, auth: true });
  try {
    await server.client.db('admin').command({
      createUser: 'root',
      pwd: 'correct horse',
      roles: [{ role: 'root', db: 'admin' }],
    });
  } finally {
    await server.stop();
  }
  server = await startServer({ port, dbpath, auth: true, clean: false });
  try {
    const unauthenticated = new MongoClient(`mongodb://127.0.0.1:${port}/?directConnection=true`, {
      serverSelectionTimeoutMS: 5000,
    });
    await unauthenticated.connect();
    await assert.rejects(
      () => unauthenticated.db('secure').collection('docs').findOne({}),
      (error) => error.code === 13,
    );
    await unauthenticated.close();

    const authenticated = new MongoClient(
      `mongodb://root:correct%20horse@127.0.0.1:${port}/?directConnection=true&authSource=admin`,
      { serverSelectionTimeoutMS: 5000 },
    );
    await authenticated.connect();
    await authenticated.db('secure').collection('docs').insertOne({ _id: 1, ok: true });
    assert.equal((await authenticated.db('secure').collection('docs').findOne({ _id: 1 })).ok, true);
    const status = await authenticated.db('admin').command({ connectionStatus: 1 });
    assert.equal(status.authInfo.authenticatedUsers[0].user, 'root');
    await authenticated.close();
  } finally {
    await server.stop();
  }
});

test('restart after abrupt termination recovers committed writes from the WAL', async () => {
  const port = 27023;
  const dbpath = path.join(scratch, 'restart');
  let server = await startServer({ port, dbpath });
  try {
    await server.client.db('durable').collection('docs').insertMany(
      Array.from({ length: 50 }, (_, i) => ({ _id: i, value: `v${i}` })),
    );
  } finally {
    await server.stop();
  }
  server = await startServer({ port, dbpath, clean: false });
  try {
    const coll = server.client.db('durable').collection('docs');
    assert.equal(await coll.countDocuments({}), 50);
    assert.equal((await coll.findOne({ _id: 33 })).value, 'v33');
    await coll.insertOne({ _id: 100, value: 'after' });
  } finally {
    await server.stop();
  }
  server = await startServer({ port, dbpath, clean: false });
  try {
    const coll = server.client.db('durable').collection('docs');
    assert.equal(await coll.countDocuments({}), 51);
    assert.equal((await coll.findOne({ _id: 100 })).value, 'after');
  } finally {
    await server.stop();
  }
});

