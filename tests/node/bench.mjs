import { spawn } from 'node:child_process';
import net from 'node:net';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { performance } from 'node:perf_hooks';
import { MongoClient } from 'mongodb';

const here = path.dirname(fileURLToPath(import.meta.url));
const root = path.resolve(here, '..', '..');
const exe = process.env.BENCH_EXE
  ? path.resolve(root, process.env.BENCH_EXE)
  : path.join(root, 'target', 'debug', 'rustmongod.exe');
const dbpath = path.join(root, 'target', 'bench-db');
const port = Number(process.env.BENCH_PORT || 27030);

const docsArg = process.argv.find((arg) => arg.startsWith('--docs='));
const docs = docsArg ? Number(docsArg.split('=')[1]) : 20000;
const batch = 1000;

function wait(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitForPort(deadlineMs = 15000) {
  const start = Date.now();
  while (Date.now() - start < deadlineMs) {
    const open = await new Promise((resolve) => {
      const socket = net.connect({ host: '127.0.0.1', port });
      socket.once('connect', () => { socket.destroy(); resolve(true); });
      socket.once('error', () => resolve(false));
    });
    if (open) return;
    await wait(100);
  }
  throw new Error('server did not start');
}

async function time(label, operations, fn) {
  const start = performance.now();
  await fn();
  const elapsed = performance.now() - start;
  const seconds = elapsed / 1000;
  const opRate = operations / seconds;
  console.log(
    `${label.padEnd(28)} ${String(operations).padStart(8)} ops  ` +
    `${elapsed.toFixed(1).padStart(9)} ms  ${opRate.toFixed(0).padStart(8)} ops/s`,
  );
  return { label, operations, elapsed_ms: Number(elapsed.toFixed(1)), ops_per_second: Number(opRate.toFixed(0)) };
}

fs.rmSync(dbpath, { recursive: true, force: true });
fs.mkdirSync(dbpath, { recursive: true });
const child = spawn(exe, ['--port', String(port), '--dbpath', dbpath, '--bind_ip', '127.0.0.1'], {
  stdio: ['ignore', 'pipe', 'pipe'],
});
child.stdout.on('data', () => {});
child.stderr.on('data', () => {});
await waitForPort();

const client = new MongoClient(`mongodb://127.0.0.1:${port}/?directConnection=true`, {
  serverSelectionTimeoutMS: 5000,
  maxPoolSize: 16,
});
await client.connect();
const coll = client.db('bench').collection('docs');
await coll.drop().catch(() => {});

const sample = (i) => ({
  _id: i,
  group: i % 100,
  value: i,
  label: `doc-${i}`,
  tags: [`t${i % 7}`, `t${i % 13}`],
  nested: { a: i % 10, b: i % 3 === 0 },
});

const results = [];
try {
  results.push(await time('insertMany', docs, async () => {
    for (let offset = 0; offset < docs; offset += batch) {
      const documents = [];
      for (let i = offset; i < Math.min(offset + batch, docs); i += 1) documents.push(sample(i));
      await coll.insertMany(documents, { ordered: false });
    }
  }));

  const pointReads = Math.min(docs, 2000);
  results.push(await time('findOne by _id', pointReads, async () => {
    for (let i = 0; i < pointReads; i += 1) {
      const id = Math.floor(Math.random() * docs);
      const doc = await coll.findOne({ _id: id });
      if (!doc) throw new Error(`missing ${id}`);
    }
  }));

  await coll.createIndex({ group: 1 }, { name: 'group_1' });
  const rangeQueries = 200;
  results.push(await time('indexed range find', rangeQueries, async () => {
    for (let i = 0; i < rangeQueries; i += 1) {
      const low = (i * 7) % 95;
      const batch = await coll
        .find({ group: { $gte: low, $lt: low + 5 } })
        .hint('group_1')
        .limit(100)
        .toArray();
      if (batch.length === 0) throw new Error('empty range');
    }
  }));

  const updates = Math.min(docs, 2000);
  results.push(await time('updateOne $inc', updates, async () => {
    for (let i = 0; i < updates; i += 1) {
      await coll.updateOne({ _id: i }, { $inc: { value: 1 } });
    }
  }));

  const aggregateRuns = 10;
  results.push(await time('aggregate group/count', aggregateRuns, async () => {
    for (let i = 0; i < aggregateRuns; i += 1) {
      const out = await coll.aggregate([
        { $group: { _id: '$group', n: { $sum: 1 }, total: { $sum: '$value' } } },
        { $sort: { _id: 1 } },
      ]).toArray();
      if (out.length !== 100) throw new Error(`expected 100 groups, got ${out.length}`);
    }
  }));

  results.push(await time('toArray full scan', 1, async () => {
    const all = await coll.find({}).toArray();
    if (all.length !== docs) throw new Error(`expected ${docs}, got ${all.length}`);
  }));
} finally {
  await client.close();
  child.kill();
  await wait(500);
}

console.log('\nJSON');
console.log(JSON.stringify({ docs, port, results }, null, 2));
