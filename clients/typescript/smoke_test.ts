#!/usr/bin/env npx ts-node
/**
 * Comprehensive Cleis TypeScript client smoke test.
 * Exercises every single method and option to verify 100% functionality.
 *
 * Usage: npx ts-node smoke_test.ts [host] [port]
 */

import { CleisClient, Transport, GetResponse, QueryResponse } from './src/client';

const PASS = '\x1b[92m✓ PASS\x1b[0m';
const FAIL = '\x1b[91m✗ FAIL\x1b[0m';

const results = { pass: 0, fail: 0 };

async function test(name: string, fn: () => Promise<void>): Promise<void> {
    try {
        await fn();
        console.log(`  ${PASS}  ${name}`);
        results.pass++;
    } catch (e: any) {
        console.log(`  ${FAIL}  ${name}: ${e.message}`);
        results.fail++;
    }
}

function assert(cond: boolean, msg: string): void {
    if (!cond) throw new Error(msg);
}

async function main(): Promise<void> {
    const host = process.argv[2] || '127.0.0.1';
    const port = parseInt(process.argv[3] || '6380', 10);

    const client = new CleisClient({ host, port, useTls: true });
    await client.connect();
    console.log(`Connected to ${host}:${port}\n`);

    // ── PING ──
    console.log('=== PING ===');
    await test('ping()', async () => {
        const r = await client.ping();
        assert(typeof r === 'string', `Expected string, got ${typeof r}`);
    });

    // ── SET variations ──
    console.log('\n=== SET ===');
    await test('set(key, value)', async () => {
        const ok = await client.set('smoke:ts:set:basic', Buffer.from('hello'));
        assert(ok === true, `Expected true, got ${ok}`);
    });
    await test('set(key, value, ttlSeconds=5)', async () => {
        const ok = await client.set('smoke:ts:set:ttl', Buffer.from('expires'), 5);
        assert(ok === true, `Expected true, got ${ok}`);
    });
    await test('set(key, value, 0, ifNotExists=true) — new key', async () => {
        await client.delete('smoke:ts:set:nx');
        const ok = await client.set('smoke:ts:set:nx', Buffer.from('first'), 0, true);
        assert(ok === true, `Expected true, got ${ok}`);
    });
    await test('set(key, value, 0, ifNotExists=true) — existing key', async () => {
        await client.set('smoke:ts:set:nx2', Buffer.from('existing'));
        const ok = await client.set('smoke:ts:set:nx2', Buffer.from('second'), 0, true);
        assert(ok === false, `Expected false, got ${ok}`);
    });
    await test('set(key, value, 0, false, syncAck=true)', async () => {
        const ok = await client.set('smoke:ts:set:syncack', Buffer.from('synced'), 0, false, true);
        assert(ok === true, `Expected true, got ${ok}`);
    });
    await test('set(key, value, ttl=10, ifNotExists=true, syncAck=true)', async () => {
        await client.delete('smoke:ts:set:all');
        const ok = await client.set('smoke:ts:set:all', Buffer.from('everything'), 10, true, true);
        assert(ok === true, `Expected true, got ${ok}`);
    });

    // ── GET ──
    console.log('\n=== GET ===');
    await test('get(key) — found', async () => {
        await client.set('smoke:ts:get:found', Buffer.from('value123'));
        const r = await client.get('smoke:ts:get:found');
        assert(r.found === true, 'Expected found=true');
        assert(r.value !== undefined, 'Expected value to be defined');
    });
    await test('get(key) — not found', async () => {
        const r = await client.get('smoke:ts:get:nonexistent_key_12345');
        assert(r.found === false, 'Expected found=false');
    });

    // ── EXISTS ──
    console.log('\n=== EXISTS ===');
    await test('exists(key) — existing key', async () => {
        await client.set('smoke:ts:exists:yes', Buffer.from('present'));
        const r = await client.exists('smoke:ts:exists:yes');
        assert(r === true, 'Expected true');
    });
    await test('exists(key) — missing key', async () => {
        await client.delete('smoke:ts:exists:nope');
        const r = await client.exists('smoke:ts:exists:nope');
        assert(r === false, 'Expected false');
    });

    // ── DELETE ──
    console.log('\n=== DELETE ===');
    await test('delete(key)', async () => {
        await client.set('smoke:ts:del:basic', Buffer.from('x'));
        const ok = await client.delete('smoke:ts:del:basic');
        assert(ok === true, `Expected true, got ${ok}`);
    });
    await test('delete(key, syncAck=true)', async () => {
        await client.set('smoke:ts:del:sync', Buffer.from('x'));
        const ok = await client.delete('smoke:ts:del:sync', true);
        assert(ok === true, `Expected true, got ${ok}`);
    });

    // ── MGET / MSET ──
    console.log('\n=== MGET / MSET ===');
    await test('mset({k1: v1, k2: v2})', async () => {
        const ok = await client.mset({
            'smoke:ts:mset:a': Buffer.from('alpha'),
            'smoke:ts:mset:b': Buffer.from('bravo'),
        });
        assert(ok === true, `Expected true, got ${ok}`);
    });
    await test('mset({...}, syncAck=true)', async () => {
        const ok = await client.mset({
            'smoke:ts:mset:c': Buffer.from('charlie'),
        }, true);
        assert(ok === true, `Expected true, got ${ok}`);
    });
    await test('mget([k1, k2, missing])', async () => {
        const r = await client.mget(['smoke:ts:mset:a', 'smoke:ts:mset:b', 'smoke:ts:mget:missing']);
        assert(r.length >= 2, `Expected >= 2 results, got ${r.length}`);
        assert(r[0].found === true, 'First key should be found');
    });

    // ── QUERY ──
    console.log('\n=== QUERY ===');
    await test('query(cql)', async () => {
        const r = await client.query('SELECT * FROM smoke:ts:query LIMIT 10');
        assert(Array.isArray(r.rows), 'rows should be an array');
    });

    // ── SUBSCRIBE ──
    console.log('\n=== SUBSCRIBE ===');
    await test('subscribe(cql)', async () => {
        const r = await client.subscribe('SELECT * FROM smoke:ts:subscribe LIMIT 5');
        assert(Array.isArray(r.rows), 'rows should be an array');
    });

    // ── TRANSACTIONS ──
    console.log('\n=== TRANSACTIONS ===');
    await test('begin() → txn.set → txn.get → txn.commit', async () => {
        const txn = await client.begin();
        await txn.set('smoke:ts:txn:k1', Buffer.from('txn_value'));
        const r = await txn.get('smoke:ts:txn:k1');
        const ts = await txn.commit();
        assert(typeof ts === 'bigint', `Expected bigint commit_ts, got ${typeof ts}`);
    });
    await test('begin() → txn.set → txn.abort', async () => {
        const txn = await client.begin();
        await txn.set('smoke:ts:txn:aborted', Buffer.from('nope'));
        await txn.abort();
    });
    await test('begin(timeoutMs=5000)', async () => {
        const txn = await client.begin(5000);
        assert(txn.txnId > 0n, 'txnId should be positive');
        await txn.abort();
    });
    await test('txn.delete(key)', async () => {
        await client.set('smoke:ts:txn:del', Buffer.from('to_delete'));
        const txn = await client.begin();
        const ok = await txn.delete('smoke:ts:txn:del');
        assert(typeof ok === 'boolean', `Expected boolean, got ${typeof ok}`);
        await txn.commit();
    });

    // ── INFO ──
    console.log('\n=== INFO ===');
    await test('info()', async () => {
        const r = await client.info();
        assert(typeof r.version === 'string', 'Expected version string');
        assert(typeof r.uptimeSeconds === 'number', 'Expected uptimeSeconds number');
    });

    // ── AUTH ──
    console.log('\n=== AUTH ===');
    await test('auth(username, password)', async () => {
        const r = await client.auth('admin', 'password');
        assert(typeof r === 'boolean', `Expected boolean, got ${typeof r}`);
    });

    // ── CLUSTER_INFO ──
    console.log('\n=== CLUSTER_INFO ===');
    await test('clusterInfo()', async () => {
        const r = await client.clusterInfo();
        assert(typeof r.nodeCount === 'number', 'Expected nodeCount');
        assert(Array.isArray(r.nodes), 'Expected nodes array');
    });

    // ── Summary ──
    client.close();
    const total = results.pass + results.fail;
    console.log(`\n${'='.repeat(50)}`);
    console.log(`Results: ${results.pass}/${total} passed, ${results.fail} failed`);
    if (results.fail > 0) process.exit(1);
}

main().catch(e => {
    console.error(e);
    process.exit(1);
});
