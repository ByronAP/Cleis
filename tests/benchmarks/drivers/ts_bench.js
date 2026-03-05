#!/usr/bin/env node
// Cleis TypeScript benchmark driver — reads JSON config from a file or argument.
// Usage: node ts_bench.js [config.json]  OR  echo '{"host":...}' | node ts_bench.js
const path = require('path');

const PER_OP_TIMEOUT_MS = 10_000;   // 10s per operation max
const MAX_CONSECUTIVE_ERRORS = 50;  // abort benchmark after 50 consecutive errors

function withTimeout(promise, ms) {
    return new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error(`Timeout after ${ms}ms`)), ms);
        promise.then(
            (v) => { clearTimeout(timer); resolve(v); },
            (e) => { clearTimeout(timer); reject(e); }
        );
    });
}

async function main() {
    let configJson;

    // Try reading from argv first
    if (process.argv[2]) {
        configJson = require('fs').readFileSync(process.argv[2], 'utf8');
    } else {
        // Read stdin
        const chunks = [];
        process.stdin.setEncoding('utf8');
        await new Promise((resolve) => {
            process.stdin.on('data', (chunk) => chunks.push(chunk));
            process.stdin.on('end', resolve);
            setTimeout(() => resolve(), 1000); // Timeout for Windows pipe issues
        });
        configJson = chunks.join('');
    }

    if (!configJson || !configJson.trim()) {
        process.stderr.write('No config provided. Usage: node ts_bench.js config.json\n');
        process.exit(1);
    }

    const config = JSON.parse(configJson);
    const { CleisClient } = require(path.resolve(__dirname, '../../../clients/typescript/dist/client'));
    const value = Buffer.alloc(config.value_size, 0xAB);

    const client = new CleisClient({
        host: config.host,
        port: config.port,
        useTls: true,
    });
    await client.connect();

    const pong = await client.ping();
    process.stderr.write(`[bench] Connected to ${config.host}:${config.port}\n`);

    const results = {};

    for (const bench of config.benchmarks) {
        const latencies = [];
        let errors = 0;
        let consecutiveErrors = 0;

        if (bench === 'set') {
            for (let i = 0; i < config.operations; i++) {
                if (consecutiveErrors >= MAX_CONSECUTIVE_ERRORS) break;
                const key = `bench:ts:set:${i}`;
                const t0 = process.hrtime.bigint();
                try {
                    await withTimeout(client.set(key, value), PER_OP_TIMEOUT_MS);
                    latencies.push(Number(process.hrtime.bigint() - t0) / 1000);
                    consecutiveErrors = 0;
                } catch (e) {
                    errors++;
                    consecutiveErrors++;
                    if (errors <= 3) process.stderr.write(`[bench] SET error #${errors}: ${e}\n`);
                }
            }
        } else if (bench === 'get') {
            const preload = Math.min(config.operations, 10000);
            for (let i = 0; i < preload; i++) {
                await client.set(`bench:ts:get:${i}`, value);
            }
            for (let i = 0; i < config.operations; i++) {
                if (consecutiveErrors >= MAX_CONSECUTIVE_ERRORS) break;
                const key = `bench:ts:get:${i % preload}`;
                const t0 = process.hrtime.bigint();
                try {
                    await withTimeout(client.get(key), PER_OP_TIMEOUT_MS);
                    latencies.push(Number(process.hrtime.bigint() - t0) / 1000);
                    consecutiveErrors = 0;
                } catch (e) {
                    errors++;
                    consecutiveErrors++;
                    if (errors <= 3) process.stderr.write(`[bench] GET error #${errors}: ${e}\n`);
                }
            }
        } else if (bench === 'mixed') {
            const preload = Math.min(config.operations, 10000);
            for (let i = 0; i < preload; i++) {
                await client.set(`bench:ts:mix:${i}`, value);
            }
            for (let i = 0; i < config.operations; i++) {
                if (consecutiveErrors >= MAX_CONSECUTIVE_ERRORS) break;
                const key = `bench:ts:mix:${i % preload}`;
                const t0 = process.hrtime.bigint();
                try {
                    if (i % 2 === 0) await withTimeout(client.set(key, value), PER_OP_TIMEOUT_MS);
                    else await withTimeout(client.get(key), PER_OP_TIMEOUT_MS);
                    latencies.push(Number(process.hrtime.bigint() - t0) / 1000);
                    consecutiveErrors = 0;
                } catch (e) {
                    errors++;
                    consecutiveErrors++;
                    if (errors <= 3) process.stderr.write(`[bench] MIXED error #${errors}: ${e}\n`);
                }
            }
        } else if (bench === 'txn_commit') {
            for (let i = 0; i < config.operations; i++) {
                if (consecutiveErrors >= MAX_CONSECUTIVE_ERRORS) break;
                const t0 = process.hrtime.bigint();
                try {
                    const txn = await withTimeout(client.begin(), PER_OP_TIMEOUT_MS);
                    await withTimeout(txn.set(`bench:ts:txn:${i}`, value), PER_OP_TIMEOUT_MS);
                    await withTimeout(txn.commit(), PER_OP_TIMEOUT_MS);
                    latencies.push(Number(process.hrtime.bigint() - t0) / 1000);
                    consecutiveErrors = 0;
                } catch (e) {
                    errors++;
                    consecutiveErrors++;
                    if (errors <= 3) process.stderr.write(`[bench] TXN error #${errors}: ${e}\n`);
                }
            }
        } else if (bench === 'txn_exec') {
            for (let i = 0; i < config.operations; i++) {
                if (consecutiveErrors >= MAX_CONSECUTIVE_ERRORS) break;
                const t0 = process.hrtime.bigint();
                try {
                    const resp = await withTimeout(client.exec([{
                        op: 'set',
                        key: `bench:ts:exec:${i}`,
                        value: value
                    }]), PER_OP_TIMEOUT_MS);
                    if (!resp.ok) throw new Error("TXN_EXEC response not ok");
                    latencies.push(Number(process.hrtime.bigint() - t0) / 1000);
                    consecutiveErrors = 0;
                } catch (e) {
                    errors++;
                    consecutiveErrors++;
                    if (errors <= 3) process.stderr.write(`[bench] TXN_EXEC error #${errors}: ${e}\n`);
                }
            }
        }

        if (consecutiveErrors >= MAX_CONSECUTIVE_ERRORS) {
            process.stderr.write(`[bench] ${bench} ABORTED after ${MAX_CONSECUTIVE_ERRORS} consecutive errors\n`);
        }
        process.stderr.write(`[bench] ${bench} done: ${latencies.length} ok, ${errors} errors\n`);

        latencies.sort((a, b) => a - b);
        const sum = latencies.reduce((s, l) => s + l, 0);
        const totalS = sum / 1_000_000;
        const avg = latencies.length > 0 ? sum / latencies.length : 0;
        const p = (pct) => latencies.length > 0 ? latencies[Math.min(Math.floor(latencies.length * pct), latencies.length - 1)] : 0;

        results[bench] = {
            ops_per_sec: totalS > 0 ? Math.round(latencies.length / totalS) : 0,
            avg_us: Math.round(avg * 10) / 10,
            p50_us: Math.round(p(0.50) * 10) / 10,
            p99_us: Math.round(p(0.99) * 10) / 10,
            p999_us: Math.round(p(0.999) * 10) / 10,
            min_us: latencies.length > 0 ? Math.round(latencies[0] * 10) / 10 : 0,
            max_us: latencies.length > 0 ? Math.round(latencies[latencies.length - 1] * 10) / 10 : 0,
            total_ops: latencies.length,
            errors,
        };
    }

    console.log(JSON.stringify({ benchmarks: results }));
    client.close();
}

main().catch(e => { process.stderr.write(`FATAL: ${e}\n`); process.exit(1); });
