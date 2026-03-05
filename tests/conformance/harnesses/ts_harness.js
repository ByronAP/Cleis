#!/usr/bin/env node
/**
 * TypeScript/Node conformance test harness for Cleis.
 *
 * Reads a test definition from stdin (JSON), executes it against a Cleis server
 * using the TypeScript client, writes JSON results to stdout.
 */

const net = require('net');
const path = require('path');

// Dynamic import of the client (compiled JS)
let CleisClient;
try {
    const client = require(path.resolve(__dirname, '..', '..', '..', 'clients', 'typescript', 'dist', 'client'));
    CleisClient = client.CleisClient;
} catch {
    // Fallback: try source directly (if ts-node is available)
    console.error(JSON.stringify({ passed: false, error: 'TypeScript client not built. Run: cd clients/typescript && npm run build' }));
    process.exit(0);
}

const CODE_NAMES = {
    0x0000: 'Ok', 0x0001: 'NotFound', 0x0002: 'TxnConflict',
    0x0003: 'Expired', 0x0004: 'AlreadyExists', 0x0010: 'AuthRequired',
    0x0011: 'AuthFailed', 0x0012: 'PermissionDenied',
    0x0020: 'BadRequest', 0x0021: 'SyntaxError',
    0x00FE: 'ServerBusy', 0x00FF: 'InternalError',
};

function errorCodeName(code) {
    return CODE_NAMES[code] || `Unknown(0x${code.toString(16).padStart(4, '0')})`;
}

function getValue(step) {
    if (step.value_base64) return Buffer.from(step.value_base64, 'base64');
    return Buffer.from(step.value || '', 'utf-8');
}

function checkExpect(step, actualCode, fields, value) {
    if (step.expect_code && step.expect_code !== actualCode) return false;
    if (step.expect_value !== undefined && value) {
        if (value.toString('utf-8') !== step.expect_value) return false;
    }
    if (step.expect_value_base64 && value) {
        if (value.toString('base64') !== step.expect_value_base64) return false;
    }
    if (step.expect_field && fields) {
        for (const [k, v] of Object.entries(step.expect_field)) {
            if (fields[k] !== v) return false;
        }
    }
    return true;
}

async function executeTest(testDef) {
    const { host, port, test } = testDef;
    const start = performance.now();

    const client = new CleisClient({ host, port });
    await client.connect();

    let txn = null;
    const stepResults = [];

    try {
        for (let i = 0; i < (test.steps || []).length; i++) {
            const step = test.steps[i];
            const stepResult = { step: i, action: step.action };

            try {
                let code, fields, value;

                switch (step.action) {
                    case 'SLEEP':
                        await new Promise(r => setTimeout(r, step.duration_ms || 0));
                        stepResult.passed = true;
                        break;

                    case 'PING':
                        const pong = await client.ping();
                        code = 'Ok';
                        stepResult.passed = checkExpect(step, code, { pong });
                        break;

                    case 'SET':
                        try {
                            await client.set(step.key, getValue(step), step.ttl_seconds || 0, step.if_not_exists || false);
                            code = 'Ok';
                        } catch (e) { code = errorCodeName(e.code || 0xFFFF); }
                        stepResult.passed = checkExpect(step, code);
                        break;

                    case 'GET': {
                        const resp = await client.get(step.key);
                        code = resp.found ? 'Ok' : 'NotFound';
                        stepResult.passed = checkExpect(step, code, null, resp.value);
                        break;
                    }

                    case 'DELETE': {
                        const deleted = await client.delete(step.key);
                        code = 'Ok';
                        stepResult.passed = checkExpect(step, code, { deleted });
                        break;
                    }

                    case 'EXISTS': {
                        const exists = await client.exists(step.key);
                        code = 'Ok';
                        stepResult.passed = checkExpect(step, code, { exists });
                        break;
                    }

                    case 'TXN_BEGIN':
                        txn = await client.begin(step.timeout_ms || 30000);
                        code = 'Ok';
                        stepResult.passed = checkExpect(step, code);
                        break;

                    case 'TXN_GET':
                        if (!txn) { stepResult.passed = false; break; }
                        const txnGetResp = await txn.get(step.key);
                        code = txnGetResp.found ? 'Ok' : 'NotFound';
                        stepResult.passed = checkExpect(step, code, null, txnGetResp.value);
                        break;

                    case 'TXN_SET':
                        if (!txn) { stepResult.passed = false; break; }
                        await txn.set(step.key, getValue(step));
                        code = 'Ok';
                        stepResult.passed = checkExpect(step, code);
                        break;

                    case 'TXN_DELETE':
                        if (!txn) { stepResult.passed = false; break; }
                        await txn.delete(step.key);
                        code = 'Ok';
                        stepResult.passed = checkExpect(step, code);
                        break;

                    case 'TXN_COMMIT':
                        if (!txn) { stepResult.passed = false; break; }
                        try {
                            await txn.commit();
                            code = 'Ok';
                        } catch (e) { code = errorCodeName(e.code || 0xFFFF); }
                        txn = null;
                        stepResult.passed = checkExpect(step, code);
                        break;

                    case 'TXN_ABORT':
                        if (!txn) { stepResult.passed = false; break; }
                        await txn.abort();
                        txn = null;
                        code = 'Ok';
                        stepResult.passed = checkExpect(step, code);
                        break;

                    case 'QUERY': {
                        await client.query(step.cql);
                        code = 'Ok';
                        stepResult.passed = checkExpect(step, code);
                        break;
                    }

                    default:
                        stepResult.passed = false;
                        stepResult.error = `Unknown action: ${step.action}`;
                }
            } catch (e) {
                stepResult.passed = false;
                stepResult.error = e.message;
            }

            stepResults.push(stepResult);
            if (!stepResult.passed) {
                const elapsed = performance.now() - start;
                return {
                    passed: false,
                    duration_ms: elapsed,
                    error: stepResult.error || `Step ${i} (${step.action}) failed`,
                    steps: stepResults,
                };
            }
        }
    } finally {
        try { client.close(); } catch { }
    }

    const elapsed = performance.now() - start;
    return { passed: true, duration_ms: elapsed, steps: stepResults };
}

// Read stdin and execute
let input = '';
process.stdin.on('data', chunk => input += chunk);
process.stdin.on('end', async () => {
    try {
        const testDef = JSON.parse(input);
        const result = await executeTest(testDef);
        console.log(JSON.stringify(result));
    } catch (e) {
        console.log(JSON.stringify({ passed: false, error: e.message }));
    }
});
