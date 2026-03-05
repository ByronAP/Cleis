"use strict";
// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
var __createBinding = (this && this.__createBinding) || (Object.create ? (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    var desc = Object.getOwnPropertyDescriptor(m, k);
    if (!desc || ("get" in desc ? !m.__esModule : desc.writable || desc.configurable)) {
      desc = { enumerable: true, get: function() { return m[k]; } };
    }
    Object.defineProperty(o, k2, desc);
}) : (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    o[k2] = m[k];
}));
var __setModuleDefault = (this && this.__setModuleDefault) || (Object.create ? (function(o, v) {
    Object.defineProperty(o, "default", { enumerable: true, value: v });
}) : function(o, v) {
    o["default"] = v;
});
var __importStar = (this && this.__importStar) || (function () {
    var ownKeys = function(o) {
        ownKeys = Object.getOwnPropertyNames || function (o) {
            var ar = [];
            for (var k in o) if (Object.prototype.hasOwnProperty.call(o, k)) ar[ar.length] = k;
            return ar;
        };
        return ownKeys(o);
    };
    return function (mod) {
        if (mod && mod.__esModule) return mod;
        var result = {};
        if (mod != null) for (var k = ownKeys(mod), i = 0; i < k.length; i++) if (k[i] !== "default") __createBinding(result, mod, k[i]);
        __setModuleDefault(result, mod);
        return result;
    };
})();
Object.defineProperty(exports, "__esModule", { value: true });
exports.CleisClient = exports.Transaction = exports.Transport = void 0;
/**
 * Main Cleis client — full KV, transaction, query, and admin operations.
 */
const net = __importStar(require("net"));
const tls = __importStar(require("tls"));
const msgpack_1 = require("@msgpack/msgpack");
const frame_1 = require("./frame");
const errors_1 = require("./errors");
var Transport;
(function (Transport) {
    Transport["CleisBin"] = "CleisBin";
    Transport["Grpc"] = "gRPC";
    Transport["Quic"] = "QUIC";
})(Transport || (exports.Transport = Transport = {}));
class Transaction {
    txnId;
    client;
    completed = false;
    constructor(txnId, client) {
        this.txnId = txnId;
        this.client = client;
    }
    async get(key) {
        const payload = Buffer.from((0, msgpack_1.encode)({ key }));
        const resp = await this.client['request'](frame_1.CommandCode.TxnGet, payload, this.txnId);
        if (resp.code === frame_1.ResponseCode.NotFound)
            return { found: false, versionTs: 0 };
        check(resp);
        // Server sends raw value bytes directly as payload
        return { found: true, value: Buffer.from(resp.payload), versionTs: 0 };
    }
    async set(key, value, ttlSeconds = 0) {
        const req = { key, value };
        if (ttlSeconds > 0)
            req.ttl_seconds = ttlSeconds;
        const payload = Buffer.from((0, msgpack_1.encode)(req));
        const resp = await this.client['request'](frame_1.CommandCode.TxnSet, payload, this.txnId);
        check(resp);
        return (0, msgpack_1.decode)(resp.payload).ok;
    }
    async delete(key) {
        const payload = Buffer.from((0, msgpack_1.encode)({ key }));
        const resp = await this.client['request'](frame_1.CommandCode.TxnDelete, payload, this.txnId);
        check(resp);
        return (0, msgpack_1.decode)(resp.payload).deleted;
    }
    async commit() {
        const payload = Buffer.from((0, msgpack_1.encode)({}));
        const resp = await this.client['request'](frame_1.CommandCode.TxnCommit, payload, this.txnId);
        check(resp);
        this.completed = true;
        return BigInt((0, msgpack_1.decode)(resp.payload).commit_ts);
    }
    async abort() {
        const payload = Buffer.from((0, msgpack_1.encode)({}));
        await this.client['request'](frame_1.CommandCode.TxnAbort, payload, this.txnId);
        this.completed = true;
    }
}
exports.Transaction = Transaction;
class CleisClient {
    socket;
    nextId = 1n;
    opts;
    requestQueue = Promise.resolve();
    constructor(opts) {
        this.opts = {
            transport: Transport.CleisBin,
            timeoutMs: 30_000,
            useTls: true,
            ...opts,
        };
    }
    /** Connect to the Cleis server. */
    async connect() {
        if (this.socket)
            return;
        return new Promise((resolve, reject) => {
            let sock;
            if (this.opts.useTls) {
                sock = tls.connect({
                    host: this.opts.host,
                    port: this.opts.port,
                    rejectUnauthorized: false, // Accept self-signed certs
                });
            }
            else {
                sock = net.createConnection({
                    host: this.opts.host,
                    port: this.opts.port,
                });
            }
            sock.setNoDelay(true);
            sock.once(this.opts.useTls ? 'secureConnect' : 'connect', () => {
                this.socket = sock;
                resolve();
            });
            sock.once('error', reject);
        });
    }
    /** Close the connection. */
    close() {
        this.socket?.destroy();
        this.socket = undefined;
    }
    async request(cmd, payload, txnId, extraFlags) {
        if (!this.socket)
            await this.connect();
        const corrId = this.nextId++;
        const frame = {
            correlationId: corrId,
            flags: extraFlags ?? frame_1.FrameFlags.None,
            code: cmd,
            txnId,
            payload,
        };
        // Serialize access to the socket
        const promise = this.requestQueue.then(async () => {
            // Start listening for response BEFORE writing to avoid race condition
            // where the response arrives before readFrame attaches its data listener
            const responsePromise = (0, frame_1.readFrame)(this.socket);
            this.socket.write((0, frame_1.encodeFrame)(frame));
            return responsePromise;
        });
        this.requestQueue = promise.then(() => { }).catch(() => { });
        return promise;
    }
    // ── KV Operations ──────────────────────────────────────────────────
    async get(key) {
        const resp = await this.request(frame_1.CommandCode.Get, Buffer.from((0, msgpack_1.encode)({ key })));
        if (resp.code === frame_1.ResponseCode.NotFound)
            return { found: false, versionTs: 0 };
        check(resp);
        // Server sends raw value bytes directly as payload
        return { found: true, value: Buffer.from(resp.payload), versionTs: 0 };
    }
    async set(key, value, ttlSeconds = 0, ifNotExists = false, syncAck = false) {
        const req = { key, value };
        if (ttlSeconds > 0)
            req.ttl_seconds = ttlSeconds;
        if (ifNotExists)
            req.if_not_exists = true;
        const resp = await this.request(frame_1.CommandCode.Set, Buffer.from((0, msgpack_1.encode)(req)), undefined, syncAck ? frame_1.FrameFlags.SyncAck : frame_1.FrameFlags.None);
        if (resp.code === frame_1.ResponseCode.AlreadyExists)
            return false;
        check(resp);
        return (0, msgpack_1.decode)(resp.payload).ok;
    }
    async delete(key, syncAck = false) {
        const resp = await this.request(frame_1.CommandCode.Delete, Buffer.from((0, msgpack_1.encode)({ key })), undefined, syncAck ? frame_1.FrameFlags.SyncAck : frame_1.FrameFlags.None);
        check(resp);
        return (0, msgpack_1.decode)(resp.payload).deleted;
    }
    async exists(key) {
        const resp = await this.request(frame_1.CommandCode.Exists, Buffer.from((0, msgpack_1.encode)({ key })));
        check(resp);
        return (0, msgpack_1.decode)(resp.payload).exists;
    }
    async mget(keys) {
        const resp = await this.request(frame_1.CommandCode.MGet, Buffer.from((0, msgpack_1.encode)({ keys })));
        check(resp);
        const data = (0, msgpack_1.decode)(resp.payload);
        return (data.values ?? []).map((v) => !v || !v.found
            ? { found: false, versionTs: 0 }
            : { found: true, value: Buffer.from(v.value), versionTs: v.version_ts ?? 0 });
    }
    async mset(entries, syncAck = false) {
        const list = Object.entries(entries).map(([key, value]) => ({ key, value }));
        const resp = await this.request(frame_1.CommandCode.MSet, Buffer.from((0, msgpack_1.encode)({ entries: list })), undefined, syncAck ? frame_1.FrameFlags.SyncAck : frame_1.FrameFlags.None);
        check(resp);
        return (0, msgpack_1.decode)(resp.payload).ok;
    }
    // ── Query ──────────────────────────────────────────────────────────
    async query(cql) {
        const resp = await this.request(frame_1.CommandCode.Query, Buffer.from((0, msgpack_1.encode)({ cql })));
        check(resp);
        const data = (0, msgpack_1.decode)(resp.payload);
        const rows = (data.rows ?? []).map((r) => ({ key: r.key, value: Buffer.from(r.value) }));
        return { rows, totalCount: data.total_count ?? 0 };
    }
    // ── Transactions ───────────────────────────────────────────────────
    async begin(timeoutMs = 30_000) {
        const resp = await this.request(frame_1.CommandCode.TxnBegin, Buffer.from((0, msgpack_1.encode)({ timeout_ms: timeoutMs })));
        check(resp);
        const data = (0, msgpack_1.decode)(resp.payload);
        return new Transaction(BigInt(data.txn_id), this);
    }
    async exec(ops, onError) {
        const req = { ops };
        if (onError)
            req.on_error = onError;
        const resp = await this.request(frame_1.CommandCode.TxnExec, Buffer.from((0, msgpack_1.encode)(req)));
        check(resp);
        const data = (0, msgpack_1.decode)(resp.payload);
        const results = (data.results ?? []).map((r) => ({
            index: r.index ?? 0,
            ok: r.ok ?? false,
            error: r.error,
        }));
        return {
            commit_ts: BigInt(data.commit_ts ?? 0),
            ok: data.ok ?? false,
            results,
        };
    }
    // ── Admin ──────────────────────────────────────────────────────────
    async ping() {
        const resp = await this.request(frame_1.CommandCode.Ping, Buffer.from((0, msgpack_1.encode)({})));
        check(resp);
        return (0, msgpack_1.decode)(resp.payload).pong ?? '';
    }
    async info() {
        const resp = await this.request(frame_1.CommandCode.Info, Buffer.from((0, msgpack_1.encode)({})));
        check(resp);
        const data = (0, msgpack_1.decode)(resp.payload);
        return {
            version: data.version ?? '',
            uptimeSeconds: data.uptime_seconds ?? 0,
            connectedClients: data.connected_clients ?? 0,
            usedMemoryBytes: data.used_memory_bytes ?? 0,
            maxMemoryBytes: data.max_memory_bytes ?? 0,
            totalCommandsProcessed: data.total_commands_processed ?? 0,
            shardCount: data.shard_count ?? 0,
        };
    }
    async auth(username, password) {
        const resp = await this.request(frame_1.CommandCode.Auth, Buffer.from((0, msgpack_1.encode)({ username, password })));
        if (resp.code === frame_1.ResponseCode.AuthFailed)
            return false;
        check(resp);
        return (0, msgpack_1.decode)(resp.payload).ok ?? true;
    }
    async clusterInfo() {
        const resp = await this.request(frame_1.CommandCode.ClusterInfo, Buffer.from((0, msgpack_1.encode)({})));
        check(resp);
        const data = (0, msgpack_1.decode)(resp.payload);
        return {
            nodeCount: data.node_count ?? 0,
            nodes: (data.nodes ?? []).map((n) => ({
                nodeId: n.node_id ?? 0,
                address: n.address ?? '',
                state: n.state ?? '',
            })),
        };
    }
    async subscribe(cql) {
        const resp = await this.request(frame_1.CommandCode.Subscribe, Buffer.from((0, msgpack_1.encode)({ cql })));
        check(resp);
        const data = (0, msgpack_1.decode)(resp.payload);
        const rows = (data.rows ?? []).map((r) => ({ key: r.key, value: Buffer.from(r.value) }));
        return { rows, totalCount: data.total_count ?? rows.length };
    }
}
exports.CleisClient = CleisClient;
function check(resp) {
    if (resp.code !== frame_1.ResponseCode.Ok) {
        throw new errors_1.ServerError(resp.code);
    }
}
