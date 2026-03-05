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
exports.GrpcTransport = void 0;
/**
 * gRPC transport for the Cleis TypeScript client.
 *
 * Uses @grpc/proto-loader for dynamic proto loading — no code generation needed.
 */
const grpc = __importStar(require("@grpc/grpc-js"));
const protoLoader = __importStar(require("@grpc/proto-loader"));
const path = __importStar(require("path"));
const PROTO_DIR = path.resolve(__dirname, '..', '..', '..', 'proto');
/**
 * gRPC transport implementation for the Cleis client.
 * Dynamically loads proto files at connect time.
 */
class GrpcTransport {
    cleisClient;
    adminClient;
    channel;
    opts;
    constructor(opts) {
        this.opts = {
            useTls: true,
            timeoutMs: 30_000,
            ...opts,
        };
    }
    /** Connect to the server and load proto definitions. */
    async connect() {
        const packageDef = protoLoader.loadSync([path.join(PROTO_DIR, 'cleis.proto'), path.join(PROTO_DIR, 'admin.proto')], {
            keepCase: true,
            longs: Number,
            enums: String,
            defaults: true,
            oneofs: true,
            includeDirs: [PROTO_DIR],
        });
        const grpcObject = grpc.loadPackageDefinition(packageDef);
        const credentials = this.opts.useTls
            ? grpc.credentials.createSsl()
            : grpc.credentials.createInsecure();
        const target = `${this.opts.host}:${this.opts.port}`;
        const cleisService = grpcObject.cleis.v1.Cleis;
        this.cleisClient = new cleisService(target, credentials);
        const adminService = grpcObject.cleis.admin.v1.Admin;
        this.adminClient = new adminService(target, credentials);
    }
    close() {
        this.cleisClient?.close();
        this.adminClient?.close();
    }
    call(client, method, request) {
        return new Promise((resolve, reject) => {
            const deadline = new Date(Date.now() + this.opts.timeoutMs);
            client[method](request, { deadline }, (err, response) => {
                if (err)
                    reject(err);
                else
                    resolve(response);
            });
        });
    }
    // ── KV Operations ──────────────────────────────────────────────────
    async get(key) {
        const resp = await this.call(this.cleisClient, 'Get', { key });
        return { found: resp.found, value: resp.found ? Buffer.from(resp.value) : undefined, versionTs: resp.version_ts ?? 0 };
    }
    async set(key, value, ttlSeconds = 0, ifNotExists = false) {
        const req = { key, value };
        if (ttlSeconds > 0)
            req.ttl_seconds = ttlSeconds;
        if (ifNotExists)
            req.if_not_exists = true;
        const resp = await this.call(this.cleisClient, 'Set', req);
        return resp.ok;
    }
    async delete(key) {
        const resp = await this.call(this.cleisClient, 'Delete', { key });
        return resp.deleted;
    }
    async exists(key) {
        const resp = await this.call(this.cleisClient, 'Get', { key });
        return resp.found;
    }
    async mget(keys) {
        const resp = await this.call(this.cleisClient, 'MGet', { keys });
        return (resp.values ?? []).map((v) => ({
            found: v.found,
            value: v.found ? Buffer.from(v.value) : undefined,
            versionTs: v.version_ts ?? 0,
        }));
    }
    async mset(entries) {
        const list = Object.entries(entries).map(([key, value]) => ({ key, value }));
        const resp = await this.call(this.cleisClient, 'MSet', { entries: list });
        return resp.ok;
    }
    // ── Transaction Operations ─────────────────────────────────────────
    async txnBegin(timeoutMs = 30_000) {
        const resp = await this.call(this.cleisClient, 'TxnBegin', { timeout_ms: timeoutMs });
        return BigInt(resp.txn_id);
    }
    async txnGet(txnId, key) {
        const resp = await this.call(this.cleisClient, 'TxnGet', { txn_id: Number(txnId), key });
        return { found: resp.found, value: resp.found ? Buffer.from(resp.value) : undefined, versionTs: 0 };
    }
    async txnSet(txnId, key, value, ttlSeconds = 0) {
        const req = { txn_id: Number(txnId), key, value };
        if (ttlSeconds > 0)
            req.ttl_seconds = ttlSeconds;
        const resp = await this.call(this.cleisClient, 'TxnSet', req);
        return resp.ok;
    }
    async txnDelete(txnId, key) {
        const resp = await this.call(this.cleisClient, 'TxnDelete', { txn_id: Number(txnId), key });
        return resp.deleted;
    }
    async txnCommit(txnId) {
        const resp = await this.call(this.cleisClient, 'TxnCommit', { txn_id: Number(txnId) });
        return BigInt(resp.commit_ts);
    }
    async txnAbort(txnId) {
        await this.call(this.cleisClient, 'TxnAbort', { txn_id: Number(txnId) });
    }
    // ── Query Operations ───────────────────────────────────────────────
    async query(cql) {
        const resp = await this.call(this.cleisClient, 'Query', { cql });
        const rows = (resp.rows ?? []).map((r) => ({
            key: r.key, value: Buffer.from(r.value),
        }));
        return { rows, totalCount: resp.total_count ?? 0 };
    }
    // ── Admin Operations ───────────────────────────────────────────────
    async nodeInfo() {
        return this.call(this.adminClient, 'NodeInfo', {});
    }
    async clusterInfo() {
        return this.call(this.adminClient, 'ClusterInfo', {});
    }
}
exports.GrpcTransport = GrpcTransport;
