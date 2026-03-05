// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.

/**
 * gRPC transport for the Cleis TypeScript client.
 *
 * Uses @grpc/proto-loader for dynamic proto loading — no code generation needed.
 */

import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';
import * as path from 'path';
import type { GetResponse, QueryResponse, QueryRow } from './client';

const PROTO_DIR = path.resolve(__dirname, '..', '..', '..', 'proto');

export interface GrpcTransportOptions {
    host: string;
    port: number;
    useTls?: boolean;
    timeoutMs?: number;
}

/**
 * gRPC transport implementation for the Cleis client.
 * Dynamically loads proto files at connect time.
 */
export class GrpcTransport {
    private cleisClient: any;
    private adminClient: any;
    private channel: grpc.Channel | undefined;
    private readonly opts: Required<GrpcTransportOptions>;

    constructor(opts: GrpcTransportOptions) {
        this.opts = {
            useTls: true,
            timeoutMs: 30_000,
            ...opts,
        };
    }

    /** Connect to the server and load proto definitions. */
    async connect(): Promise<void> {
        const packageDef = protoLoader.loadSync(
            [path.join(PROTO_DIR, 'cleis.proto'), path.join(PROTO_DIR, 'admin.proto')],
            {
                keepCase: true,
                longs: Number,
                enums: String,
                defaults: true,
                oneofs: true,
                includeDirs: [PROTO_DIR],
            },
        );

        const grpcObject = grpc.loadPackageDefinition(packageDef);

        const credentials = this.opts.useTls
            ? grpc.credentials.createSsl()
            : grpc.credentials.createInsecure();

        const target = `${this.opts.host}:${this.opts.port}`;

        const cleisService = (grpcObject.cleis as any).v1.Cleis;
        this.cleisClient = new cleisService(target, credentials);

        const adminService = (grpcObject.cleis as any).admin.v1.Admin;
        this.adminClient = new adminService(target, credentials);
    }

    close(): void {
        this.cleisClient?.close();
        this.adminClient?.close();
    }

    private call<T>(client: any, method: string, request: any): Promise<T> {
        return new Promise((resolve, reject) => {
            const deadline = new Date(Date.now() + this.opts.timeoutMs);
            client[method](request, { deadline }, (err: grpc.ServiceError | null, response: T) => {
                if (err) reject(err);
                else resolve(response);
            });
        });
    }

    // ── KV Operations ──────────────────────────────────────────────────

    async get(key: string): Promise<GetResponse> {
        const resp: any = await this.call(this.cleisClient, 'Get', { key });
        return { found: resp.found, value: resp.found ? Buffer.from(resp.value) : undefined, versionTs: resp.version_ts ?? 0 };
    }

    async set(key: string, value: Buffer | Uint8Array, ttlSeconds = 0, ifNotExists = false): Promise<boolean> {
        const req: any = { key, value };
        if (ttlSeconds > 0) req.ttl_seconds = ttlSeconds;
        if (ifNotExists) req.if_not_exists = true;
        const resp: any = await this.call(this.cleisClient, 'Set', req);
        return resp.ok;
    }

    async delete(key: string): Promise<boolean> {
        const resp: any = await this.call(this.cleisClient, 'Delete', { key });
        return resp.deleted;
    }

    async exists(key: string): Promise<boolean> {
        const resp: any = await this.call(this.cleisClient, 'Get', { key });
        return resp.found;
    }

    async mget(keys: string[]): Promise<GetResponse[]> {
        const resp: any = await this.call(this.cleisClient, 'MGet', { keys });
        return (resp.values ?? []).map((v: any) => ({
            found: v.found,
            value: v.found ? Buffer.from(v.value) : undefined,
            versionTs: v.version_ts ?? 0,
        }));
    }

    async mset(entries: Record<string, Buffer | Uint8Array>): Promise<boolean> {
        const list = Object.entries(entries).map(([key, value]) => ({ key, value }));
        const resp: any = await this.call(this.cleisClient, 'MSet', { entries: list });
        return resp.ok;
    }

    // ── Transaction Operations ─────────────────────────────────────────

    async txnBegin(timeoutMs = 30_000): Promise<bigint> {
        const resp: any = await this.call(this.cleisClient, 'TxnBegin', { timeout_ms: timeoutMs });
        return BigInt(resp.txn_id);
    }

    async txnGet(txnId: bigint, key: string): Promise<GetResponse> {
        const resp: any = await this.call(this.cleisClient, 'TxnGet', { txn_id: Number(txnId), key });
        return { found: resp.found, value: resp.found ? Buffer.from(resp.value) : undefined, versionTs: 0 };
    }

    async txnSet(txnId: bigint, key: string, value: Buffer | Uint8Array, ttlSeconds = 0): Promise<boolean> {
        const req: any = { txn_id: Number(txnId), key, value };
        if (ttlSeconds > 0) req.ttl_seconds = ttlSeconds;
        const resp: any = await this.call(this.cleisClient, 'TxnSet', req);
        return resp.ok;
    }

    async txnDelete(txnId: bigint, key: string): Promise<boolean> {
        const resp: any = await this.call(this.cleisClient, 'TxnDelete', { txn_id: Number(txnId), key });
        return resp.deleted;
    }

    async txnCommit(txnId: bigint): Promise<bigint> {
        const resp: any = await this.call(this.cleisClient, 'TxnCommit', { txn_id: Number(txnId) });
        return BigInt(resp.commit_ts);
    }

    async txnAbort(txnId: bigint): Promise<void> {
        await this.call(this.cleisClient, 'TxnAbort', { txn_id: Number(txnId) });
    }

    // ── Query Operations ───────────────────────────────────────────────

    async query(cql: string): Promise<QueryResponse> {
        const resp: any = await this.call(this.cleisClient, 'Query', { cql });
        const rows: QueryRow[] = (resp.rows ?? []).map((r: any) => ({
            key: r.key, value: Buffer.from(r.value),
        }));
        return { rows, totalCount: resp.total_count ?? 0 };
    }

    // ── Admin Operations ───────────────────────────────────────────────

    async nodeInfo(): Promise<any> {
        return this.call(this.adminClient, 'NodeInfo', {});
    }

    async clusterInfo(): Promise<any> {
        return this.call(this.adminClient, 'ClusterInfo', {});
    }
}
