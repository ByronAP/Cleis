// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.

/**
 * Main Cleis client — full KV, transaction, query, and admin operations.
 */

import * as net from 'net';
import * as tls from 'tls';
import { encode, decode } from '@msgpack/msgpack';
import { CommandCode, ResponseCode, encodeFrame, readFrame, FrameFlags, type Frame } from './frame';
import { ServerError } from './errors';

export enum Transport {
    CleisBin = 'CleisBin',
    Grpc = 'gRPC',
    Quic = 'QUIC',
}

export interface CleisClientOptions {
    host: string;
    port: number;
    transport?: Transport;
    timeoutMs?: number;
    /** Enable TLS encryption (default: true). Set to false only for plaintext servers. */
    useTls?: boolean;
}

export interface GetResponse {
    found: boolean;
    value?: Buffer;
    versionTs: number;
}

export interface QueryRow {
    key: string;
    value: Buffer;
}

export interface QueryResponse {
    rows: QueryRow[];
    totalCount: number;
}

export interface TxnExecOp {
    op: string;
    key: string;
    value?: Buffer | Uint8Array;
    ttl_seconds?: number;
}

export interface TxnExecOpResult {
    index: number;
    ok: boolean;
    error?: string;
}

export interface TxnExecResponse {
    commit_ts: bigint;
    ok: boolean;
    results: TxnExecOpResult[];
}

export class Transaction {
    private completed = false;

    constructor(
        readonly txnId: bigint,
        private client: CleisClient,
    ) { }

    async get(key: string): Promise<GetResponse> {
        const payload = Buffer.from(encode({ key }));
        const resp = await this.client['request'](CommandCode.TxnGet, payload, this.txnId);
        if (resp.code === ResponseCode.NotFound) return { found: false, versionTs: 0 };
        check(resp);
        // Server sends raw value bytes directly as payload
        return { found: true, value: Buffer.from(resp.payload), versionTs: 0 };
    }

    async set(key: string, value: Buffer | Uint8Array, ttlSeconds = 0): Promise<boolean> {
        const req: any = { key, value };
        if (ttlSeconds > 0) req.ttl_seconds = ttlSeconds;
        const payload = Buffer.from(encode(req));
        const resp = await this.client['request'](CommandCode.TxnSet, payload, this.txnId);
        check(resp);
        return (decode(resp.payload) as any).ok;
    }

    async delete(key: string): Promise<boolean> {
        const payload = Buffer.from(encode({ key }));
        const resp = await this.client['request'](CommandCode.TxnDelete, payload, this.txnId);
        check(resp);
        return (decode(resp.payload) as any).deleted;
    }

    async commit(): Promise<bigint> {
        const payload = Buffer.from(encode({}));
        const resp = await this.client['request'](CommandCode.TxnCommit, payload, this.txnId);
        check(resp);
        this.completed = true;
        return BigInt((decode(resp.payload) as any).commit_ts);
    }

    async abort(): Promise<void> {
        const payload = Buffer.from(encode({}));
        await this.client['request'](CommandCode.TxnAbort, payload, this.txnId);
        this.completed = true;
    }
}

export class CleisClient {
    private socket?: net.Socket;
    private nextId = 1n;
    private readonly opts: Required<CleisClientOptions>;
    private requestQueue = Promise.resolve();

    constructor(opts: CleisClientOptions) {
        this.opts = {
            transport: Transport.CleisBin,
            timeoutMs: 30_000,
            useTls: true,
            ...opts,
        };
    }

    /** Connect to the Cleis server. */
    async connect(): Promise<void> {
        if (this.socket) return;

        return new Promise((resolve, reject) => {
            let sock: net.Socket;
            if (this.opts.useTls) {
                sock = tls.connect({
                    host: this.opts.host,
                    port: this.opts.port,
                    rejectUnauthorized: false, // Accept self-signed certs
                });
            } else {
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
    close(): void {
        this.socket?.destroy();
        this.socket = undefined;
    }

    private async request(cmd: CommandCode, payload: Buffer, txnId?: bigint, extraFlags?: FrameFlags): Promise<Frame> {
        if (!this.socket) await this.connect();

        const corrId = this.nextId++;
        const frame: Frame = {
            correlationId: corrId,
            flags: extraFlags ?? FrameFlags.None,
            code: cmd,
            txnId,
            payload,
        };

        // Serialize access to the socket
        const promise = this.requestQueue.then(async () => {
            // Start listening for response BEFORE writing to avoid race condition
            // where the response arrives before readFrame attaches its data listener
            const responsePromise = readFrame(this.socket!);
            this.socket!.write(encodeFrame(frame));
            return responsePromise;
        });
        this.requestQueue = promise.then(() => { }).catch(() => { });
        return promise;
    }

    // ── KV Operations ──────────────────────────────────────────────────

    async get(key: string): Promise<GetResponse> {
        const resp = await this.request(CommandCode.Get, Buffer.from(encode({ key })));
        if (resp.code === ResponseCode.NotFound) return { found: false, versionTs: 0 };
        check(resp);
        // Server sends raw value bytes directly as payload
        return { found: true, value: Buffer.from(resp.payload), versionTs: 0 };
    }

    async set(key: string, value: Buffer | Uint8Array, ttlSeconds = 0, ifNotExists = false, syncAck = false): Promise<boolean> {
        const req: any = { key, value };
        if (ttlSeconds > 0) req.ttl_seconds = ttlSeconds;
        if (ifNotExists) req.if_not_exists = true;
        const resp = await this.request(
            CommandCode.Set,
            Buffer.from(encode(req)),
            undefined,
            syncAck ? FrameFlags.SyncAck : FrameFlags.None,
        );
        if (resp.code === ResponseCode.AlreadyExists) return false;
        check(resp);
        return (decode(resp.payload) as any).ok;
    }

    async delete(key: string, syncAck = false): Promise<boolean> {
        const resp = await this.request(
            CommandCode.Delete,
            Buffer.from(encode({ key })),
            undefined,
            syncAck ? FrameFlags.SyncAck : FrameFlags.None,
        );
        check(resp);
        return (decode(resp.payload) as any).deleted;
    }

    async exists(key: string): Promise<boolean> {
        const resp = await this.request(CommandCode.Exists, Buffer.from(encode({ key })));
        check(resp);
        return (decode(resp.payload) as any).exists;
    }

    async mget(keys: string[]): Promise<GetResponse[]> {
        const resp = await this.request(CommandCode.MGet, Buffer.from(encode({ keys })));
        check(resp);
        const data = decode(resp.payload) as any;
        return (data.values ?? []).map((v: any) =>
            !v || !v.found
                ? { found: false, versionTs: 0 }
                : { found: true, value: Buffer.from(v.value), versionTs: v.version_ts ?? 0 },
        );
    }

    async mset(entries: Record<string, Buffer | Uint8Array>, syncAck = false): Promise<boolean> {
        const list = Object.entries(entries).map(([key, value]) => ({ key, value }));
        const resp = await this.request(
            CommandCode.MSet,
            Buffer.from(encode({ entries: list })),
            undefined,
            syncAck ? FrameFlags.SyncAck : FrameFlags.None,
        );
        check(resp);
        return (decode(resp.payload) as any).ok;
    }

    // ── Query ──────────────────────────────────────────────────────────

    async query(cql: string): Promise<QueryResponse> {
        const resp = await this.request(CommandCode.Query, Buffer.from(encode({ cql })));
        check(resp);
        const data = decode(resp.payload) as any;
        const rows = (data.rows ?? []).map((r: any) => ({ key: r.key, value: Buffer.from(r.value) }));
        return { rows, totalCount: data.total_count ?? 0 };
    }

    // ── Transactions ───────────────────────────────────────────────────

    async begin(timeoutMs = 30_000): Promise<Transaction> {
        const resp = await this.request(
            CommandCode.TxnBegin,
            Buffer.from(encode({ timeout_ms: timeoutMs })),
        );
        check(resp);
        const data = decode(resp.payload) as any;
        return new Transaction(BigInt(data.txn_id), this);
    }

    async exec(ops: TxnExecOp[], onError?: string): Promise<TxnExecResponse> {
        const req: any = { ops };
        if (onError) req.on_error = onError;

        const resp = await this.request(CommandCode.TxnExec, Buffer.from(encode(req)));
        check(resp);
        const data = decode(resp.payload) as any;

        const results = (data.results ?? []).map((r: any) => ({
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

    async ping(): Promise<string> {
        const resp = await this.request(CommandCode.Ping, Buffer.from(encode({})));
        check(resp);
        return (decode(resp.payload) as any).pong ?? '';
    }

    async info(): Promise<InfoResponse> {
        const resp = await this.request(CommandCode.Info, Buffer.from(encode({})));
        check(resp);
        const data = decode(resp.payload) as any;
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

    async auth(username: string, password: string): Promise<boolean> {
        const resp = await this.request(
            CommandCode.Auth,
            Buffer.from(encode({ username, password })),
        );
        if (resp.code === ResponseCode.AuthFailed) return false;
        check(resp);
        return (decode(resp.payload) as any).ok ?? true;
    }

    async clusterInfo(): Promise<ClusterInfoResponse> {
        const resp = await this.request(CommandCode.ClusterInfo, Buffer.from(encode({})));
        check(resp);
        const data = decode(resp.payload) as any;
        return {
            nodeCount: data.node_count ?? 0,
            nodes: (data.nodes ?? []).map((n: any) => ({
                nodeId: n.node_id ?? 0,
                address: n.address ?? '',
                state: n.state ?? '',
            })),
        };
    }

    async subscribe(cql: string): Promise<QueryResponse> {
        const resp = await this.request(CommandCode.Subscribe, Buffer.from(encode({ cql })));
        check(resp);
        const data = decode(resp.payload) as any;
        const rows = (data.rows ?? []).map((r: any) => ({ key: r.key, value: Buffer.from(r.value) }));
        return { rows, totalCount: data.total_count ?? rows.length };
    }
}

// ── Admin response types ────────────────────────────────────────────
export interface InfoResponse {
    version: string;
    uptimeSeconds: number;
    connectedClients: number;
    usedMemoryBytes: number;
    maxMemoryBytes: number;
    totalCommandsProcessed: number;
    shardCount: number;
}

export interface ClusterNodeInfo {
    nodeId: number;
    address: string;
    state: string;
}

export interface ClusterInfoResponse {
    nodeCount: number;
    nodes: ClusterNodeInfo[];
}

function check(resp: Frame): void {
    if (resp.code !== ResponseCode.Ok) {
        throw new ServerError(resp.code);
    }
}

