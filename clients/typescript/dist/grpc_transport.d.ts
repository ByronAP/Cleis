import type { GetResponse, QueryResponse } from './client';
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
export declare class GrpcTransport {
    private cleisClient;
    private adminClient;
    private channel;
    private readonly opts;
    constructor(opts: GrpcTransportOptions);
    /** Connect to the server and load proto definitions. */
    connect(): Promise<void>;
    close(): void;
    private call;
    get(key: string): Promise<GetResponse>;
    set(key: string, value: Buffer | Uint8Array, ttlSeconds?: number, ifNotExists?: boolean): Promise<boolean>;
    delete(key: string): Promise<boolean>;
    exists(key: string): Promise<boolean>;
    mget(keys: string[]): Promise<GetResponse[]>;
    mset(entries: Record<string, Buffer | Uint8Array>): Promise<boolean>;
    txnBegin(timeoutMs?: number): Promise<bigint>;
    txnGet(txnId: bigint, key: string): Promise<GetResponse>;
    txnSet(txnId: bigint, key: string, value: Buffer | Uint8Array, ttlSeconds?: number): Promise<boolean>;
    txnDelete(txnId: bigint, key: string): Promise<boolean>;
    txnCommit(txnId: bigint): Promise<bigint>;
    txnAbort(txnId: bigint): Promise<void>;
    query(cql: string): Promise<QueryResponse>;
    nodeInfo(): Promise<any>;
    clusterInfo(): Promise<any>;
}
