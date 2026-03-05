export declare enum Transport {
    CleisBin = "CleisBin",
    Grpc = "gRPC",
    Quic = "QUIC"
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
export declare class Transaction {
    readonly txnId: bigint;
    private client;
    private completed;
    constructor(txnId: bigint, client: CleisClient);
    get(key: string): Promise<GetResponse>;
    set(key: string, value: Buffer | Uint8Array, ttlSeconds?: number): Promise<boolean>;
    delete(key: string): Promise<boolean>;
    commit(): Promise<bigint>;
    abort(): Promise<void>;
}
export declare class CleisClient {
    private socket?;
    private nextId;
    private readonly opts;
    private requestQueue;
    constructor(opts: CleisClientOptions);
    /** Connect to the Cleis server. */
    connect(): Promise<void>;
    /** Close the connection. */
    close(): void;
    private request;
    get(key: string): Promise<GetResponse>;
    set(key: string, value: Buffer | Uint8Array, ttlSeconds?: number, ifNotExists?: boolean, syncAck?: boolean): Promise<boolean>;
    delete(key: string, syncAck?: boolean): Promise<boolean>;
    exists(key: string): Promise<boolean>;
    mget(keys: string[]): Promise<GetResponse[]>;
    mset(entries: Record<string, Buffer | Uint8Array>, syncAck?: boolean): Promise<boolean>;
    query(cql: string): Promise<QueryResponse>;
    begin(timeoutMs?: number): Promise<Transaction>;
    exec(ops: TxnExecOp[], onError?: string): Promise<TxnExecResponse>;
    ping(): Promise<string>;
    info(): Promise<InfoResponse>;
    auth(username: string, password: string): Promise<boolean>;
    clusterInfo(): Promise<ClusterInfoResponse>;
    subscribe(cql: string): Promise<QueryResponse>;
}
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
