// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.

/**
 * @module @cleis/client
 * Official TypeScript/Node.js client for the Cleis distributed key-value store.
 */

export { CleisClient, type CleisClientOptions, Transport } from './client';
export { Frame, CommandCode, ResponseCode, FrameFlags } from './frame';
export { CleisError, ServerError, ProtocolError } from './errors';
export { GrpcTransport, type GrpcTransportOptions } from './grpc_transport';
export type { GetResponse, QueryResponse, QueryRow } from './client';
