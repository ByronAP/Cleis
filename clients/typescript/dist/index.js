"use strict";
// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
Object.defineProperty(exports, "__esModule", { value: true });
exports.GrpcTransport = exports.ProtocolError = exports.ServerError = exports.CleisError = exports.FrameFlags = exports.ResponseCode = exports.CommandCode = exports.Transport = exports.CleisClient = void 0;
/**
 * @module @cleis/client
 * Official TypeScript/Node.js client for the Cleis distributed key-value store.
 */
var client_1 = require("./client");
Object.defineProperty(exports, "CleisClient", { enumerable: true, get: function () { return client_1.CleisClient; } });
Object.defineProperty(exports, "Transport", { enumerable: true, get: function () { return client_1.Transport; } });
var frame_1 = require("./frame");
Object.defineProperty(exports, "CommandCode", { enumerable: true, get: function () { return frame_1.CommandCode; } });
Object.defineProperty(exports, "ResponseCode", { enumerable: true, get: function () { return frame_1.ResponseCode; } });
Object.defineProperty(exports, "FrameFlags", { enumerable: true, get: function () { return frame_1.FrameFlags; } });
var errors_1 = require("./errors");
Object.defineProperty(exports, "CleisError", { enumerable: true, get: function () { return errors_1.CleisError; } });
Object.defineProperty(exports, "ServerError", { enumerable: true, get: function () { return errors_1.ServerError; } });
Object.defineProperty(exports, "ProtocolError", { enumerable: true, get: function () { return errors_1.ProtocolError; } });
var grpc_transport_1 = require("./grpc_transport");
Object.defineProperty(exports, "GrpcTransport", { enumerable: true, get: function () { return grpc_transport_1.GrpcTransport; } });
