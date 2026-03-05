package cleis

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// GrpcTransport wraps a gRPC channel for the Cleis service.
// Uses hand-rolled protobuf encoding matching cleis.proto field numbers.
type GrpcTransport struct {
	conn      *grpc.ClientConn
	timeoutMs int
}

// NewGrpcTransport creates a new gRPC transport.
func NewGrpcTransport(addr string, useTls bool, timeoutMs int) (*GrpcTransport, error) {
	var opts []grpc.DialOption
	if useTls {
		opts = append(opts, grpc.WithTransportCredentials(credentials.NewTLS(nil)))
	} else {
		opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(timeoutMs)*time.Millisecond)
	defer cancel()

	conn, err := grpc.DialContext(ctx, addr, opts...)
	if err != nil {
		return nil, fmt.Errorf("cleis grpc: dial failed: %w", err)
	}
	return &GrpcTransport{conn: conn, timeoutMs: timeoutMs}, nil
}

func (t *GrpcTransport) Close() error {
	return t.conn.Close()
}

// GrpcClient is a Cleis client using gRPC transport.
type GrpcClient struct {
	transport *GrpcTransport
}

// DialGrpc creates a gRPC-backed Cleis client.
func DialGrpc(addr string, useTls bool) (*GrpcClient, error) {
	t, err := NewGrpcTransport(addr, useTls, 30000)
	if err != nil {
		return nil, err
	}
	return &GrpcClient{transport: t}, nil
}

func (c *GrpcClient) Close() error {
	return c.transport.Close()
}

// rawCall sends a raw protobuf-encoded request and returns the raw response.
// BUG FIX: The previous implementation used a separate `resp` variable that
// was never read from the rawMessage. Now we pass a pointer to rawMessage
// for the response and read back from it.
func (c *GrpcClient) rawCall(ctx context.Context, method string, req []byte) ([]byte, error) {
	respMsg := &rawMessage{data: nil}
	err := c.transport.conn.Invoke(
		ctx, method,
		&rawMessage{data: req},
		respMsg,
		grpc.ForceCodec(rawCodec{}),
	)
	if err != nil {
		return nil, fmt.Errorf("cleis grpc: %w", err)
	}
	return respMsg.data, nil
}

// rawCodec passes bytes through without serialization.
type rawCodec struct{}

func (rawCodec) Marshal(v interface{}) ([]byte, error) {
	msg, ok := v.(*rawMessage)
	if !ok {
		return nil, fmt.Errorf("rawCodec: unexpected type %T", v)
	}
	return msg.data, nil
}

func (rawCodec) Unmarshal(data []byte, v interface{}) error {
	msg, ok := v.(*rawMessage)
	if !ok {
		return fmt.Errorf("rawCodec: unexpected type %T", v)
	}
	msg.data = append([]byte{}, data...)
	return nil
}

func (rawCodec) Name() string { return "raw" }

type rawMessage struct {
	data []byte
}

// ── KV Operations ────────────────────────────────────────────────────

// Get retrieves a key via gRPC.
func (c *GrpcClient) Get(ctx context.Context, key string) (*GetResponse, error) {
	req := encodeGetRequest(key)
	resp, err := c.rawCall(ctx, "/cleis.v1.Cleis/Get", req)
	if err != nil {
		return nil, err
	}
	return decodeGetResponse(resp), nil
}

// Set stores a key-value pair via gRPC.
func (c *GrpcClient) Set(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	req := encodeSetRequest(key, value, uint64(ttl.Seconds()), false)
	_, err := c.rawCall(ctx, "/cleis.v1.Cleis/Set", req)
	return err
}

// Delete removes a key via gRPC.
func (c *GrpcClient) Delete(ctx context.Context, key string) (bool, error) {
	req := encodeDeleteRequest(key)
	resp, err := c.rawCall(ctx, "/cleis.v1.Cleis/Delete", req)
	if err != nil {
		return false, err
	}
	return decodeDeleteResponse(resp), nil
}

// Exists checks if a key exists via gRPC (emulated via Get).
func (c *GrpcClient) Exists(ctx context.Context, key string) (bool, error) {
	r, err := c.Get(ctx, key)
	if err != nil {
		return false, err
	}
	return r.Found, nil
}

// MGet retrieves multiple keys via gRPC.
func (c *GrpcClient) MGet(ctx context.Context, keys []string) ([]GetResponse, error) {
	var buf []byte
	for _, k := range keys {
		buf = append(buf, encodeFieldString(1, k)...)
	}
	resp, err := c.rawCall(ctx, "/cleis.v1.Cleis/MGet", buf)
	if err != nil {
		return nil, err
	}
	return decodeMGetResponse(resp), nil
}

// MSet sets multiple key-value pairs via gRPC.
func (c *GrpcClient) MSet(ctx context.Context, entries map[string][]byte) error {
	var buf []byte
	for k, v := range entries {
		// Each entry is a sub-message on field 1 (SetEntry)
		entryBuf := encodeSetRequest(k, v, 0, false)
		buf = append(buf, encodeFieldBytes(1, entryBuf)...)
	}
	_, err := c.rawCall(ctx, "/cleis.v1.Cleis/MSet", buf)
	return err
}

// Query executes a CQL query via gRPC.
func (c *GrpcClient) Query(ctx context.Context, cql string) (*QueryResponse, error) {
	req := encodeQueryRequest(cql)
	resp, err := c.rawCall(ctx, "/cleis.v1.Cleis/Query", req)
	if err != nil {
		return nil, err
	}
	return decodeQueryResponse(resp), nil
}

// ── Transaction Operations ───────────────────────────────────────────

// GrpcTx is a transaction over gRPC.
type GrpcTx struct {
	txnId     uint64
	client    *GrpcClient
	completed bool
}

// Begin starts an MVCC transaction via gRPC.
func (c *GrpcClient) Begin(ctx context.Context) (*GrpcTx, error) {
	return c.BeginWithTimeout(ctx, 30*time.Second)
}

// BeginWithTimeout starts a transaction with custom timeout.
func (c *GrpcClient) BeginWithTimeout(ctx context.Context, timeout time.Duration) (*GrpcTx, error) {
	req := encodeTxnBeginRequest(uint64(timeout.Milliseconds()))
	resp, err := c.rawCall(ctx, "/cleis.v1.Cleis/TxnBegin", req)
	if err != nil {
		return nil, err
	}
	txnId := decodeTxnBeginResponse(resp)
	return &GrpcTx{txnId: txnId, client: c}, nil
}

func (tx *GrpcTx) Get(ctx context.Context, key string) (*GetResponse, error) {
	req := encodeTxnGetRequest(tx.txnId, key)
	resp, err := tx.client.rawCall(ctx, "/cleis.v1.Cleis/TxnGet", req)
	if err != nil {
		return nil, err
	}
	return decodeTxnGetResponse(resp), nil
}

func (tx *GrpcTx) Set(ctx context.Context, key string, value []byte) error {
	req := encodeTxnSetRequest(tx.txnId, key, value, 0)
	_, err := tx.client.rawCall(ctx, "/cleis.v1.Cleis/TxnSet", req)
	return err
}

func (tx *GrpcTx) Delete(ctx context.Context, key string) error {
	req := encodeTxnDeleteRequest(tx.txnId, key)
	_, err := tx.client.rawCall(ctx, "/cleis.v1.Cleis/TxnDelete", req)
	return err
}

func (tx *GrpcTx) Commit(ctx context.Context) (uint64, error) {
	req := encodeTxnCommitRequest(tx.txnId)
	resp, err := tx.client.rawCall(ctx, "/cleis.v1.Cleis/TxnCommit", req)
	if err != nil {
		return 0, err
	}
	tx.completed = true
	return decodeTxnCommitResponse(resp), nil
}

func (tx *GrpcTx) Abort(ctx context.Context) error {
	req := encodeTxnAbortRequest(tx.txnId)
	_, err := tx.client.rawCall(ctx, "/cleis.v1.Cleis/TxnAbort", req)
	tx.completed = true
	return err
}

// ── Admin Operations ─────────────────────────────────────────────────

// GrpcInfoResponse is the result of a NodeInfo admin RPC.
type GrpcInfoResponse struct {
	NodeId                 uint64
	Version                string
	UptimeSeconds          uint64
	ConnectedClients       uint64
	UsedMemoryBytes        uint64
	MaxMemoryBytes         uint64
	TotalKeys              uint64
	TotalCommandsProcessed uint64
}

// NodeInfo returns node-level server information via admin gRPC.
func (c *GrpcClient) NodeInfo(ctx context.Context) (*GrpcInfoResponse, error) {
	resp, err := c.rawCall(ctx, "/cleis.admin.v1.Admin/NodeInfo", []byte{})
	if err != nil {
		return nil, err
	}
	return decodeNodeInfoResponse(resp), nil
}

// Ping the server via gRPC (uses NodeInfo admin call).
func (c *GrpcClient) Ping(ctx context.Context) (string, error) {
	_, err := c.rawCall(ctx, "/cleis.admin.v1.Admin/NodeInfo", []byte{})
	if err != nil {
		return "", err
	}
	return "PONG", nil
}

// GrpcClusterNode represents a node in the cluster.
type GrpcClusterNode struct {
	NodeId  uint64
	Address string
	State   string
}

// GrpcClusterInfoResponse is the result of a ClusterInfo admin RPC.
type GrpcClusterInfoResponse struct {
	NodeCount       uint64
	ShardMapVersion uint64
	Nodes           []GrpcClusterNode
}

// ClusterInfo returns cluster topology via admin gRPC.
func (c *GrpcClient) ClusterInfo(ctx context.Context) (*GrpcClusterInfoResponse, error) {
	resp, err := c.rawCall(ctx, "/cleis.admin.v1.Admin/ClusterInfo", []byte{})
	if err != nil {
		return nil, err
	}
	return decodeClusterInfoResponse(resp), nil
}

// GrpcShardAssignment represents a shard-to-node mapping.
type GrpcShardAssignment struct {
	ShardId     uint32
	PrimaryNode uint64
}

// GrpcShardMapResponse is the result of a ShardMap admin RPC.
type GrpcShardMapResponse struct {
	Version     uint64
	Assignments []GrpcShardAssignment
}

// ShardMap returns the shard assignment map via admin gRPC.
func (c *GrpcClient) ShardMap(ctx context.Context) (*GrpcShardMapResponse, error) {
	resp, err := c.rawCall(ctx, "/cleis.admin.v1.Admin/ShardMap", []byte{})
	if err != nil {
		return nil, err
	}
	return decodeShardMapResponse(resp), nil
}

// TriggerSnapshot triggers a snapshot on the server.
func (c *GrpcClient) TriggerSnapshot(ctx context.Context) error {
	_, err := c.rawCall(ctx, "/cleis.admin.v1.Admin/TriggerSnapshot", []byte{})
	return err
}

// SlowLog returns the slow log entries.
func (c *GrpcClient) SlowLog(ctx context.Context) ([]byte, error) {
	return c.rawCall(ctx, "/cleis.admin.v1.Admin/SlowLog", []byte{})
}

// IndexList returns the list of indexes for a collection.
func (c *GrpcClient) IndexList(ctx context.Context, collection string) ([]byte, error) {
	req := encodeFieldString(1, collection)
	return c.rawCall(ctx, "/cleis.admin.v1.Admin/IndexList", req)
}

// ── Minimal protobuf encoding matching cleis.proto field numbers ─────

func encodeVarint(v uint64) []byte {
	var buf []byte
	for v >= 0x80 {
		buf = append(buf, byte(v)|0x80)
		v >>= 7
	}
	buf = append(buf, byte(v))
	return buf
}

func encodeFieldString(fieldNum int, s string) []byte {
	tag := encodeVarint(uint64(fieldNum<<3 | 2))
	data := []byte(s)
	return append(tag, append(encodeVarint(uint64(len(data))), data...)...)
}

func encodeFieldBytes(fieldNum int, b []byte) []byte {
	tag := encodeVarint(uint64(fieldNum<<3 | 2))
	return append(tag, append(encodeVarint(uint64(len(b))), b...)...)
}

func encodeFieldVarint(fieldNum int, v uint64) []byte {
	if v == 0 {
		return nil
	}
	tag := encodeVarint(uint64(fieldNum<<3 | 0))
	return append(tag, encodeVarint(v)...)
}

func encodeGetRequest(key string) []byte              { return encodeFieldString(1, key) }
func encodeDeleteRequest(key string) []byte            { return encodeFieldString(1, key) }
func encodeQueryRequest(cql string) []byte             { return encodeFieldString(1, cql) }
func encodeTxnBeginRequest(timeoutMs uint64) []byte    { return encodeFieldVarint(1, timeoutMs) }
func encodeTxnCommitRequest(txnId uint64) []byte       { return encodeFieldVarint(1, txnId) }
func encodeTxnAbortRequest(txnId uint64) []byte        { return encodeFieldVarint(1, txnId) }

func encodeSetRequest(key string, value []byte, ttl uint64, nx bool) []byte {
	var buf []byte
	buf = append(buf, encodeFieldString(1, key)...)
	buf = append(buf, encodeFieldBytes(2, value)...)
	if ttl > 0 { buf = append(buf, encodeFieldVarint(3, ttl)...) }
	if nx { buf = append(buf, encodeFieldVarint(4, 1)...) }
	return buf
}

func encodeTxnGetRequest(txnId uint64, key string) []byte {
	return append(encodeFieldVarint(1, txnId), encodeFieldString(2, key)...)
}

func encodeTxnSetRequest(txnId uint64, key string, value []byte, ttl uint64) []byte {
	buf := encodeFieldVarint(1, txnId)
	buf = append(buf, encodeFieldString(2, key)...)
	buf = append(buf, encodeFieldBytes(3, value)...)
	if ttl > 0 { buf = append(buf, encodeFieldVarint(4, ttl)...) }
	return buf
}

func encodeTxnDeleteRequest(txnId uint64, key string) []byte {
	return append(encodeFieldVarint(1, txnId), encodeFieldString(2, key)...)
}

// ── Minimal protobuf decoding ───────────────────────────────────────

func decodeVarint(data []byte, offset int) (uint64, int) {
	var v uint64
	shift := uint(0)
	for offset < len(data) {
		b := data[offset]
		v |= uint64(b&0x7F) << shift
		offset++
		if b&0x80 == 0 { break }
		shift += 7
	}
	return v, offset
}

func decodeGetResponse(data []byte) *GetResponse {
	if data == nil || len(data) == 0 { return &GetResponse{Found: false} }
	offset := 0
	found := false
	var value []byte
	var versionTs uint64
	for offset < len(data) {
		tag, next := decodeVarint(data, offset)
		fnum := int(tag >> 3)
		wtype := int(tag & 7)
		offset = next
		if wtype == 0 {
			v, n := decodeVarint(data, offset)
			offset = n
			if fnum == 1 { found = v != 0 }
			if fnum == 3 { versionTs = v }
		} else if wtype == 2 {
			ln, n := decodeVarint(data, offset)
			offset = n
			if fnum == 2 { value = append([]byte{}, data[offset:offset+int(ln)]...) }
			offset += int(ln)
		}
	}
	if found { return &GetResponse{Found: true, Value: value, VersionTs: versionTs} }
	return &GetResponse{Found: false}
}

func decodeDeleteResponse(data []byte) bool {
	if data == nil { return false }
	offset := 0
	for offset < len(data) {
		tag, next := decodeVarint(data, offset)
		offset = next
		if tag&7 == 0 {
			v, n := decodeVarint(data, offset)
			offset = n
			if int(tag>>3) == 1 { return v != 0 }
		}
	}
	return false
}

func decodeTxnBeginResponse(data []byte) uint64 {
	if data == nil { return 0 }
	offset := 0
	for offset < len(data) {
		tag, next := decodeVarint(data, offset)
		offset = next
		if tag&7 == 0 {
			v, n := decodeVarint(data, offset)
			offset = n
			if int(tag>>3) == 1 { return v }
		}
	}
	return 0
}

func decodeTxnGetResponse(data []byte) *GetResponse { return decodeGetResponse(data) }
func decodeTxnCommitResponse(data []byte) uint64    { return decodeTxnBeginResponse(data) }

// decodeQueryResponse fully parses the QueryResponse protobuf.
// QueryResponse: repeated QueryRow rows = 1; uint64 total_count = 2;
// QueryRow: string key = 1; bytes value = 2;
func decodeQueryResponse(data []byte) *QueryResponse {
	if data == nil || len(data) == 0 {
		return &QueryResponse{Rows: nil, TotalCount: 0}
	}
	var rows []QueryRow
	var totalCount uint64
	offset := 0
	for offset < len(data) {
		tag, next := decodeVarint(data, offset)
		fnum := int(tag >> 3)
		wtype := int(tag & 7)
		offset = next
		if wtype == 0 {
			v, n := decodeVarint(data, offset)
			offset = n
			if fnum == 2 { totalCount = v }
		} else if wtype == 2 {
			ln, n := decodeVarint(data, offset)
			offset = n
			if fnum == 1 {
				// Sub-message: QueryRow
				row := decodeQueryRow(data[offset : offset+int(ln)])
				rows = append(rows, row)
			}
			offset += int(ln)
		}
	}
	return &QueryResponse{Rows: rows, TotalCount: totalCount}
}

func decodeQueryRow(data []byte) QueryRow {
	var key string
	var value []byte
	offset := 0
	for offset < len(data) {
		tag, next := decodeVarint(data, offset)
		fnum := int(tag >> 3)
		wtype := int(tag & 7)
		offset = next
		if wtype == 2 {
			ln, n := decodeVarint(data, offset)
			offset = n
			if fnum == 1 { key = string(data[offset : offset+int(ln)]) }
			if fnum == 2 { value = append([]byte{}, data[offset:offset+int(ln)]...) }
			offset += int(ln)
		} else if wtype == 0 {
			_, n := decodeVarint(data, offset)
			offset = n
		}
	}
	return QueryRow{Key: key, Value: value}
}

func decodeMGetResponse(data []byte) []GetResponse {
	if data == nil || len(data) == 0 { return nil }
	var results []GetResponse
	offset := 0
	for offset < len(data) {
		tag, next := decodeVarint(data, offset)
		fnum := int(tag >> 3)
		wtype := int(tag & 7)
		offset = next
		if wtype == 2 && fnum == 1 {
			ln, n := decodeVarint(data, offset)
			offset = n
			sub := decodeGetResponse(data[offset : offset+int(ln)])
			results = append(results, *sub)
			offset += int(ln)
		} else if wtype == 0 {
			_, n := decodeVarint(data, offset)
			offset = n
		}
	}
	return results
}

func decodeNodeInfoResponse(data []byte) *GrpcInfoResponse {
	if data == nil { return &GrpcInfoResponse{} }
	r := &GrpcInfoResponse{}
	offset := 0
	for offset < len(data) {
		tag, next := decodeVarint(data, offset)
		fnum := int(tag >> 3)
		wtype := int(tag & 7)
		offset = next
		if wtype == 0 {
			v, n := decodeVarint(data, offset)
			offset = n
			switch fnum {
			case 1: r.NodeId = v
			case 3: r.UptimeSeconds = v
			case 4: r.ConnectedClients = v
			case 5: r.UsedMemoryBytes = v
			case 6: r.MaxMemoryBytes = v
			case 7: r.TotalKeys = v
			case 8: r.TotalCommandsProcessed = v
			}
		} else if wtype == 2 {
			ln, n := decodeVarint(data, offset)
			offset = n
			if fnum == 2 { r.Version = string(data[offset : offset+int(ln)]) }
			offset += int(ln)
		}
	}
	return r
}

func decodeClusterInfoResponse(data []byte) *GrpcClusterInfoResponse {
	if data == nil { return &GrpcClusterInfoResponse{} }
	r := &GrpcClusterInfoResponse{}
	offset := 0
	for offset < len(data) {
		tag, next := decodeVarint(data, offset)
		fnum := int(tag >> 3)
		wtype := int(tag & 7)
		offset = next
		if wtype == 0 {
			v, n := decodeVarint(data, offset)
			offset = n
			if fnum == 1 { r.NodeCount = v }
			if fnum == 2 { r.ShardMapVersion = v }
		} else if wtype == 2 {
			ln, n := decodeVarint(data, offset)
			offset = n
			if fnum == 3 {
				// sub-message: ClusterNodeInfo
				node := decodeClusterNodeInfo(data[offset : offset+int(ln)])
				r.Nodes = append(r.Nodes, node)
			}
			offset += int(ln)
		}
	}
	return r
}

func decodeClusterNodeInfo(data []byte) GrpcClusterNode {
	var n GrpcClusterNode
	offset := 0
	for offset < len(data) {
		tag, next := decodeVarint(data, offset)
		fnum := int(tag >> 3)
		wtype := int(tag & 7)
		offset = next
		if wtype == 0 {
			v, off := decodeVarint(data, offset)
			offset = off
			if fnum == 1 { n.NodeId = v }
		} else if wtype == 2 {
			ln, off := decodeVarint(data, offset)
			offset = off
			if fnum == 2 { n.Address = string(data[offset : offset+int(ln)]) }
			if fnum == 3 { n.State = string(data[offset : offset+int(ln)]) }
			offset += int(ln)
		}
	}
	return n
}

func decodeShardMapResponse(data []byte) *GrpcShardMapResponse {
	if data == nil { return &GrpcShardMapResponse{} }
	r := &GrpcShardMapResponse{}
	offset := 0
	for offset < len(data) {
		tag, next := decodeVarint(data, offset)
		fnum := int(tag >> 3)
		wtype := int(tag & 7)
		offset = next
		if wtype == 0 {
			v, n := decodeVarint(data, offset)
			offset = n
			if fnum == 1 { r.Version = v }
		} else if wtype == 2 {
			ln, n := decodeVarint(data, offset)
			offset = n
			if fnum == 2 {
				a := decodeShardAssignment(data[offset : offset+int(ln)])
				r.Assignments = append(r.Assignments, a)
			}
			offset += int(ln)
		}
	}
	return r
}

func decodeShardAssignment(data []byte) GrpcShardAssignment {
	var a GrpcShardAssignment
	offset := 0
	for offset < len(data) {
		tag, next := decodeVarint(data, offset)
		fnum := int(tag >> 3)
		wtype := int(tag & 7)
		offset = next
		if wtype == 0 {
			v, n := decodeVarint(data, offset)
			offset = n
			if fnum == 1 { a.ShardId = uint32(v) }
			if fnum == 2 { a.PrimaryNode = v }
		}
	}
	return a
}
