package cleis

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vmihailenco/msgpack/v5"
)

// Client is a Cleis client connection.
type Client struct {
	conn  net.Conn
	mu    sync.Mutex // serializes reads/writes (single connection)
	nextID atomic.Uint64
	opts  Options
}

// GetResponse is the result of a GET operation.
type GetResponse struct {
	Found     bool
	Value     []byte
	VersionTs uint64
}

// QueryRow is a single row from a CQL query result.
type QueryRow struct {
	Key   string
	Value []byte
}

// QueryResponse is the result of a QUERY operation.
type QueryResponse struct {
	Rows       []QueryRow
	TotalCount uint64
}

// TxnExecOp represents an operation in a TXN_EXEC batch.
type TxnExecOp struct {
	Op         string  `msgpack:"op"`
	Key        string  `msgpack:"key"`
	Value      []byte  `msgpack:"value,omitempty"`
	TtlSeconds *uint64 `msgpack:"ttl_seconds,omitempty"`
}

// TxnExecOpResult represents the result of a single operation in a TXN_EXEC batch.
type TxnExecOpResult struct {
	Index uint32 `msgpack:"index"`
	Ok    bool   `msgpack:"ok"`
	Error string `msgpack:"error,omitempty"`
}

// TxnExecResponse represents the result of a TXN_EXEC batch.
type TxnExecResponse struct {
	CommitTs uint64            `msgpack:"commit_ts"`
	Ok       bool              `msgpack:"ok"`
	Results  []TxnExecOpResult `msgpack:"results"`
}

// Tx is an active MVCC transaction.
type Tx struct {
	txnID     uint64
	client    *Client
	completed bool
}

// Dial connects to a Cleis server with default options.
func Dial(addr string) (*Client, error) {
	return DialWithOptions(addr, DefaultOptions())
}

// DialWithOptions connects to a Cleis server with custom options.
func DialWithOptions(addr string, opts Options) (*Client, error) {
	conn, err := net.DialTimeout("tcp", addr, time.Duration(opts.TimeoutMs)*time.Millisecond)
	if err != nil {
		return nil, fmt.Errorf("cleis: connect failed: %w", err)
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}

	// Wrap with TLS if requested (default: true)
	if opts.UseTLS {
		tlsConn := tls.Client(conn, &tls.Config{
			InsecureSkipVerify: true, // Accept self-signed certs
		})
		if err := tlsConn.Handshake(); err != nil {
			conn.Close()
			return nil, fmt.Errorf("cleis: TLS handshake failed: %w", err)
		}
		conn = tlsConn
	}

	c := &Client{conn: conn, opts: opts}
	c.nextID.Store(1)
	return c, nil
}

// Close closes the connection.
func (c *Client) Close() error {
	return c.conn.Close()
}

func (c *Client) request(ctx context.Context, cmd uint16, payload []byte, txnID *uint64) (*Frame, error) {
	return c.requestWithFlags(ctx, cmd, payload, txnID, 0)
}

func (c *Client) requestWithFlags(ctx context.Context, cmd uint16, payload []byte, txnID *uint64, flags FrameFlags) (*Frame, error) {
	corrID := c.nextID.Add(1)
	f := &Frame{
		CorrelationID: corrID,
		Flags:         flags,
		Code:          cmd,
		TxnID:         txnID,
		Payload:       payload,
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	// Set deadline from context
	if deadline, ok := ctx.Deadline(); ok {
		_ = c.conn.SetDeadline(deadline)
	} else {
		_ = c.conn.SetDeadline(time.Now().Add(time.Duration(c.opts.TimeoutMs) * time.Millisecond))
	}

	if err := WriteFrame(c.conn, f); err != nil {
		return nil, fmt.Errorf("cleis: write failed: %w", err)
	}

	resp, err := ReadFrame(c.conn)
	if err != nil {
		return nil, fmt.Errorf("cleis: read failed: %w", err)
	}

	return resp, nil
}

func checkResp(resp *Frame) error {
	if resp.Code != RespOk && resp.Code != RespNotFound {
		return &ServerError{Code: resp.Code}
	}
	return nil
}

// ── KV Operations ────────────────────────────────────────────────────

// Get retrieves the value for a key.
func (c *Client) Get(ctx context.Context, key string) (*GetResponse, error) {
	payload, _ := msgpack.Marshal(map[string]interface{}{"key": key})
	resp, err := c.request(ctx, CmdGet, payload, nil)
	if err != nil {
		return nil, err
	}
	if resp.Code == RespNotFound {
		return &GetResponse{Found: false}, nil
	}
	if err := checkResp(resp); err != nil {
		return nil, err
	}
	// Server sends raw value bytes directly as payload
	value := make([]byte, len(resp.Payload))
	copy(value, resp.Payload)
	return &GetResponse{Found: true, Value: value}, nil
}

// SetOptions configures a SET operation.
type SetOptions struct {
	TTL         time.Duration
	IfNotExists bool
	SyncAck     bool
}

// Set sets a key-value pair with an optional TTL.
func (c *Client) Set(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	return c.SetWithOptions(ctx, key, value, SetOptions{TTL: ttl})
}

// SetNX sets a key-value pair with if-not-exists semantics.
func (c *Client) SetNX(ctx context.Context, key string, value []byte, ttl time.Duration, ifNotExists bool) error {
	return c.SetWithOptions(ctx, key, value, SetOptions{TTL: ttl, IfNotExists: ifNotExists})
}

// SetWithOptions sets a key-value pair with full control.
func (c *Client) SetWithOptions(ctx context.Context, key string, value []byte, opts SetOptions) error {
	payload, _ := msgpack.Marshal(map[string]interface{}{
		"key": key, "value": value, "ttl_seconds": uint64(opts.TTL.Seconds()), "if_not_exists": opts.IfNotExists,
	})
	var flags FrameFlags
	if opts.SyncAck {
		flags |= FlagSyncAck
	}
	resp, err := c.requestWithFlags(ctx, CmdSet, payload, nil, flags)
	if err != nil {
		return err
	}
	return checkResp(resp)
}

// Delete removes a key.
func (c *Client) Delete(ctx context.Context, key string) (bool, error) {
	payload, _ := msgpack.Marshal(map[string]interface{}{"key": key})
	resp, err := c.request(ctx, CmdDelete, payload, nil)
	if err != nil {
		return false, err
	}
	if err := checkResp(resp); err != nil {
		return false, err
	}
	var raw deletedResponseRaw
	_ = msgpack.Unmarshal(resp.Payload, &raw)
	return raw.Deleted, nil
}

// Exists checks if a key exists.
func (c *Client) Exists(ctx context.Context, key string) (bool, error) {
	payload, _ := msgpack.Marshal(map[string]interface{}{"key": key})
	resp, err := c.request(ctx, CmdExists, payload, nil)
	if err != nil {
		return false, err
	}
	if err := checkResp(resp); err != nil {
		return false, err
	}
	var raw existsResponseRaw
	_ = msgpack.Unmarshal(resp.Payload, &raw)
	return raw.Exists, nil
}

// MGet retrieves multiple keys.
func (c *Client) MGet(ctx context.Context, keys []string) ([]GetResponse, error) {
	payload, _ := msgpack.Marshal(map[string]interface{}{"keys": keys})
	resp, err := c.request(ctx, CmdMGet, payload, nil)
	if err != nil {
		return nil, err
	}
	if err := checkResp(resp); err != nil {
		return nil, err
	}
	var raw mgetResponseRaw
	if err := msgpack.Unmarshal(resp.Payload, &raw); err != nil {
		return nil, fmt.Errorf("cleis: decode error: %w", err)
	}
	results := make([]GetResponse, len(raw.Values))
	for i, v := range raw.Values {
		if v != nil && v.Found {
			results[i] = GetResponse{Found: true, Value: v.Value, VersionTs: v.VersionTs}
		}
	}
	return results, nil
}

// MSet sets multiple key-value pairs atomically.
func (c *Client) MSet(ctx context.Context, entries map[string][]byte) error {
	type entry struct {
		Key        string `msgpack:"key"`
		Value      []byte `msgpack:"value"`
		TtlSeconds uint64 `msgpack:"ttl_seconds"`
	}
	var list []entry
	for k, v := range entries {
		list = append(list, entry{Key: k, Value: v})
	}
	payload, _ := msgpack.Marshal(map[string]interface{}{"entries": list})
	resp, err := c.request(ctx, CmdMSet, payload, nil)
	if err != nil {
		return err
	}
	return checkResp(resp)
}

// ── Query Operations ─────────────────────────────────────────────────

// Query executes a CQL query.
func (c *Client) Query(ctx context.Context, cql string) (*QueryResponse, error) {
	payload, _ := msgpack.Marshal(map[string]interface{}{"cql": cql})
	resp, err := c.request(ctx, CmdQuery, payload, nil)
	if err != nil {
		return nil, err
	}
	if err := checkResp(resp); err != nil {
		return nil, err
	}
	var raw queryResponseRaw
	if err := msgpack.Unmarshal(resp.Payload, &raw); err != nil {
		return nil, fmt.Errorf("cleis: decode error: %w", err)
	}
	rows := make([]QueryRow, len(raw.Rows))
	for i, r := range raw.Rows {
		rows[i] = QueryRow{Key: r.Key, Value: r.Value}
	}
	return &QueryResponse{Rows: rows, TotalCount: raw.TotalCount}, nil
}

// ── Transaction Operations ───────────────────────────────────────────

// Begin starts a new MVCC transaction.
func (c *Client) Begin(ctx context.Context) (*Tx, error) {
	return c.BeginWithTimeout(ctx, 30*time.Second)
}

// BeginWithTimeout starts a transaction with a custom timeout.
func (c *Client) BeginWithTimeout(ctx context.Context, timeout time.Duration) (*Tx, error) {
	payload, _ := msgpack.Marshal(map[string]interface{}{"timeout_ms": uint64(timeout.Milliseconds())})
	resp, err := c.request(ctx, CmdTxnBegin, payload, nil)
	if err != nil {
		return nil, err
	}
	if err := checkResp(resp); err != nil {
		return nil, err
	}
	var raw txnBeginResponseRaw
	if err := msgpack.Unmarshal(resp.Payload, &raw); err != nil {
		return nil, fmt.Errorf("cleis: decode error: %w", err)
	}
	return &Tx{txnID: raw.TxnID, client: c}, nil
}

// Get reads a key within the transaction.
func (tx *Tx) Get(ctx context.Context, key string) (*GetResponse, error) {
	payload, _ := msgpack.Marshal(map[string]interface{}{"key": key})
	txnID := tx.txnID
	resp, err := tx.client.request(ctx, CmdTxnGet, payload, &txnID)
	if err != nil {
		return nil, err
	}
	if resp.Code == RespNotFound {
		return &GetResponse{Found: false}, nil
	}
	if err := checkResp(resp); err != nil {
		return nil, err
	}
	// Server sends raw value bytes directly as payload
	value := make([]byte, len(resp.Payload))
	copy(value, resp.Payload)
	return &GetResponse{Found: true, Value: value}, nil
}

// Set writes a key within the transaction.
func (tx *Tx) Set(ctx context.Context, key string, value []byte) error {
	payload, _ := msgpack.Marshal(map[string]interface{}{"key": key, "value": value, "ttl_seconds": uint64(0)})
	txnID := tx.txnID
	resp, err := tx.client.request(ctx, CmdTxnSet, payload, &txnID)
	if err != nil {
		return err
	}
	return checkResp(resp)
}

// Delete marks a key for deletion within the transaction.
func (tx *Tx) Delete(ctx context.Context, key string) error {
	payload, _ := msgpack.Marshal(map[string]interface{}{"key": key})
	txnID := tx.txnID
	resp, err := tx.client.request(ctx, CmdTxnDelete, payload, &txnID)
	if err != nil {
		return err
	}
	return checkResp(resp)
}

// Commit commits the transaction.
func (tx *Tx) Commit(ctx context.Context) (uint64, error) {
	payload, _ := msgpack.Marshal(map[string]interface{}{})
	txnID := tx.txnID
	resp, err := tx.client.request(ctx, CmdTxnCommit, payload, &txnID)
	if err != nil {
		return 0, err
	}
	if err := checkResp(resp); err != nil {
		return 0, err
	}
	tx.completed = true
	var raw commitResponseRaw
	_ = msgpack.Unmarshal(resp.Payload, &raw)
	return raw.CommitTs, nil
}

// Abort aborts the transaction.
func (tx *Tx) Abort(ctx context.Context) error {
	payload, _ := msgpack.Marshal(map[string]interface{}{})
	txnID := tx.txnID
	resp, err := tx.client.request(ctx, CmdTxnAbort, payload, &txnID)
	if err != nil {
		return err
	}
	tx.completed = true
	return checkResp(resp)
}

// Exec executes multiple operations as a single transaction in one round-trip.
func (c *Client) Exec(ctx context.Context, ops []TxnExecOp, onError *string) (*TxnExecResponse, error) {
	req := txnExecRequestPayload{
		Ops:     ops,
		OnError: onError,
	}
	payload, _ := msgpack.Marshal(req)
	resp, err := c.request(ctx, CmdTxnExec, payload, nil)
	if err != nil {
		return nil, err
	}
	if err := checkResp(resp); err != nil {
		return nil, err
	}
	var raw TxnExecResponse
	if err := msgpack.Unmarshal(resp.Payload, &raw); err != nil {
		return nil, fmt.Errorf("cleis: decode error: %w", err)
	}
	return &raw, nil
}

// ── Admin Operations ─────────────────────────────────────────────────

// Ping sends a PING to the server.
func (c *Client) Ping(ctx context.Context) (string, error) {
	payload, _ := msgpack.Marshal(map[string]interface{}{})
	resp, err := c.request(ctx, CmdPing, payload, nil)
	if err != nil {
		return "", err
	}
	if err := checkResp(resp); err != nil {
		return "", err
	}
	var raw pingResponseRaw
	_ = msgpack.Unmarshal(resp.Payload, &raw)
	return raw.Pong, nil
}

// InfoResponse is the result of an INFO operation.
type InfoResponse struct {
	Version                string `msgpack:"version"`
	UptimeSeconds          uint64 `msgpack:"uptime_seconds"`
	ConnectedClients       uint64 `msgpack:"connected_clients"`
	UsedMemoryBytes        uint64 `msgpack:"used_memory_bytes"`
	MaxMemoryBytes         uint64 `msgpack:"max_memory_bytes"`
	TotalCommandsProcessed uint64 `msgpack:"total_commands_processed"`
	ShardCount             uint64 `msgpack:"shard_count"`
}

// Info returns server information.
func (c *Client) Info(ctx context.Context) (*InfoResponse, error) {
	payload, _ := msgpack.Marshal(map[string]interface{}{})
	resp, err := c.request(ctx, CmdInfo, payload, nil)
	if err != nil {
		return nil, err
	}
	if err := checkResp(resp); err != nil {
		return nil, err
	}
	var raw InfoResponse
	if err := msgpack.Unmarshal(resp.Payload, &raw); err != nil {
		return nil, fmt.Errorf("cleis: decode error: %w", err)
	}
	return &raw, nil
}

// Auth authenticates the connection.
func (c *Client) Auth(ctx context.Context, username, password string) error {
	payload, _ := msgpack.Marshal(map[string]interface{}{"username": username, "password": password})
	resp, err := c.request(ctx, CmdAuth, payload, nil)
	if err != nil {
		return err
	}
	return checkResp(resp)
}

// ClusterNode represents a node in the cluster.
type ClusterNode struct {
	NodeID  uint64 `msgpack:"node_id"`
	Address string `msgpack:"address"`
	State   string `msgpack:"state"`
}

// ClusterInfoResponse is the result of a CLUSTER_INFO operation.
type ClusterInfoResponse struct {
	NodeCount uint64        `msgpack:"node_count"`
	Nodes     []ClusterNode `msgpack:"nodes"`
}

// ClusterInfo returns cluster topology information.
func (c *Client) ClusterInfo(ctx context.Context) (*ClusterInfoResponse, error) {
	payload, _ := msgpack.Marshal(map[string]interface{}{})
	resp, err := c.request(ctx, CmdClusterInfo, payload, nil)
	if err != nil {
		return nil, err
	}
	if err := checkResp(resp); err != nil {
		return nil, err
	}
	var raw ClusterInfoResponse
	if err := msgpack.Unmarshal(resp.Payload, &raw); err != nil {
		return nil, fmt.Errorf("cleis: decode error: %w", err)
	}
	return &raw, nil
}

// Subscribe issues a SUBSCRIBE command for a CQL query and returns the initial result set.
func (c *Client) Subscribe(ctx context.Context, cql string) (*QueryResponse, error) {
	payload, _ := msgpack.Marshal(map[string]interface{}{"cql": cql})
	resp, err := c.request(ctx, CmdSubscribe, payload, nil)
	if err != nil {
		return nil, err
	}
	if err := checkResp(resp); err != nil {
		return nil, err
	}
	var raw queryResponseRaw
	if err := msgpack.Unmarshal(resp.Payload, &raw); err != nil {
		return nil, fmt.Errorf("cleis: decode error: %w", err)
	}
	rows := make([]QueryRow, len(raw.Rows))
	for i, r := range raw.Rows {
		rows[i] = QueryRow{Key: r.Key, Value: r.Value}
	}
	return &QueryResponse{Rows: rows, TotalCount: raw.TotalCount}, nil
}

// ── Error types ──────────────────────────────────────────────────────

// ServerError represents a non-OK response from the server.
type ServerError struct {
	Code uint16
}

func (e *ServerError) Error() string {
	names := map[uint16]string{
		RespTxnConflict:   "TxnConflict",
		RespAlreadyExists: "AlreadyExists",
		RespAuthRequired:  "AuthRequired",
		RespAuthFailed:    "AuthFailed",
		RespPermDenied:    "PermissionDenied",
		RespBadRequest:    "BadRequest",
		RespSyntaxError:   "SyntaxError",
		RespServerBusy:    "ServerBusy",
		RespInternalError: "InternalError",
	}
	if name, ok := names[e.Code]; ok {
		return fmt.Sprintf("cleis: server error: %s", name)
	}
	return fmt.Sprintf("cleis: server error: 0x%04X", e.Code)
}

// ── Internal msgpack DTOs ────────────────────────────────────────────

type txnExecRequestPayload struct {
	Ops     []TxnExecOp `msgpack:"ops"`
	OnError *string     `msgpack:"on_error,omitempty"`
}

type getResponseRaw struct {
	Value     []byte `msgpack:"value"`
	VersionTs uint64 `msgpack:"version_ts"`
}

type deletedResponseRaw struct {
	Deleted bool `msgpack:"deleted"`
}

type existsResponseRaw struct {
	Exists bool `msgpack:"exists"`
}

type mgetItemRaw struct {
	Found     bool   `msgpack:"found"`
	Value     []byte `msgpack:"value"`
	VersionTs uint64 `msgpack:"version_ts"`
}

type mgetResponseRaw struct {
	Values []*mgetItemRaw `msgpack:"values"`
}

type queryRowRaw struct {
	Key   string `msgpack:"key"`
	Value []byte `msgpack:"value"`
}

type queryResponseRaw struct {
	Rows       []queryRowRaw `msgpack:"rows"`
	TotalCount uint64        `msgpack:"total_count"`
}

type txnBeginResponseRaw struct {
	TxnID uint64 `msgpack:"txn_id"`
}

type commitResponseRaw struct {
	CommitTs uint64 `msgpack:"commit_ts"`
}

type pingResponseRaw struct {
	Pong string `msgpack:"pong"`
}
