// Package xraftgo is a zero-dependency reference client for the XRaft frontend
// data plane (see xraft.md §44). It speaks the same framed binary protocol as
// the Rust client: one TCP connection carries many requests in flight, each
// tagged with a req_id, and responses may arrive in any order.
//
// Only the Go standard library is used. The frame checksum is CRC-32C
// (Castagnoli), which hash/crc32 provides natively.
//
// The data plane proposes opaque command bytes. Plain Propose is at-least-once:
// a retry after an ambiguous failure may re-execute a command, so use idempotent
// commands (e.g. KV Put) when retrying. For exactly-once, use ProposeSession:
// each command carries a (Client, Seq) session id and a retry of the same id is
// answered Duplicate=true without executing twice (xraft.md §46).
package xraftgo

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"sync"
	"time"
)

// ClientVersion is the framing version byte (frontend CLIENT_VERSION).
const ClientVersion byte = 1

// Request/response tags (frontend tag space, distinct from the peer wire).
const (
	TagPing      byte = 1
	TagPong      byte = 2
	TagPropose   byte = 3
	TagCommitted byte = 4
	TagRead      byte = 5
	TagValue     byte = 6
	TagFailed    byte = 7
	// TagProposeSession carries per-command session ids for exactly-once (§46).
	TagProposeSession byte = 10
)

// Wire error codes (frontend error_code). A Failed response rebuilds the same
// error an in-process caller would see, leader hint included.
const (
	ErrNotLeader        byte = 1
	ErrNotStarted       byte = 2
	ErrProposalDropped  byte = 3
	ErrOverloaded       byte = 4
	ErrStorage          byte = 5
	ErrOutOfRange       byte = 6
	ErrInvalidConfig    byte = 7
	ErrStateMachine     byte = 8
	ErrProtocol         byte = 9
	ErrConfChangePend   byte = 10
	ErrChecksumMismatch byte = 11
	ErrInvariant        byte = 12
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Error is a wire error returned by a node. Code is one of the Err* constants;
// Hint carries the leader id for NotLeader (0 = unknown) or the index for
// OutOfRange.
type Error struct {
	Code byte
	Hint uint64
	Msg  string
}

func (e *Error) Error() string {
	return fmt.Sprintf("xraft: code=%d hint=%d: %s", e.Code, e.Hint, e.Msg)
}

// IsNotLeader reports whether err is a NotLeader redirect (with a hint).
func IsNotLeader(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Code == ErrNotLeader
}

// Response is one decoded answer. Exactly one of the payload fields is set,
// according to Tag.
type Response struct {
	Tag byte
	ID  uint64

	// Committed
	FirstIndex uint64
	LastIndex  uint64
	Term       uint64
	Duplicate  bool

	// Value
	ReadIndex uint64
	Present   bool
	Value     []byte

	// Failed
	Err *Error
}

// ---------------------------------------------------------------------------
// Framing
// ---------------------------------------------------------------------------

// appendFrame appends [len][crc][version][tag][body] to out. len = 2+len(body);
// crc32c covers version+tag+body. All integers are little-endian.
func appendFrame(out []byte, tag byte, body []byte) []byte {
	length := uint32(2 + len(body))
	start := len(out)
	var hdr [8]byte
	binary.LittleEndian.PutUint32(hdr[0:4], length)
	out = append(out, hdr[:]...)
	out = append(out, ClientVersion, tag)
	out = append(out, body...)
	crc := crc32.Checksum(out[start+8:], crcTable)
	binary.LittleEndian.PutUint32(out[start+4:start+8], crc)
	return out
}

// putU32/putU64/putBytes append little-endian scalars and length-prefixed bytes.
func putU32(b []byte, v uint32) []byte { return binary.LittleEndian.AppendUint32(b, v) }
func putU64(b []byte, v uint64) []byte { return binary.LittleEndian.AppendUint64(b, v) }
func putBytes(b []byte, v []byte) []byte {
	b = putU32(b, uint32(len(v)))
	return append(b, v...)
}

// bodyReader is a bounds-checked cursor over a frame body.
type bodyReader struct {
	b   []byte
	at  int
	err error
}

func (r *bodyReader) take(n int) []byte {
	if r.err != nil {
		return nil
	}
	if r.at+n > len(r.b) {
		r.err = errors.New("xraft: truncated frame body")
		return nil
	}
	s := r.b[r.at : r.at+n]
	r.at += n
	return s
}
func (r *bodyReader) u8() byte {
	s := r.take(1)
	if r.err != nil {
		return 0
	}
	return s[0]
}
func (r *bodyReader) u32() uint32 {
	s := r.take(4)
	if r.err != nil {
		return 0
	}
	return binary.LittleEndian.Uint32(s)
}
func (r *bodyReader) u64() uint64 {
	s := r.take(8)
	if r.err != nil {
		return 0
	}
	return binary.LittleEndian.Uint64(s)
}
func (r *bodyReader) bytes() []byte {
	n := r.u32()
	s := r.take(int(n))
	if r.err != nil {
		return nil
	}
	out := make([]byte, len(s))
	copy(out, s)
	return out
}
func (r *bodyReader) done() error {
	if r.err != nil {
		return r.err
	}
	if r.at != len(r.b) {
		return errors.New("xraft: trailing bytes in frame body")
	}
	return nil
}

// ---------------------------------------------------------------------------
// Conn: one connection, many requests in flight
// ---------------------------------------------------------------------------

// Conn is a single frontend connection. Send* stage a request and return its
// req_id; Flush pushes them; Recv reads one response (flushing first). A
// round-trip caller can use the Ping/Propose/Read helpers; a pipelining caller
// stages a window then flushes once and drains Recv.
//
// Conn is not safe for concurrent use; guard it or use one Conn per goroutine.
type Conn struct {
	conn net.Conn
	rd   *bufio.Reader
	wr   *bufio.Writer
	next uint64
	out  []byte
}

// Dial connects to a frontend address with a connect/IO timeout.
func Dial(addr string, timeout time.Duration) (*Conn, error) {
	c, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return nil, err
	}
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	_ = c.SetDeadline(time.Now().Add(timeout))
	return &Conn{
		conn: c,
		rd:   bufio.NewReaderSize(c, 64<<10),
		wr:   bufio.NewWriterSize(c, 64<<10),
		next: 1,
	}, nil
}

// SetDeadline sets the read/write deadline for subsequent operations.
func (c *Conn) SetDeadline(t time.Time) error { return c.conn.SetDeadline(t) }

// Close closes the connection.
func (c *Conn) Close() error { return c.conn.Close() }

func (c *Conn) id() uint64 {
	id := c.next
	c.next++
	return id
}

// SendPing stages a round-trip probe (no consensus involved).
func (c *Conn) SendPing() uint64 {
	id := c.id()
	var b []byte
	b = putU64(b, id)
	c.out = appendFrame(c.out, TagPing, b)
	return id
}

// SendPropose stages one command or a batch (one append, one replication round).
func (c *Conn) SendPropose(group uint64, batch [][]byte) uint64 {
	id := c.id()
	var b []byte
	b = putU64(b, id)
	b = putU64(b, group)
	b = putU32(b, uint32(len(batch)))
	for _, v := range batch {
		b = putBytes(b, v)
	}
	c.out = appendFrame(c.out, TagPropose, b)
	return id
}

// CommandId identifies a command within a client session (§46). Use a fresh
// Client after a client restart and a monotonic Seq within it; a retry reusing
// the same (Client, Seq) executes once and is answered Duplicate=true.
type CommandId struct {
	Client uint64
	Seq    uint64
}

// SessionCommand is a command carrying a session id for exactly-once propose.
type SessionCommand struct {
	ID   CommandId
	Data []byte
}

// SendProposeSession stages an exactly-once batch: each command carries its own
// (Client, Seq). One append, one replication round; a retry of the same ids is
// deduplicated at the leader's apply layer.
func (c *Conn) SendProposeSession(group uint64, cmds []SessionCommand) uint64 {
	id := c.id()
	var b []byte
	b = putU64(b, id)
	b = putU64(b, group)
	b = putU32(b, uint32(len(cmds)))
	for _, cmd := range cmds {
		b = putU64(b, cmd.ID.Client)
		b = putU64(b, cmd.ID.Seq)
		b = putBytes(b, cmd.Data)
	}
	c.out = appendFrame(c.out, TagProposeSession, b)
	return id
}

// SendRead stages a linearizable read (stale=true for bounded-stale).
func (c *Conn) SendRead(group uint64, key []byte, stale bool) uint64 {
	id := c.id()
	var b []byte
	b = putU64(b, id)
	b = putU64(b, group)
	b = putBytes(b, key)
	if stale {
		b = append(b, 1)
	} else {
		b = append(b, 0)
	}
	c.out = appendFrame(c.out, TagRead, b)
	return id
}

// Flush pushes every staged request.
func (c *Conn) Flush() error {
	if len(c.out) > 0 {
		if _, err := c.wr.Write(c.out); err != nil {
			return err
		}
		c.out = c.out[:0]
	}
	return c.wr.Flush()
}

// Recv flushes then reads one response. Responses carry the req_id and may
// arrive out of order; the caller matches them.
func (c *Conn) Recv() (*Response, error) {
	if err := c.Flush(); err != nil {
		return nil, err
	}
	tag, body, err := c.readFrame()
	if err != nil {
		return nil, err
	}
	return decodeResponse(tag, body)
}

// readFrame reads one complete frame, validating length, version and CRC.
func (c *Conn) readFrame() (byte, []byte, error) {
	var hdr [8]byte
	if _, err := io.ReadFull(c.rd, hdr[:]); err != nil {
		return 0, nil, err
	}
	length := binary.LittleEndian.Uint32(hdr[0:4])
	wantCRC := binary.LittleEndian.Uint32(hdr[4:8])
	if length < 2 || length > 64<<20 {
		return 0, nil, fmt.Errorf("xraft: frame length %d", length)
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(c.rd, payload); err != nil {
		return 0, nil, err
	}
	if payload[0] != ClientVersion {
		return 0, nil, fmt.Errorf("xraft: version %d", payload[0])
	}
	if crc32.Checksum(payload, crcTable) != wantCRC {
		return 0, nil, errors.New("xraft: frame crc mismatch")
	}
	return payload[1], payload[2:], nil
}

func decodeResponse(tag byte, body []byte) (*Response, error) {
	r := &bodyReader{b: body}
	resp := &Response{Tag: tag}
	switch tag {
	case TagPong:
		resp.ID = r.u64()
	case TagCommitted:
		resp.ID = r.u64()
		resp.FirstIndex = r.u64()
		resp.LastIndex = r.u64()
		resp.Term = r.u64()
		resp.Duplicate = r.u8() != 0
	case TagValue:
		resp.ID = r.u64()
		resp.ReadIndex = r.u64()
		resp.Present = r.u8() != 0
		if resp.Present {
			resp.Value = r.bytes()
		}
	case TagFailed:
		resp.ID = r.u64()
		code := r.u8()
		hint := r.u64()
		msg := string(r.bytes())
		resp.Err = &Error{Code: code, Hint: hint, Msg: msg}
	default:
		return nil, fmt.Errorf("xraft: response tag %d", tag)
	}
	if err := r.done(); err != nil {
		return nil, err
	}
	return resp, nil
}

// Ping is a round-trip probe.
func (c *Conn) Ping() error {
	id := c.SendPing()
	resp, err := c.Recv()
	if err != nil {
		return err
	}
	if resp.Err != nil {
		return resp.Err
	}
	if resp.Tag != TagPong || resp.ID != id {
		return errors.New("xraft: unexpected ping answer")
	}
	return nil
}

// Propose is a round-trip write of one batch, returning the commit result.
func (c *Conn) Propose(group uint64, batch [][]byte) (*Response, error) {
	id := c.SendPropose(group, batch)
	resp, err := c.Recv()
	if err != nil {
		return nil, err
	}
	if resp.Err != nil {
		return resp, resp.Err
	}
	if resp.Tag != TagCommitted || resp.ID != id {
		return nil, errors.New("xraft: unexpected propose answer")
	}
	return resp, nil
}

// ProposeSession is a round-trip exactly-once write. A retry of the same session
// ids returns Duplicate=true without re-executing.
func (c *Conn) ProposeSession(group uint64, cmds []SessionCommand) (*Response, error) {
	id := c.SendProposeSession(group, cmds)
	resp, err := c.Recv()
	if err != nil {
		return nil, err
	}
	if resp.Err != nil {
		return resp, resp.Err
	}
	if resp.Tag != TagCommitted || resp.ID != id {
		return nil, errors.New("xraft: unexpected propose answer")
	}
	return resp, nil
}

// Read is a round-trip read, returning the value response.
func (c *Conn) Read(group uint64, key []byte, stale bool) (*Response, error) {
	id := c.SendRead(group, key, stale)
	resp, err := c.Recv()
	if err != nil {
		return nil, err
	}
	if resp.Err != nil {
		return resp, resp.Err
	}
	if resp.Tag != TagValue || resp.ID != id {
		return nil, errors.New("xraft: unexpected read answer")
	}
	return resp, nil
}

// ---------------------------------------------------------------------------
// Client: routing and retry across replicas
// ---------------------------------------------------------------------------

// Replica is one frontend endpoint the client can route to.
type Replica struct {
	ID   uint64
	Addr string
}

// Client routes to the leader and retries with backoff, mirroring the Rust
// client's discipline. It dials a replica lazily and redials on failure.
type Client struct {
	replicas []Replica
	leader   int
	timeout  time.Duration
	backoff  time.Duration
	cap      time.Duration
	mu       sync.Mutex
	conns    map[int]*Conn
}

// NewClient builds a client over the given replicas.
func NewClient(replicas []Replica, timeout time.Duration) (*Client, error) {
	if len(replicas) == 0 {
		return nil, errors.New("xraft: a client needs at least one replica")
	}
	return &Client{
		replicas: replicas,
		timeout:  timeout,
		backoff:  2 * time.Millisecond,
		cap:      500 * time.Millisecond,
		conns:    make(map[int]*Conn),
	}, nil
}

func (cl *Client) conn(i int) (*Conn, error) {
	if c, ok := cl.conns[i]; ok {
		return c, nil
	}
	c, err := Dial(cl.replicas[i].Addr, cl.timeout)
	if err != nil {
		return nil, err
	}
	cl.conns[i] = c
	return c, nil
}

func (cl *Client) drop(i int) {
	if c, ok := cl.conns[i]; ok {
		_ = c.Close()
		delete(cl.conns, i)
	}
}

// route picks the next replica: the hinted leader if hosted, else a running
// one, else the next in order.
func (cl *Client) route(hint uint64) {
	n := len(cl.replicas)
	if hint != 0 {
		for i, r := range cl.replicas {
			if r.ID == hint {
				cl.leader = i
				return
			}
		}
	}
	cl.leader = (cl.leader + 1) % n
}

// Propose writes a batch, retrying until committed or the deadline.
func (cl *Client) Propose(group uint64, batch [][]byte) (*Response, error) {
	return cl.retry(func(c *Conn) (*Response, error) { return c.Propose(group, batch) })
}

// ProposeSession writes an exactly-once batch, retrying with the SAME session
// ids until committed or the deadline. A retry that reaches the leader after an
// ambiguous failure is deduplicated (Duplicate=true), so the command executes
// once even across reconnects.
func (cl *Client) ProposeSession(group uint64, cmds []SessionCommand) (*Response, error) {
	return cl.retry(func(c *Conn) (*Response, error) { return c.ProposeSession(group, cmds) })
}

// Read reads a key, retrying until served or the deadline.
func (cl *Client) Read(group uint64, key []byte, stale bool) (*Response, error) {
	return cl.retry(func(c *Conn) (*Response, error) { return c.Read(group, key, stale) })
}

func (cl *Client) retry(attempt func(*Conn) (*Response, error)) (*Response, error) {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	deadline := time.Now().Add(cl.timeout)
	wait := cl.backoff
	var lastErr error
	for time.Now().Before(deadline) {
		i := cl.leader
		c, err := cl.conn(i)
		if err != nil {
			cl.drop(i)
			cl.route(0)
			lastErr = err
			time.Sleep(wait)
			wait = nextBackoff(wait, cl.cap)
			continue
		}
		_ = c.SetDeadline(time.Now().Add(cl.timeout))
		resp, err := attempt(c)
		if err == nil {
			return resp, nil
		}
		lastErr = err
		var we *Error
		if errors.As(err, &we) {
			switch we.Code {
			case ErrNotLeader:
				cl.route(we.Hint)
			case ErrNotStarted:
				cl.drop(i)
				cl.route(0)
			case ErrOverloaded:
				// stay with the leader, back off
			default:
				return resp, err
			}
		} else {
			cl.drop(i)
			cl.route(0)
		}
		left := time.Until(deadline)
		if left <= 0 {
			break
		}
		if wait > left {
			wait = left
		}
		time.Sleep(wait)
		wait = nextBackoff(wait, cl.cap)
	}
	if lastErr == nil {
		lastErr = errors.New("xraft: deadline exceeded")
	}
	return nil, lastErr
}

func nextBackoff(wait, cap time.Duration) time.Duration {
	next := wait * 2
	if next > cap {
		next = cap
	}
	return next
}
