package xraftgo

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"net"
	"testing"
	"time"
)

func TestKvOpEncoding(t *testing.T) {
	// Put: tag 1, BE-length-prefixed key and value.
	got := KvPut("k", "v")
	want := []byte{1, 0, 0, 0, 1, 'k', 0, 0, 0, 1, 'v'}
	if !bytes.Equal(got, want) {
		t.Fatalf("KvPut = %v, want %v", got, want)
	}
	// Add: tag 3, key, big-endian i64 delta.
	got = KvAdd("n", 258)
	want = []byte{3, 0, 0, 0, 1, 'n', 0, 0, 0, 0, 0, 0, 1, 2}
	if !bytes.Equal(got, want) {
		t.Fatalf("KvAdd = %v, want %v", got, want)
	}
	// Delete: tag 2, key.
	got = KvDelete("k")
	want = []byte{2, 0, 0, 0, 1, 'k'}
	if !bytes.Equal(got, want) {
		t.Fatalf("KvDelete = %v, want %v", got, want)
	}
}

// expectedFrame builds the exact wire bytes for a tag+body, independently of
// appendFrame, to cross-check the layout.
func expectedFrame(tag byte, body []byte) []byte {
	length := uint32(2 + len(body))
	payload := append([]byte{ClientVersion, tag}, body...)
	var hdr [8]byte
	binary.LittleEndian.PutUint32(hdr[0:4], length)
	binary.LittleEndian.PutUint32(hdr[4:8], crc32.Checksum(payload, crcTable))
	return append(hdr[:], payload...)
}

func TestProposeWireBytes(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	conn := &Conn{conn: c1, rd: bufio.NewReader(c1), wr: bufio.NewWriter(c1), next: 1}

	batch := [][]byte{KvPut("k", "v")}
	id := conn.SendPropose(7, batch)
	if id != 1 {
		t.Fatalf("req_id = %d, want 1", id)
	}

	// Build the expected body: id, group, n, then length-prefixed command.
	var body []byte
	body = putU64(body, 1)
	body = putU64(body, 7)
	body = putU32(body, 1)
	body = putBytes(body, batch[0])
	want := expectedFrame(TagPropose, body)

	// net.Pipe is synchronous: read concurrently with the flush.
	gotCh := make(chan []byte, 1)
	go func() {
		got := make([]byte, len(want))
		_ = c2.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, _ = io.ReadFull(c2, got)
		gotCh <- got
	}()
	if err := conn.Flush(); err != nil {
		t.Fatal(err)
	}
	got := <-gotCh
	if !bytes.Equal(got, want) {
		t.Fatalf("propose frame = %v, want %v", got, want)
	}
}

func TestReadWireBytes(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	conn := &Conn{conn: c1, rd: bufio.NewReader(c1), wr: bufio.NewWriter(c1), next: 1}
	conn.SendRead(3, []byte("key"), true)
	var body []byte
	body = putU64(body, 1)
	body = putU64(body, 3)
	body = putBytes(body, []byte("key"))
	body = append(body, 1)
	want := expectedFrame(TagRead, body)
	gotCh := make(chan []byte, 1)
	go func() {
		got := make([]byte, len(want))
		_ = c2.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, _ = io.ReadFull(c2, got)
		gotCh <- got
	}()
	if err := conn.Flush(); err != nil {
		t.Fatal(err)
	}
	got := <-gotCh
	if !bytes.Equal(got, want) {
		t.Fatalf("read frame = %v, want %v", got, want)
	}
}

// serveOne reads a request frame from srv and writes the given response body.
func serveOne(t *testing.T, srv net.Conn, tag byte, body []byte) {
	t.Helper()
	_ = srv.SetDeadline(time.Now().Add(2 * time.Second))
	var hdr [8]byte
	if _, err := io.ReadFull(srv, hdr[:]); err != nil {
		t.Fatal(err)
	}
	length := binary.LittleEndian.Uint32(hdr[0:4])
	payload := make([]byte, length)
	if _, err := io.ReadFull(srv, payload); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.Write(expectedFrame(tag, body)); err != nil {
		t.Fatal(err)
	}
}

func TestProposeRoundTrip(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	conn := &Conn{conn: c1, rd: bufio.NewReader(c1), wr: bufio.NewWriter(c1), next: 1}
	go func() {
		var body []byte
		body = putU64(body, 1) // id
		body = putU64(body, 10)
		body = putU64(body, 12)
		body = putU64(body, 4)
		body = append(body, 0)
		serveOne(t, c2, TagCommitted, body)
	}()
	resp, err := conn.Propose(0, [][]byte{KvPut("k", "v")})
	if err != nil {
		t.Fatal(err)
	}
	if resp.FirstIndex != 10 || resp.LastIndex != 12 || resp.Term != 4 || resp.Duplicate {
		t.Fatalf("committed = %+v", resp)
	}
}

func TestReadValue(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	conn := &Conn{conn: c1, rd: bufio.NewReader(c1), wr: bufio.NewWriter(c1), next: 1}
	go func() {
		var body []byte
		body = putU64(body, 1)
		body = putU64(body, 9) // read index
		body = append(body, 1) // present
		body = putBytes(body, []byte("v"))
		serveOne(t, c2, TagValue, body)
	}()
	resp, err := conn.Read(0, []byte("k"), false)
	if err != nil {
		t.Fatal(err)
	}
	if !resp.Present || string(resp.Value) != "v" || resp.ReadIndex != 9 {
		t.Fatalf("value = %+v", resp)
	}
}

func TestFailedNotLeader(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	conn := &Conn{conn: c1, rd: bufio.NewReader(c1), wr: bufio.NewWriter(c1), next: 1}
	go func() {
		var body []byte
		body = putU64(body, 1)
		body = append(body, ErrNotLeader)
		body = putU64(body, 2) // hint
		body = putBytes(body, []byte("not leader"))
		serveOne(t, c2, TagFailed, body)
	}()
	_, err := conn.Propose(0, [][]byte{KvPut("k", "v")})
	if !IsNotLeader(err) {
		t.Fatalf("err = %v, want NotLeader", err)
	}
	var we *Error
	if !errors.As(err, &we) || we.Hint != 2 {
		t.Fatalf("hint = %v", err)
	}
}

func TestFrameCRCRejected(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	conn := &Conn{conn: c1, rd: bufio.NewReader(c1), wr: bufio.NewWriter(c1), next: 1}
	go func() {
		frame := expectedFrame(TagPong, putU64(nil, 1))
		frame[4] ^= 0xFF // corrupt CRC
		_ = c2.SetDeadline(time.Now().Add(2 * time.Second))
		_, _ = c2.Write(frame)
	}()
	if _, err := conn.Recv(); err == nil {
		t.Fatal("expected CRC error")
	}
}

func TestProposeSessionWireBytes(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	conn := &Conn{conn: c1, rd: bufio.NewReader(c1), wr: bufio.NewWriter(c1), next: 1}
	cmds := []SessionCommand{
		{ID: CommandId{Client: 7, Seq: 1}, Data: KvPut("k", "v")},
		{ID: CommandId{Client: 7, Seq: 2}, Data: KvAdd("n", 1)},
	}
	id := conn.SendProposeSession(5, cmds)
	if id != 1 {
		t.Fatalf("req_id = %d, want 1", id)
	}
	var body []byte
	body = putU64(body, 1)
	body = putU64(body, 5)
	body = putU32(body, 2)
	for _, cmd := range cmds {
		body = putU64(body, cmd.ID.Client)
		body = putU64(body, cmd.ID.Seq)
		body = putBytes(body, cmd.Data)
	}
	want := expectedFrame(TagProposeSession, body)
	gotCh := make(chan []byte, 1)
	go func() {
		got := make([]byte, len(want))
		_ = c2.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, _ = io.ReadFull(c2, got)
		gotCh <- got
	}()
	if err := conn.Flush(); err != nil {
		t.Fatal(err)
	}
	got := <-gotCh
	if !bytes.Equal(got, want) {
		t.Fatalf("session frame = %v, want %v", got, want)
	}
}

func TestProposeSessionDuplicate(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	conn := &Conn{conn: c1, rd: bufio.NewReader(c1), wr: bufio.NewWriter(c1), next: 1}
	go func() {
		var body []byte
		body = putU64(body, 1)
		body = putU64(body, 10)
		body = putU64(body, 10)
		body = putU64(body, 4)
		body = append(body, 1) // duplicate
		serveOne(t, c2, TagCommitted, body)
	}()
	resp, err := conn.ProposeSession(0, []SessionCommand{
		{ID: CommandId{Client: 7, Seq: 1}, Data: KvAdd("n", 1)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !resp.Duplicate || resp.FirstIndex != 10 {
		t.Fatalf("committed = %+v", resp)
	}
}
