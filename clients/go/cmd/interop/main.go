// Command interop exercises the Go reference client against a running XRaft
// node's frontend. It is the cross-language proof for xraft.md §44: a non-Rust
// client proposes KV commands and reads them back linearizably.
//
//	xraft-node --id=1 --frontend=127.0.0.1:9201 --data=./n1 --groups=1 --seconds=30
//	go run ./cmd/interop -addr=127.0.0.1:9201 -group=0
package main

import (
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"xraftgo"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:9201", "frontend address (single replica)")
	replicas := flag.String("replicas", "", "comma-separated id@addr for multi-replica routing")
	group := flag.Uint64("group", 0, "group id")
	flag.Parse()

	fail := func(stage string, err error) {
		fmt.Printf("FAIL %s: %v\n", stage, err)
		os.Exit(1)
	}

	var reps []xraftgo.Replica
	if *replicas != "" {
		for _, entry := range strings.Split(*replicas, ",") {
			id, a, ok := strings.Cut(entry, "@")
			if !ok {
				fail("replicas", fmt.Errorf("expected id@addr, got %q", entry))
			}
			n, err := strconv.ParseUint(id, 10, 64)
			if err != nil {
				fail("replicas", err)
			}
			reps = append(reps, xraftgo.Replica{ID: n, Addr: a})
		}
	} else {
		reps = []xraftgo.Replica{{ID: 1, Addr: *addr}}
	}
	first := reps[0].Addr

	// Raw connection: ping (no consensus).
	c, err := xraftgo.Dial(first, 5*time.Second)
	if err != nil {
		fail("dial", err)
	}
	if err := c.Ping(); err != nil {
		fail("ping", err)
	}
	_ = c.Close()
	fmt.Println("ok ping")

	cl, err := xraftgo.NewClient(reps, 5*time.Second)
	if err != nil {
		fail("client", err)
	}

	// Single put + linearizable read-back.
	if _, err := cl.Propose(*group, [][]byte{xraftgo.KvPut("go-key", "go-value")}); err != nil {
		fail("propose put", err)
	}
	r, err := cl.Read(*group, []byte("go-key"), false)
	if err != nil {
		fail("read go-key", err)
	}
	if !r.Present || string(r.Value) != "go-value" {
		fail("read go-key", fmt.Errorf("got present=%v value=%q", r.Present, r.Value))
	}
	fmt.Println("ok put/read go-key=go-value")

	// Batch put (one append, one replication round) + read each.
	batch := [][]byte{
		xraftgo.KvPut("go-b0", "v0"),
		xraftgo.KvPut("go-b1", "v1"),
		xraftgo.KvPut("go-b2", "v2"),
	}
	resp, err := cl.Propose(*group, batch)
	if err != nil {
		fail("propose batch", err)
	}
	if resp.LastIndex-resp.FirstIndex+1 != uint64(len(batch)) {
		fail("batch indexes", fmt.Errorf("first=%d last=%d", resp.FirstIndex, resp.LastIndex))
	}
	for i, want := range []string{"v0", "v1", "v2"} {
		key := fmt.Sprintf("go-b%d", i)
		r, err := cl.Read(*group, []byte(key), false)
		if err != nil {
			fail("read "+key, err)
		}
		if !r.Present || string(r.Value) != want {
			fail("read "+key, fmt.Errorf("got %q want %q", r.Value, want))
		}
	}
	fmt.Println("ok batch put/read (3 keys, one round)")

	// Delete + read-back absent.
	if _, err := cl.Propose(*group, [][]byte{xraftgo.KvDelete("go-b0")}); err != nil {
		fail("propose delete", err)
	}
	r, err = cl.Read(*group, []byte("go-b0"), false)
	if err != nil {
		fail("read deleted", err)
	}
	if r.Present {
		fail("read deleted", fmt.Errorf("still present: %q", r.Value))
	}
	fmt.Println("ok delete/read-absent go-b0")

	// Bounded-stale read of a surviving key.
	r, err = cl.Read(*group, []byte("go-b1"), true)
	if err != nil {
		fail("stale read", err)
	}
	if !r.Present || string(r.Value) != "v1" {
		fail("stale read", fmt.Errorf("got %q", r.Value))
	}
	fmt.Println("ok stale read go-b1=v1")

	// Exactly-once session (§46): a NON-idempotent Add with a session id, then a
	// retry of the SAME id. The counter must advance once (5, not 10); the retry
	// is answered Duplicate=true. This is the cross-language exactly-once proof.
	sid := xraftgo.CommandId{Client: 4242, Seq: 1}
	add := []xraftgo.SessionCommand{{ID: sid, Data: xraftgo.KvAdd("go-counter", 5)}}
	r1, err := cl.ProposeSession(*group, add)
	if err != nil {
		fail("session add", err)
	}
	if r1.Duplicate {
		fail("session add", fmt.Errorf("first attempt marked duplicate"))
	}
	r2, err := cl.ProposeSession(*group, add) // same (client, seq): a retry
	if err != nil {
		fail("session retry", err)
	}
	if !r2.Duplicate {
		fail("session retry", fmt.Errorf("retry not marked duplicate"))
	}
	r, err = cl.Read(*group, []byte("go-counter"), false)
	if err != nil {
		fail("read counter", err)
	}
	if !r.Present || string(r.Value) != "5" {
		fail("read counter", fmt.Errorf("counter = %q, want 5 (executed once)", r.Value))
	}
	fmt.Println("ok exactly-once session: Add executed once, retry duplicate")

	fmt.Println("PASS Go interoperability")
}
