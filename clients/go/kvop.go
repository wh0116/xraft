package xraftgo

import "encoding/binary"

// KvOp encodes commands for the reference KV state machine (xraft-kv). Note the
// byte order differs from the frontend frame: KV strings and the Add delta are
// BIG-endian, while the frame scalars are little-endian.
//
// Wire layout: a tag byte, then fields.
//   Put:    1, str key, str value
//   Delete: 2, str key
//   Add:    3, str key, i64 delta (big-endian)
// where str = u32 big-endian length + UTF-8 bytes.

func putStrBE(b []byte, s string) []byte {
	b = binary.BigEndian.AppendUint32(b, uint32(len(s)))
	return append(b, s...)
}

// KvPut encodes a Put command (idempotent by value).
func KvPut(key, value string) []byte {
	b := []byte{1}
	b = putStrBE(b, key)
	b = putStrBE(b, value)
	return b
}

// KvDelete encodes a Delete command.
func KvDelete(key string) []byte {
	b := []byte{2}
	b = putStrBE(b, key)
	return b
}

// KvAdd encodes an Add command (not idempotent: applying twice is visible).
func KvAdd(key string, delta int64) []byte {
	b := []byte{3}
	b = putStrBE(b, key)
	b = binary.BigEndian.AppendUint64(b, uint64(delta))
	return b
}
