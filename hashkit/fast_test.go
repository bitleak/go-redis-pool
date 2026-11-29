package hashkit

import (
	"crypto/md5"
	"encoding/binary"
	"hash/crc32"
	"math/rand/v2"
	"testing"
)

// The zero-allocation string hashers must return exactly what the original []byte functions
// return, otherwise keys would silently move to other shards.
func TestFastStringHashMatchesOriginal(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	keys := []string{"", "a", "foo", "{tag}rest", "user:profile:123456789", string(make([]byte, 4096))}
	for i := 0; i < 5000; i++ {
		b := make([]byte, r.IntN(300))
		for j := range b {
			b[j] = byte(r.IntN(256))
		}
		keys = append(keys, string(b))
	}

	for name, fn := range map[string]func([]byte) uint32{
		"crc32":   crc32.ChecksumIEEE,
		"fnv1a64": Fnv1a64,
		"xxh3":    Xxh3,
	} {
		fast := FastStringHash(fn)
		if fast == nil {
			t.Fatalf("%s: expected a fast string hasher", name)
		}
		for _, k := range keys {
			if got, want := fast(k), fn([]byte(k)); got != want {
				t.Fatalf("%s(%q): fast=%d original=%d", name, k, got, want)
			}
		}
	}

	if FastStringHash(nil) != nil {
		t.Fatal("nil hash function must not get a fast path")
	}
	wrapped := func(b []byte) uint32 { return crc32.ChecksumIEEE(b) }
	if FastStringHash(wrapped) != nil {
		t.Fatal("a custom (wrapping) hash function must not get the unsafe fast path")
	}

	// The default Ketama hash (MD5) fast path must match the []byte implementation.
	servers := []*Server{{Name: "s0", Weight: 1, Index: 0}, {Name: "s1", Weight: 1, Index: 1}, {Name: "s2", Weight: 1, Index: 2}}
	def := NewKetama(servers, nil)
	md5Fn := func(b []byte) uint32 {
		d := md5.Sum(b)
		return binary.LittleEndian.Uint32(d[:4])
	}
	custom := NewKetama(servers, md5Fn) // custom function: goes through the []byte copy path
	for _, k := range keys {
		if got, want := def.Dispatch(k), custom.Dispatch(k); got != want {
			t.Fatalf("Ketama MD5 Dispatch(%q): fast=%d original=%d", k, got, want)
		}
	}
}
