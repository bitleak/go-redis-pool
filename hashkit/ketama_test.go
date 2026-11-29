package hashkit

import (
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"hash/crc32"
	"hash/fnv"
	"sort"
	"strconv"
	"sync"
	"testing"
)

func TestKetama(t *testing.T) {
	compatTest := []int64{8699, 10885, 9980, 10237, 9099, 10997, 10365, 10380, 9896, 9462}
	var servers []*Server
	for i := 1; i <= 10; i++ {
		server := &Server{Name: fmt.Sprintf("server%d", i), Weight: 1, Index: uint32(i - 1)}
		servers = append(servers, server)
	}
	k := NewKetama(servers, nil)
	m := make(map[uint32]int64)
	for i := 0; i < 100000; i++ {
		s := k.Dispatch("foo" + strconv.Itoa(i))
		m[s]++
	}

	for idx, count := range compatTest {
		if m[uint32(idx)] != count {
			t.Errorf("ketama test failed, server index %d expect %d got %d.", idx, count, m[uint32(idx)])
		}
	}
}

func TestKetamaSegfault(t *testing.T) {
	// perl -Mblib -MAlgorithm::ConsistentHash::Ketama -wE 'my $ketama = Algorithm::ConsistentHash::Ketama->new(); $ketama->add_bucket( "r01", 100 ); $ketama->add_bucket( "r02", 100 ); my $key = $ketama->hash( pack "H*", "37292b669dd8f7c952cf79ca0dc6c5d7" ); say $key'

	servers := []*Server{
		{Name: "r01", Weight: 100, Index: 0},
		{Name: "r02", Weight: 100, Index: 1},
	}
	k := NewKetama(servers, nil)

	tests := []struct {
		key  string
		name string
	}{
		{"161c6d14dae73a874ac0aa0017fb8340", "r01"},
		{"37292b669dd8f7c952cf79ca0dc6c5d7", "r01"},
	}

	for _, test := range tests {
		key, _ := hex.DecodeString(test.key)
		idx := k.Dispatch(string(key))
		if servers[idx].Name != test.name {
			t.Errorf("k.Dispatch(%v) expect %v, got %v", test.key, test.name, servers[idx].Name)
		}
	}
}

func TestKetamaEdgeCases(t *testing.T) {
	// Empty servers
	kEmpty := NewKetama(nil, nil)
	if got := kEmpty.Dispatch("any"); got != 0 {
		t.Fatalf("empty ring expected 0, got %d", got)
	}

	// Empty key
	kTwo := NewKetama([]*Server{
		{Name: "s0", Weight: 1, Index: 0},
		{Name: "s1", Weight: 1, Index: 1},
	}, nil)
	_ = kTwo.Dispatch("")

	// All zero weights should fall back to equal weights instead of empty ring
	kZero := NewKetama([]*Server{
		{Name: "s0", Weight: 0, Index: 0},
		{Name: "s1", Weight: 0, Index: 1},
	}, nil)
	counts := map[uint32]int{}
	for i := 0; i < 1000; i++ {
		counts[kZero.Dispatch(fmt.Sprintf("k%d", i))]++
	}
	if counts[0] == 0 || counts[1] == 0 {
		t.Fatalf("expected both servers to receive keys when all weights are 0, got %v", counts)
	}

	// Low-weight server must still get at least 1 hash batch (4 points)
	kSkew := NewKetama([]*Server{
		{Name: "heavy", Weight: 1000, Index: 0},
		{Name: "light", Weight: 1, Index: 1},
	}, nil)
	ring := *kSkew.ring.Load()
	lightPoints := 0
	for _, p := range ring {
		if p.server.Index == 1 {
			lightPoints++
		}
	}
	if lightPoints == 0 {
		t.Fatalf("expected positive points for low-weight server, got 0")
	}

	// h == 0 preserves Algorithm::ConsistentHash::Ketama compatibility (maps to len(ring)-1 without overflow)
	kHashZero := NewKetama([]*Server{
		{Name: "s0", Weight: 1, Index: 0},
		{Name: "s1", Weight: 1, Index: 1},
	}, func([]byte) uint32 { return 0 })
	r0 := *kHashZero.ring.Load()
	if got := searchRing(r0, 0); got != len(r0)-1 {
		t.Fatalf("searchRing(0) expected %d, got %d", len(r0)-1, got)
	}
	if got := kHashZero.Dispatch("any"); got != r0[len(r0)-1].server.Index {
		t.Fatalf("Dispatch with h=0 expected %d, got %d", r0[len(r0)-1].server.Index, got)
	}
}

func TestKetamaConcurrentRebuild(t *testing.T) {
	servers := []*Server{
		{Name: "s0", Weight: 1, Index: 0},
		{Name: "s1", Weight: 1, Index: 1},
		{Name: "s2", Weight: 1, Index: 2},
	}
	k := NewKetama(servers, nil)

	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				idx := k.Dispatch(fmt.Sprintf("key-%d-%d", id, i))
				if idx > 2 {
					t.Errorf("invalid server index %d", idx)
				}
			}
		}(g)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			k.Rebuild(servers)
		}
	}()
	wg.Wait()
}

func TestFnv1a64MatchesStdlib(t *testing.T) {
	inputs := []string{"", "a", "foo", "user:profile:123456789", "{hash}tag", string(make([]byte, 1024))}
	for _, in := range inputs {
		h := fnv.New64a()
		_, _ = h.Write([]byte(in))
		want := uint32(h.Sum64())
		got := Fnv1a64([]byte(in))
		if got != want {
			t.Fatalf("Fnv1a64(%q) = %d, want %d", in, got, want)
		}
	}
}

func TestKetamaCustomMutatingHashFnSafe(t *testing.T) {
	// Custom HashFn that mutates its input []byte must not segfault on read-only string literals.
	mutatingHash := func(key []byte) uint32 {
		if len(key) > 0 {
			key[0] ^= 0xFF
		}
		return crc32.ChecksumIEEE(key)
	}
	k := NewKetama([]*Server{
		{Name: "s0", Weight: 1, Index: 0},
		{Name: "s1", Weight: 1, Index: 1},
	}, mutatingHash)
	_ = k.Dispatch("read-only-string-literal")
}

func TestKetamaRingBackwardCompatibility(t *testing.T) {
	type legacyPoint struct {
		server *Server
		point  uint32
	}
	buildLegacy := func(servers []*Server) []legacyPoint {
		var totalWeight int64
		for _, s := range servers {
			totalWeight += s.Weight
		}
		ring := make([]legacyPoint, 0, len(servers)*KetamaPointsPerServer)
		for idx, s := range servers {
			pct := float64(s.Weight) / float64(totalWeight)
			hashNum := int(pct * float64(KetamaPointsPerServer/4) * float64(len(servers)))
			for hashIdx := 0; hashIdx < hashNum; hashIdx++ {
				h := md5.New()
				h.Write([]byte(fmt.Sprintf("%s-%d", s.Name, hashIdx)))
				d := h.Sum(nil)
				for a := 0; a < 4; a++ {
					pt := uint32(d[3+a*4])<<24 | uint32(d[2+a*4])<<16 | uint32(d[1+a*4])<<8 | uint32(d[a*4])
					ring = append(ring, legacyPoint{point: pt, server: servers[idx]})
				}
			}
		}
		sort.Slice(ring, func(i, j int) bool { return ring[i].point < ring[j].point })
		return ring
	}

	serverSets := [][]*Server{
		{
			{Name: "10.0.0.1:6379", Weight: 1, Index: 0},
			{Name: "10.0.0.2:6379", Weight: 1, Index: 1},
			{Name: "10.0.0.3:6379", Weight: 1, Index: 2},
			{Name: "10.0.0.4:6379", Weight: 1, Index: 3},
		},
		{
			{Name: "10.0.0.1:6379", Weight: 100, Index: 0},
			{Name: "10.0.0.2:6379", Weight: 200, Index: 1},
			{Name: "10.0.0.3:6379", Weight: 300, Index: 2},
		},
	}

	for setIdx, servers := range serverSets {
		wantRing := buildLegacy(servers)
		k := NewKetama(servers, nil)
		gotRing := *k.ring.Load()
		if len(gotRing) != len(wantRing) {
			t.Fatalf("set %d: ring len mismatch got=%d want=%d", setIdx, len(gotRing), len(wantRing))
		}
		for i := range wantRing {
			if gotRing[i].point != wantRing[i].point || gotRing[i].server.Index != wantRing[i].server.Index {
				t.Fatalf("set %d: ring[%d] mismatch got=(%d,%d) want=(%d,%d)",
					setIdx, i, gotRing[i].point, gotRing[i].server.Index, wantRing[i].point, wantRing[i].server.Index)
			}
		}
	}
}

func BenchmarkKetamaDispatch(b *testing.B) {
	servers := []*Server{
		{Name: "s1", Weight: 1, Index: 0},
		{Name: "s2", Weight: 1, Index: 1},
		{Name: "s3", Weight: 1, Index: 2},
		{Name: "s4", Weight: 1, Index: 3},
	}
	k := NewKetama(servers, nil)
	key := "user:profile:123456789"
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = k.Dispatch(key)
	}
}

func BenchmarkFnv1a64(b *testing.B) {
	key := []byte("user:profile:123456789")
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = Fnv1a64(key)
	}
}
