package hashkit

import (
	"crypto/md5"
	"encoding/binary"
	"hash/crc32"
	"reflect"
	"sort"
	"strconv"
	"sync/atomic"
	"unsafe"

	"github.com/zeebo/xxh3"
)

const KetamaPointsPerServer = 160

type continuumPoint struct {
	server *Server
	point  uint32
}

type Continuum struct {
	ring         atomic.Pointer[continuumPoints]
	hashFn       func(key []byte) uint32
	hashStringFn func(key string) uint32
}

type continuumPoints []continuumPoint

func (c continuumPoints) Less(i, j int) bool {
	if c[i].point != c[j].point {
		return c[i].point < c[j].point
	}
	return c[i].server.Index < c[j].server.Index
}
func (c continuumPoints) Len() int      { return len(c) }
func (c continuumPoints) Swap(i, j int) { c[i], c[j] = c[j], c[i] }

// FastStringHash returns a zero-allocation string hasher for known pure hash functions,
// or nil for arbitrary user-provided functions (which must receive a safe []byte copy).
func FastStringHash(hashFn func([]byte) uint32) func(string) uint32 {
	if hashFn == nil {
		return nil
	}
	ptr := reflect.ValueOf(hashFn).Pointer()
	switch ptr {
	case reflect.ValueOf(crc32.ChecksumIEEE).Pointer():
		return func(key string) uint32 {
			return crc32.ChecksumIEEE(unsafe.Slice(unsafe.StringData(key), len(key)))
		}
	case reflect.ValueOf(Fnv1a64).Pointer():
		return func(key string) uint32 {
			var h uint64 = fnvOffset64
			for i := 0; i < len(key); i++ {
				h ^= uint64(key[i])
				h *= fnvPrime64
			}
			return uint32(h)
		}
	case reflect.ValueOf(Xxh3).Pointer():
		return func(key string) uint32 {
			return uint32(xxh3.HashString(key))
		}
	default:
		return nil
	}
}

func NewKetama(servers []*Server, hashFn func(key []byte) uint32) *Continuum {
	ketama := &Continuum{
		hashFn: hashFn,
	}
	if ketama.hashFn == nil {
		ketama.hashFn = func(key []byte) uint32 {
			digest := md5.Sum(key)
			return binary.LittleEndian.Uint32(digest[:4])
		}
		ketama.hashStringFn = func(key string) uint32 {
			digest := md5.Sum(unsafe.Slice(unsafe.StringData(key), len(key)))
			return binary.LittleEndian.Uint32(digest[:4])
		}
	} else {
		ketama.hashStringFn = FastStringHash(hashFn)
	}
	ring := ketama.build(servers)
	ketama.ring.Store(&ring)
	return ketama
}

func (c *Continuum) Dispatch(key string) uint32 {
	ringPtr := c.ring.Load()
	if ringPtr == nil || len(*ringPtr) == 0 {
		return 0
	}
	ring := *ringPtr
	var h uint32
	if c.hashStringFn != nil {
		h = c.hashStringFn(key)
	} else {
		h = c.hashFn([]byte(key))
	}
	return ring[searchRing(ring, h)].server.Index
}

func (c *Continuum) Rebuild(servers []*Server) {
	ring := c.build(servers)
	c.ring.Store(&ring)
}

func (c *Continuum) build(servers []*Server) continuumPoints {
	numServers := len(servers)
	if numServers == 0 {
		return nil
	}

	var totalWeight int64
	for _, server := range servers {
		if server != nil && server.Weight > 0 {
			totalWeight += server.Weight
		}
	}

	useDefaultWeight := totalWeight == 0
	if useDefaultWeight {
		for _, server := range servers {
			if server != nil {
				totalWeight++
			}
		}
	}
	if totalWeight == 0 {
		return nil
	}

	ring := make(continuumPoints, 0, numServers*KetamaPointsPerServer)
	const pointPerHash = 4
	var nameBuf []byte

	for idx, server := range servers {
		if server == nil {
			continue
		}
		weight := server.Weight
		if useDefaultWeight {
			weight = 1
		} else if weight <= 0 {
			continue
		}

		pct := float64(weight) / float64(totalWeight)
		hashNum := int(pct * float64(KetamaPointsPerServer/pointPerHash) * float64(numServers))
		if hashNum < 1 {
			hashNum = 1
		}

		for hashIdx := 0; hashIdx < hashNum; hashIdx++ {
			nameBuf = append(nameBuf[:0], server.Name...)
			nameBuf = append(nameBuf, '-')
			nameBuf = strconv.AppendInt(nameBuf, int64(hashIdx), 10)
			digest := md5.Sum(nameBuf)
			for alignment := 0; alignment < pointPerHash; alignment++ {
				off := alignment * 4
				point := continuumPoint{
					point:  binary.LittleEndian.Uint32(digest[off : off+4]),
					server: servers[idx],
				}
				ring = append(ring, point)
			}
		}
	}
	sort.Sort(ring)
	return ring
}

func searchRing(ring continuumPoints, h uint32) int {
	// Maintain compatibility with Algorithm::ConsistentHash::Ketama for h == 0.
	if h == 0 {
		return len(ring) - 1
	}
	idx := sort.Search(len(ring), func(i int) bool {
		return ring[i].point >= h
	})
	if idx == len(ring) {
		return 0
	}
	return idx
}
