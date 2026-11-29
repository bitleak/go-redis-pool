package hashkit

const (
	fnvOffset64 = 14695981039346656037
	fnvPrime64  = 1099511628211
)

func Fnv1a64(key []byte) uint32 {
	var h uint64 = fnvOffset64
	for _, b := range key {
		h ^= uint64(b)
		h *= fnvPrime64
	}
	return uint32(h)
}
