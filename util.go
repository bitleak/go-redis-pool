package pool

import "strings"

func extractHashPrefix(key string) string {
	start := strings.IndexByte(key, '{')
	if start >= 0 {
		end := strings.IndexByte(key[start+1:], '}')
		if end > 0 {
			return key[start+1 : start+1+end]
		}
	}
	return key
}
