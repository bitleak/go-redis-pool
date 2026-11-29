package pool

import "testing"

func TestExtractHashPrefix(t *testing.T) {
	cases := map[string]string{
		"":                   "",
		"plain":              "plain",
		"{a}":                "a",
		"{hash}prefix":       "hash",
		"middle{hash}key":    "hash",
		"suffix{hash}{hash}": "hash",
		"{hash}{hash}":       "hash",
		"foo{{bar}":          "{bar",
		"foo}bar{baz}":       "baz",
		"{prefix":            "{prefix",
		"{}prefix":           "{}prefix",
		"suffix{}":           "suffix{}",
		"middle{}key":        "middle{}key",
	}
	for key, expected := range cases {
		got := extractHashPrefix(key)
		if got != expected {
			t.Errorf("Failed to extract the hash prefix for %q, expect %q but got %q", key, expected, got)
		}
	}
}
