package hashing

import (
	"regexp"
	"testing"
)

// The digests are PHP's: php -r 'echo hash("xxh128", "...");'
func TestXXH128MatchesPHP(t *testing.T) {
	for value, want := range map[string]string{
		"":    "99aa06d3014798d86001c324468d497f",
		"abc": "06b05ab6733a618578af5f94892f3950",
	} {
		if got := XXH128(value); got != want {
			t.Errorf("XXH128(%q) = %s, want %s", value, got, want)
		}
	}
}

func TestTokenHashIsSevenCharacters(t *testing.T) {
	if got := TokenHash(""); got != "99aa06d" {
		t.Fatalf("TokenHash(\"\") = %s", got)
	}
}

func TestUUIDIsVersion4(t *testing.T) {
	pattern := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	if a, b := UUID(), UUID(); !pattern.MatchString(a) || a == b {
		t.Fatalf("UUID() = %s, %s", a, b)
	}
}
