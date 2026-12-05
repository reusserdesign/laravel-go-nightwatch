// Package hashing holds the hashes and identifiers Nightwatch uses: the
// xxh128 hex digest PHP's hash('xxh128', ...) returns, the short token hash
// that pairs an application with its agent, and version 4 UUIDs.
package hashing

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"

	"github.com/zeebo/xxh3"
)

// XXH128 returns the lowercase hex XXH3 128-bit digest of value, exactly as
// PHP's hash('xxh128', $value) does: the high 64 bits, then the low.
func XXH128(value string) string {
	sum := xxh3.HashString128(value).Bytes()

	return hex.EncodeToString(sum[:])
}

// TokenHash returns the first seven characters of the token's xxh128 digest,
// which the application sends with every payload so the agent can tell that
// both use the same NIGHTWATCH_TOKEN.
func TokenHash(token string) string {
	return XXH128(token)[:7]
}

// UUID returns a random version 4 UUID, as Ramsey's Uuid::uuid4 does.
func UUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80

	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
