// Package fingerprint derives the request fingerprint that binds an
// idempotency key to the request it was first used with.
package fingerprint

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
)

// version is mixed into every fingerprint so the format can change later
// without old and new fingerprints ever comparing equal by accident.
const version = "pgidem/fp/v1"

// Sum returns HMAC-SHA256(secret, version || len(scope) || scope || request).
//
// The scope is length-prefixed so that ("ab", "c") and ("a", "bc") never
// produce the same input. An empty secret is valid but makes fingerprints
// guessable by anyone who can read the table.
func Sum(secret []byte, scope string, request []byte) []byte {
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(version))
	var n [8]byte
	binary.BigEndian.PutUint64(n[:], uint64(len(scope)))
	mac.Write(n[:])
	mac.Write([]byte(scope))
	mac.Write(request)
	return mac.Sum(nil)
}

// Equal compares two fingerprints in constant time.
func Equal(a, b []byte) bool {
	return hmac.Equal(a, b)
}
