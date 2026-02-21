package domain

import "github.com/oklog/ulid/v2"

// NewID generates a new ULID. Thread-safe via DefaultEntropy.
func NewID() ulid.ULID {
	return ulid.Make()
}

// ParseID parses a ULID string, returning an error on invalid input.
func ParseID(s string) (ulid.ULID, error) {
	return ulid.Parse(s)
}

// MustParseID parses a ULID string, panicking on invalid input.
// Use only for trusted input (e.g., constants, test fixtures).
func MustParseID(s string) ulid.ULID {
	return ulid.MustParse(s)
}
