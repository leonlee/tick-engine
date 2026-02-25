package wsconn

import (
	"crypto/subtle"
)

// TokenValidator validates authentication tokens presented during WebSocket
// upgrade. Implementations return the executor ID associated with the token
// (if any) and whether the token is valid.
type TokenValidator interface {
	ValidateToken(token string) (executorID string, ok bool)
}

// StaticTokenValidator validates tokens against a single pre-shared secret.
// It uses constant-time comparison to prevent timing attacks. The executor
// declares its identity in the Register message, not in the token, so
// ValidateToken returns an empty executor ID on success.
type StaticTokenValidator struct {
	token string
}

// NewStaticTokenValidator creates a new StaticTokenValidator with the given
// pre-shared token. If token is empty, all validation attempts will fail.
func NewStaticTokenValidator(token string) *StaticTokenValidator {
	return &StaticTokenValidator{token: token}
}

// ValidateToken returns ("", true) if the provided token matches the
// pre-shared token using constant-time comparison. Returns ("", false)
// for any mismatch or empty input.
func (v *StaticTokenValidator) ValidateToken(token string) (string, bool) {
	if token == "" || v.token == "" {
		return "", false
	}
	ok := subtle.ConstantTimeCompare([]byte(token), []byte(v.token)) == 1
	return "", ok
}
