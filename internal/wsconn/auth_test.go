package wsconn

import "testing"

func TestStaticTokenValidatorValid(t *testing.T) {
	v := NewStaticTokenValidator("secret-token-123")
	_, ok := v.ValidateToken("secret-token-123")
	if !ok {
		t.Error("expected valid token to pass")
	}
}

func TestStaticTokenValidatorInvalid(t *testing.T) {
	v := NewStaticTokenValidator("secret-token-123")
	_, ok := v.ValidateToken("wrong-token")
	if ok {
		t.Error("expected invalid token to fail")
	}
}

func TestStaticTokenValidatorEmptyInput(t *testing.T) {
	v := NewStaticTokenValidator("secret-token-123")
	_, ok := v.ValidateToken("")
	if ok {
		t.Error("expected empty token to fail")
	}
}

func TestStaticTokenValidatorEmptyConfigured(t *testing.T) {
	v := NewStaticTokenValidator("")
	_, ok := v.ValidateToken("any-token")
	if ok {
		t.Error("expected empty configured token to reject all")
	}
}

func TestStaticTokenValidatorReturnsEmptyExecutorID(t *testing.T) {
	v := NewStaticTokenValidator("secret")
	executorID, ok := v.ValidateToken("secret")
	if !ok {
		t.Fatal("expected valid token")
	}
	if executorID != "" {
		t.Errorf("executorID = %q, want empty (declared in Register)", executorID)
	}
}
