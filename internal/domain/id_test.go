package domain

import (
	"testing"

	"github.com/oklog/ulid/v2"
)

func TestNewID_ReturnsValidULID(t *testing.T) {
	id := NewID()

	// Should be a valid ULID (non-zero)
	if id == (ulid.ULID{}) {
		t.Error("NewID() returned zero ULID")
	}

	// Should produce a valid string representation
	s := id.String()
	if len(s) != 26 {
		t.Errorf("ULID string should be 26 chars, got %d: %q", len(s), s)
	}
}

func TestNewID_SequentialIDsSortCorrectly(t *testing.T) {
	id1 := NewID()
	id2 := NewID()

	if id1 == id2 {
		t.Error("sequential NewID() calls should produce different IDs")
	}

	// ULID is time-ordered; id1 should sort before or equal to id2
	if id1.String() > id2.String() {
		t.Errorf("id1 (%s) should sort before id2 (%s)", id1.String(), id2.String())
	}
}

func TestParseID_ValidULID(t *testing.T) {
	original := NewID()
	s := original.String()

	parsed, err := ParseID(s)
	if err != nil {
		t.Fatalf("ParseID(%q) returned error: %v", s, err)
	}

	if parsed != original {
		t.Errorf("ParseID result %v does not match original %v", parsed, original)
	}
}

func TestParseID_InvalidULID(t *testing.T) {
	_, err := ParseID("not-a-valid-ulid")
	if err == nil {
		t.Error("ParseID should return error for invalid input")
	}
}

func TestParseID_EmptyString(t *testing.T) {
	_, err := ParseID("")
	if err == nil {
		t.Error("ParseID should return error for empty string")
	}
}

func TestMustParseID_ValidULID(t *testing.T) {
	original := NewID()
	s := original.String()

	// Should not panic
	parsed := MustParseID(s)
	if parsed != original {
		t.Errorf("MustParseID result %v does not match original %v", parsed, original)
	}
}

func TestMustParseID_InvalidULID_Panics(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Error("MustParseID should panic on invalid input")
		}
	}()

	MustParseID("invalid-ulid")
}
