package wsexecutor

import (
	"testing"
)

func TestHintResultFields(t *testing.T) {
	errMsg := "connection timeout"
	code := "TIMEOUT"
	result := HintResult{
		Status:     "failed",
		Error:      &errMsg,
		ResultCode: &code,
		DurationMs: 1234,
	}

	if result.Status != "failed" {
		t.Errorf("Status = %q, want %q", result.Status, "failed")
	}
	if *result.Error != "connection timeout" {
		t.Errorf("Error = %q, want %q", *result.Error, "connection timeout")
	}
	if *result.ResultCode != "TIMEOUT" {
		t.Errorf("ResultCode = %q, want %q", *result.ResultCode, "TIMEOUT")
	}
	if result.DurationMs != 1234 {
		t.Errorf("DurationMs = %d, want %d", result.DurationMs, 1234)
	}
}

func TestHintResultSucceeded(t *testing.T) {
	result := HintResult{
		Status:     "succeeded",
		DurationMs: 500,
	}

	if result.Status != "succeeded" {
		t.Errorf("Status = %q, want %q", result.Status, "succeeded")
	}
	if result.Error != nil {
		t.Errorf("Error = %v, want nil", result.Error)
	}
	if result.ResultCode != nil {
		t.Errorf("ResultCode = %v, want nil", result.ResultCode)
	}
}
