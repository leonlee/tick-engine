package wsconn

import (
	"encoding/json"
	"testing"
	"time"
)

func TestRegisterMessageRoundTrip(t *testing.T) {
	orig := RegisterMessage{
		ExecutorID:    "exec-01",
		Tags:          []string{"gpu", "region-us"},
		MaxConcurrent: 10,
	}
	data, err := EncodeMessage(MsgTypeRegister, orig)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	msg, err := DecodeMessage(data)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if msg.Type != MsgTypeRegister {
		t.Fatalf("type = %q, want %q", msg.Type, MsgTypeRegister)
	}
	var got RegisterMessage
	if err := json.Unmarshal(msg.Payload, &got); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if got.ExecutorID != orig.ExecutorID {
		t.Errorf("ExecutorID = %q, want %q", got.ExecutorID, orig.ExecutorID)
	}
	if got.MaxConcurrent != orig.MaxConcurrent {
		t.Errorf("MaxConcurrent = %d, want %d", got.MaxConcurrent, orig.MaxConcurrent)
	}
	if len(got.Tags) != len(orig.Tags) {
		t.Fatalf("Tags len = %d, want %d", len(got.Tags), len(orig.Tags))
	}
	for i, tag := range got.Tags {
		if tag != orig.Tags[i] {
			t.Errorf("Tags[%d] = %q, want %q", i, tag, orig.Tags[i])
		}
	}
}

func TestRegisterAckMessageRoundTrip(t *testing.T) {
	orig := RegisterAckMessage{
		SessionID:     "01HXYZ",
		InFlightHints: []string{"hint-1", "hint-2"},
	}
	data, err := EncodeMessage(MsgTypeRegisterAck, orig)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	msg, err := DecodeMessage(data)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if msg.Type != MsgTypeRegisterAck {
		t.Fatalf("type = %q, want %q", msg.Type, MsgTypeRegisterAck)
	}
	var got RegisterAckMessage
	if err := json.Unmarshal(msg.Payload, &got); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if got.SessionID != orig.SessionID {
		t.Errorf("SessionID = %q, want %q", got.SessionID, orig.SessionID)
	}
	if len(got.InFlightHints) != len(orig.InFlightHints) {
		t.Fatalf("InFlightHints len = %d, want %d", len(got.InFlightHints), len(orig.InFlightHints))
	}
}

func TestHintMessageRoundTrip(t *testing.T) {
	orig := HintMessage{
		HintID:        "hint-42",
		JobID:         "job-1",
		ScheduleID:    "sched-1",
		ScheduledTime: "2026-02-25T10:00:00Z",
	}
	data, err := EncodeMessage(MsgTypeHint, orig)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	msg, err := DecodeMessage(data)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if msg.Type != MsgTypeHint {
		t.Fatalf("type = %q, want %q", msg.Type, MsgTypeHint)
	}
	var got HintMessage
	if err := json.Unmarshal(msg.Payload, &got); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if got.HintID != orig.HintID {
		t.Errorf("HintID = %q, want %q", got.HintID, orig.HintID)
	}
	if got.JobID != orig.JobID {
		t.Errorf("JobID = %q, want %q", got.JobID, orig.JobID)
	}
	if got.ScheduleID != orig.ScheduleID {
		t.Errorf("ScheduleID = %q, want %q", got.ScheduleID, orig.ScheduleID)
	}
	if got.ScheduledTime != orig.ScheduledTime {
		t.Errorf("ScheduledTime = %q, want %q", got.ScheduledTime, orig.ScheduledTime)
	}
}

func TestHintAckMessageRoundTrip(t *testing.T) {
	orig := HintAckMessage{
		HintID: "hint-42",
		Status: "accepted",
	}
	data, err := EncodeMessage(MsgTypeHintAck, orig)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	msg, err := DecodeMessage(data)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	var got HintAckMessage
	if err := json.Unmarshal(msg.Payload, &got); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if got.HintID != orig.HintID {
		t.Errorf("HintID = %q, want %q", got.HintID, orig.HintID)
	}
	if got.Status != orig.Status {
		t.Errorf("Status = %q, want %q", got.Status, orig.Status)
	}
}

func TestHintAckMessageWithCapacityRoundTrip(t *testing.T) {
	orig := HintAckMessage{
		HintID:   "hint-99",
		Status:   "accepted",
		InFlight: 5,
		MaxSlots: 50,
	}
	data, err := EncodeMessage(MsgTypeHintAck, orig)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	msg, err := DecodeMessage(data)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	var got HintAckMessage
	if err := json.Unmarshal(msg.Payload, &got); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if got.HintID != orig.HintID {
		t.Errorf("HintID = %q, want %q", got.HintID, orig.HintID)
	}
	if got.Status != orig.Status {
		t.Errorf("Status = %q, want %q", got.Status, orig.Status)
	}
	if got.InFlight != orig.InFlight {
		t.Errorf("InFlight = %d, want %d", got.InFlight, orig.InFlight)
	}
	if got.MaxSlots != orig.MaxSlots {
		t.Errorf("MaxSlots = %d, want %d", got.MaxSlots, orig.MaxSlots)
	}
}

func TestHintAckMessageBackwardCompat(t *testing.T) {
	// HintAck without capacity fields (old executor) decodes correctly.
	raw := `{"type":"hint_ack","payload":{"hint_id":"hint-old","status":"accepted"}}`
	msg, err := DecodeMessage([]byte(raw))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	var got HintAckMessage
	if err := json.Unmarshal(msg.Payload, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.HintID != "hint-old" {
		t.Errorf("HintID = %q, want %q", got.HintID, "hint-old")
	}
	if got.InFlight != 0 {
		t.Errorf("InFlight = %d, want 0 (zero value for backward compat)", got.InFlight)
	}
	if got.MaxSlots != 0 {
		t.Errorf("MaxSlots = %d, want 0 (zero value for backward compat)", got.MaxSlots)
	}
}

func TestResultMessageRoundTrip(t *testing.T) {
	errMsg := "timeout exceeded"
	code := "ETIMEOUT"
	orig := ResultMessage{
		JobID:      "job-1",
		ScheduleID: "sched-1",
		Status:     "failed",
		Error:      &errMsg,
		ResultCode: &code,
		DurationMs: 5000,
	}
	data, err := EncodeMessage(MsgTypeResult, orig)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	msg, err := DecodeMessage(data)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	var got ResultMessage
	if err := json.Unmarshal(msg.Payload, &got); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if got.JobID != orig.JobID {
		t.Errorf("JobID = %q, want %q", got.JobID, orig.JobID)
	}
	if got.Status != orig.Status {
		t.Errorf("Status = %q, want %q", got.Status, orig.Status)
	}
	if got.Error == nil || *got.Error != errMsg {
		t.Errorf("Error = %v, want %q", got.Error, errMsg)
	}
	if got.ResultCode == nil || *got.ResultCode != code {
		t.Errorf("ResultCode = %v, want %q", got.ResultCode, code)
	}
	if got.DurationMs != orig.DurationMs {
		t.Errorf("DurationMs = %d, want %d", got.DurationMs, orig.DurationMs)
	}
}

func TestResultMessageOmitsNilFields(t *testing.T) {
	orig := ResultMessage{
		JobID:      "job-1",
		ScheduleID: "sched-1",
		Status:     "succeeded",
		DurationMs: 150,
	}
	data, err := EncodeMessage(MsgTypeResult, orig)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	// Verify omitempty works - raw JSON should not contain "error" or "result_code"
	msg, _ := DecodeMessage(data)
	raw := string(msg.Payload)
	if json.Valid([]byte(raw)) {
		var m map[string]interface{}
		json.Unmarshal(msg.Payload, &m)
		if _, ok := m["error"]; ok {
			t.Error("nil Error should be omitted from JSON")
		}
		if _, ok := m["result_code"]; ok {
			t.Error("nil ResultCode should be omitted from JSON")
		}
	}
}

func TestControlCommandRoundTrip(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	params := json.RawMessage(`{"reason":"maintenance"}`)
	orig := ControlCommand{
		CommandID:  "cmd-01",
		Version:    1,
		TTLSeconds: 300,
		Action:     "drain",
		TargetType: "executor",
		TargetID:   "exec-01",
		IssuedAt:   now,
		Params:     params,
	}
	data, err := EncodeMessage(MsgTypeCommand, orig)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	msg, err := DecodeMessage(data)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	var got ControlCommand
	if err := json.Unmarshal(msg.Payload, &got); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if got.CommandID != orig.CommandID {
		t.Errorf("CommandID = %q, want %q", got.CommandID, orig.CommandID)
	}
	if got.Version != orig.Version {
		t.Errorf("Version = %d, want %d", got.Version, orig.Version)
	}
	if got.TTLSeconds != orig.TTLSeconds {
		t.Errorf("TTLSeconds = %d, want %d", got.TTLSeconds, orig.TTLSeconds)
	}
	if got.Action != orig.Action {
		t.Errorf("Action = %q, want %q", got.Action, orig.Action)
	}
	if got.TargetType != orig.TargetType {
		t.Errorf("TargetType = %q, want %q", got.TargetType, orig.TargetType)
	}
	if got.TargetID != orig.TargetID {
		t.Errorf("TargetID = %q, want %q", got.TargetID, orig.TargetID)
	}
	if !got.IssuedAt.Equal(orig.IssuedAt) {
		t.Errorf("IssuedAt = %v, want %v", got.IssuedAt, orig.IssuedAt)
	}
	if string(got.Params) != string(orig.Params) {
		t.Errorf("Params = %s, want %s", got.Params, orig.Params)
	}
}

func TestCommandAckMessageRoundTrip(t *testing.T) {
	orig := CommandAckMessage{
		CommandID: "cmd-01",
		Status:    "accepted",
	}
	data, err := EncodeMessage(MsgTypeCommandAck, orig)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	msg, err := DecodeMessage(data)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	var got CommandAckMessage
	if err := json.Unmarshal(msg.Payload, &got); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if got.CommandID != orig.CommandID {
		t.Errorf("CommandID = %q, want %q", got.CommandID, orig.CommandID)
	}
	if got.Status != orig.Status {
		t.Errorf("Status = %q, want %q", got.Status, orig.Status)
	}
}

func TestEncodeDecodeProducesValidJSON(t *testing.T) {
	data, err := EncodeMessage(MsgTypeHint, HintMessage{
		HintID:        "h1",
		JobID:         "j1",
		ScheduleID:    "s1",
		ScheduledTime: "2026-01-01T00:00:00Z",
	})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if !json.Valid(data) {
		t.Fatal("encoded data is not valid JSON")
	}
}

func TestUnknownMessageTypeDecodesWithoutError(t *testing.T) {
	raw := `{"type":"unknown_future_type","payload":{"foo":"bar"}}`
	msg, err := DecodeMessage([]byte(raw))
	if err != nil {
		t.Fatalf("decode unknown type: %v", err)
	}
	if msg.Type != "unknown_future_type" {
		t.Errorf("Type = %q, want %q", msg.Type, "unknown_future_type")
	}
	// Payload should be accessible as raw JSON
	var m map[string]string
	if err := json.Unmarshal(msg.Payload, &m); err != nil {
		t.Fatalf("unmarshal unknown payload: %v", err)
	}
	if m["foo"] != "bar" {
		t.Errorf("payload foo = %q, want %q", m["foo"], "bar")
	}
}

func TestDecodeMessageInvalidJSON(t *testing.T) {
	_, err := DecodeMessage([]byte("not-json"))
	if err == nil {
		t.Fatal("expected error for invalid JSON")
	}
}
