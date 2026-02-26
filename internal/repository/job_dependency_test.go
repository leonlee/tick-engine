package repository

import (
	"testing"
	"time"
)

// --- Unit tests for DependencyEdge struct ---

func TestDependencyEdge_StructFields(t *testing.T) {
	now := time.Now().UTC()
	thresholdCount := 3
	upstreamStatus := "succeeded"
	edge := &DependencyEdge{
		ID:                   1,
		DownstreamJobID:      "job-down-1",
		DownstreamScheduleID: "sched-down-1",
		UpstreamJobID:        "job-up-1",
		UpstreamScheduleID:   "sched-up-1",
		GateMode:             "threshold",
		ThresholdCount:       &thresholdCount,
		Resolved:             false,
		UpstreamStatus:       &upstreamStatus,
		CreatedAt:            now,
	}

	if edge.ID != 1 {
		t.Errorf("expected ID 1, got %d", edge.ID)
	}
	if edge.DownstreamJobID != "job-down-1" {
		t.Errorf("expected DownstreamJobID %q, got %q", "job-down-1", edge.DownstreamJobID)
	}
	if edge.UpstreamJobID != "job-up-1" {
		t.Errorf("expected UpstreamJobID %q, got %q", "job-up-1", edge.UpstreamJobID)
	}
	if edge.GateMode != "threshold" {
		t.Errorf("expected GateMode %q, got %q", "threshold", edge.GateMode)
	}
	if *edge.ThresholdCount != 3 {
		t.Errorf("expected ThresholdCount 3, got %d", *edge.ThresholdCount)
	}
	if edge.Resolved {
		t.Error("expected Resolved to be false")
	}
	if *edge.UpstreamStatus != "succeeded" {
		t.Errorf("expected UpstreamStatus %q, got %q", "succeeded", *edge.UpstreamStatus)
	}
}

func TestDependencyEdge_NilOptionalFields(t *testing.T) {
	edge := &DependencyEdge{
		ID:                   2,
		DownstreamJobID:      "job-down-2",
		DownstreamScheduleID: "sched-down-2",
		UpstreamJobID:        "job-up-2",
		UpstreamScheduleID:   "sched-up-2",
		GateMode:             "all",
		ThresholdCount:       nil,
		Resolved:             false,
		UpstreamStatus:       nil,
		CreatedAt:            time.Now().UTC(),
	}

	if edge.ThresholdCount != nil {
		t.Errorf("expected ThresholdCount nil, got %v", edge.ThresholdCount)
	}
	if edge.UpstreamStatus != nil {
		t.Errorf("expected UpstreamStatus nil, got %v", edge.UpstreamStatus)
	}
}

// --- Unit tests for PendingDepsJob struct ---

func TestPendingDepsJob_StructFields(t *testing.T) {
	pdj := &PendingDepsJob{
		JobID:      "job-1",
		ScheduleID: "sched-1",
		TenantID:   "tenant-1",
	}

	if pdj.JobID != "job-1" {
		t.Errorf("expected JobID %q, got %q", "job-1", pdj.JobID)
	}
	if pdj.ScheduleID != "sched-1" {
		t.Errorf("expected ScheduleID %q, got %q", "sched-1", pdj.ScheduleID)
	}
	if pdj.TenantID != "tenant-1" {
		t.Errorf("expected TenantID %q, got %q", "tenant-1", pdj.TenantID)
	}
}

// --- Unit tests for constructor ---

func TestJobDependencyRepository_NewPgJobDependencyRepository(t *testing.T) {
	repo := NewPgJobDependencyRepository(nil)
	if repo == nil {
		t.Fatal("expected non-nil PgJobDependencyRepository")
	}
}

// --- Unit tests for gate_mode validation ---

func TestJobDependencyRepository_ValidateGateMode(t *testing.T) {
	tests := []struct {
		name     string
		mode     string
		wantErr  bool
	}{
		{"valid all", "all", false},
		{"valid any", "any", false},
		{"valid threshold", "threshold", false},
		{"invalid empty", "", true},
		{"invalid unknown", "some_invalid_mode", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateGateMode(tt.mode)
			if (err != nil) != tt.wantErr {
				t.Errorf("validateGateMode(%q) error = %v, wantErr %v", tt.mode, err, tt.wantErr)
			}
		})
	}
}

func TestJobDependencyRepository_ValidateEdge(t *testing.T) {
	tests := []struct {
		name    string
		edge    DependencyEdge
		wantErr bool
	}{
		{
			name: "valid all mode",
			edge: DependencyEdge{
				GateMode: "all",
			},
			wantErr: false,
		},
		{
			name: "valid any mode",
			edge: DependencyEdge{
				GateMode: "any",
			},
			wantErr: false,
		},
		{
			name: "valid threshold mode",
			edge: DependencyEdge{
				GateMode:       "threshold",
				ThresholdCount: intPtr(3),
			},
			wantErr: false,
		},
		{
			name: "invalid threshold mode missing count",
			edge: DependencyEdge{
				GateMode:       "threshold",
				ThresholdCount: nil,
			},
			wantErr: true,
		},
		{
			name: "invalid threshold mode zero count",
			edge: DependencyEdge{
				GateMode:       "threshold",
				ThresholdCount: intPtr(0),
			},
			wantErr: true,
		},
		{
			name: "invalid threshold mode negative count",
			edge: DependencyEdge{
				GateMode:       "threshold",
				ThresholdCount: intPtr(-1),
			},
			wantErr: true,
		},
		{
			name: "invalid gate mode",
			edge: DependencyEdge{
				GateMode: "invalid",
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateEdge(tt.edge)
			if (err != nil) != tt.wantErr {
				t.Errorf("validateEdge() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func intPtr(v int) *int {
	return &v
}

// --- Integration test stubs (require DB) ---

func TestJobDependencyRepository_InsertEdgesInTx(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	t.Skip("requires database connection")
}

func TestJobDependencyRepository_InsertEdgesInTx_InvalidGateMode(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	t.Skip("requires database connection")
}

func TestJobDependencyRepository_FindDownstreamEdges(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	t.Skip("requires database connection")
}

func TestJobDependencyRepository_FindEdgesForDownstream(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	t.Skip("requires database connection")
}

func TestJobDependencyRepository_MarkEdgeResolvedInTx(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	t.Skip("requires database connection")
}

func TestJobDependencyRepository_FindPendingDepsJobsPastDeadline(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	t.Skip("requires database connection")
}
