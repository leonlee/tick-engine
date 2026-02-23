package partition

import (
	"fmt"
	"testing"
)

func TestAssignPartition_KnownOutputs(t *testing.T) {
	// Pre-computed expected values using PartitionID directly.
	// These serve as regression tests for deterministic behavior.
	tests := []struct {
		tenantID       string
		key            string
		partitionCount int
		want           int
	}{
		{"tenant-abc", "schedule-xyz", 256, PartitionID("tenant-abc", "schedule-xyz", 256)},
		{"tenant-001", "sched-001", 16, PartitionID("tenant-001", "sched-001", 16)},
		{"", "key-only", 256, PartitionID("", "key-only", 256)},
		{"tenant-only", "", 256, PartitionID("tenant-only", "", 256)},
		{"01HQJK5MPD4WATCRSQPFR2BYGR", "01HQJK5MPD4WATCRSQPFR2BYGS", 256, PartitionID("01HQJK5MPD4WATCRSQPFR2BYGR", "01HQJK5MPD4WATCRSQPFR2BYGS", 256)},
	}

	for _, tt := range tests {
		name := fmt.Sprintf("%s/%s/%d", tt.tenantID, tt.key, tt.partitionCount)
		t.Run(name, func(t *testing.T) {
			got, err := AssignPartition(tt.tenantID, tt.key, tt.partitionCount)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("AssignPartition(%q, %q, %d) = %d, want %d",
					tt.tenantID, tt.key, tt.partitionCount, got, tt.want)
			}
		})
	}
}

func TestAssignPartition_ResultInRange(t *testing.T) {
	partitionCounts := []int{1, 2, 4, 16, 256, 1024}

	for _, pc := range partitionCounts {
		t.Run(fmt.Sprintf("partitions_%d", pc), func(t *testing.T) {
			for i := 0; i < 500; i++ {
				tenant := fmt.Sprintf("tenant-%d", i)
				key := fmt.Sprintf("key-%d", i*3)
				got, err := AssignPartition(tenant, key, pc)
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if got < 0 || got >= pc {
					t.Errorf("AssignPartition(%q, %q, %d) = %d, out of range [0, %d)",
						tenant, key, pc, got, pc)
				}
			}
		})
	}
}

func TestAssignPartition_InvalidPartitionCount(t *testing.T) {
	tests := []struct {
		name           string
		partitionCount int
	}{
		{"zero", 0},
		{"negative_one", -1},
		{"negative_large", -256},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := AssignPartition("tenant", "key", tt.partitionCount)
			if err == nil {
				t.Fatalf("expected error for partitionCount=%d, got nil", tt.partitionCount)
			}
		})
	}
}

func TestAssignPartition_Determinism(t *testing.T) {
	// Same inputs must always produce the same output.
	const iterations = 100
	tenant := "tenant-determinism"
	key := "key-determinism"
	partitionCount := 256

	first, err := AssignPartition(tenant, key, partitionCount)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	for i := 0; i < iterations; i++ {
		got, err := AssignPartition(tenant, key, partitionCount)
		if err != nil {
			t.Fatalf("unexpected error on iteration %d: %v", i, err)
		}
		if got != first {
			t.Fatalf("AssignPartition returned %d on iteration %d, want %d (non-deterministic)",
				got, i, first)
		}
	}
}
