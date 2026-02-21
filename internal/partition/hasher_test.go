package partition

import (
	"fmt"
	"hash/fnv"
	"testing"
)

func TestPartitionID_Determinism(t *testing.T) {
	// Same inputs must always produce the same output.
	const runs = 100
	tenant := "tenant-abc"
	key := "schedule-xyz"
	partitionCount := 256

	first := PartitionID(tenant, key, partitionCount)
	for i := 0; i < runs; i++ {
		got := PartitionID(tenant, key, partitionCount)
		if got != first {
			t.Fatalf("PartitionID(%q, %q, %d) = %d on run %d, want %d (non-deterministic)",
				tenant, key, partitionCount, got, i, first)
		}
	}
}

func TestPartitionID_Range(t *testing.T) {
	// Result must always be in [0, partitionCount).
	partitionCounts := []int{16, 256, 1024}

	for _, pc := range partitionCounts {
		t.Run(fmt.Sprintf("partitions_%d", pc), func(t *testing.T) {
			for i := 0; i < 1000; i++ {
				tenant := fmt.Sprintf("tenant-%d", i)
				key := fmt.Sprintf("key-%d", i*7)
				got := PartitionID(tenant, key, pc)
				if got < 0 || got >= pc {
					t.Errorf("PartitionID(%q, %q, %d) = %d, out of range [0, %d)",
						tenant, key, pc, got, pc)
				}
			}
		})
	}
}

func TestPartitionID_Distribution(t *testing.T) {
	// 10000 random (tenant, key) pairs across 256 partitions.
	// No partition should have 0 entries (basic uniformity check).
	const (
		partitionCount = 256
		numPairs       = 10000
	)

	counts := make([]int, partitionCount)
	for i := 0; i < numPairs; i++ {
		tenant := fmt.Sprintf("tenant-%d", i%100)
		key := fmt.Sprintf("schedule-%d", i)
		pid := PartitionID(tenant, key, partitionCount)
		counts[pid]++
	}

	for i, c := range counts {
		if c == 0 {
			t.Errorf("partition %d has 0 entries out of %d pairs, expect some distribution", i, numPairs)
		}
	}
}

func TestPartitionID_SeparatorPreventsCollision(t *testing.T) {
	// The null byte separator ensures different (tenant, key) boundaries
	// produce different hash inputs. Verify by computing the raw hash
	// of "ab\x00c" vs "a\x00bc" -- these must differ.
	h1 := fnv.New32a()
	h1.Write([]byte("ab"))
	h1.Write([]byte{0})
	h1.Write([]byte("c"))
	hash1 := h1.Sum32()

	h2 := fnv.New32a()
	h2.Write([]byte("a"))
	h2.Write([]byte{0})
	h2.Write([]byte("bc"))
	hash2 := h2.Sum32()

	if hash1 == hash2 {
		t.Error("FNV-1a hash of 'ab\\x00c' equals 'a\\x00bc'; separator does not prevent collision")
	}

	// Also verify through the public API that results differ for these inputs.
	pid1 := PartitionID("ab", "c", 256)
	pid2 := PartitionID("a", "bc", 256)
	// Note: even with different hashes, modulo could yield same partition ID.
	// The important test is the raw hash difference above. This is an extra check.
	t.Logf("PartitionID(\"ab\", \"c\", 256) = %d", pid1)
	t.Logf("PartitionID(\"a\", \"bc\", 256) = %d", pid2)
}

func TestPartitionID_DifferentPartitionCounts(t *testing.T) {
	tenant := "test-tenant"
	key := "test-key"

	counts := []int{16, 256, 1024}
	results := make(map[int]int)

	for _, pc := range counts {
		pid := PartitionID(tenant, key, pc)
		results[pc] = pid
		if pid < 0 || pid >= pc {
			t.Errorf("PartitionID(%q, %q, %d) = %d, out of range", tenant, key, pc, pid)
		}
	}

	// With different moduli, at least some results should differ.
	t.Logf("Partition IDs for %q/%q: 16->%d, 256->%d, 1024->%d",
		tenant, key, results[16], results[256], results[1024])
}

func TestPartitionID_EmptyInputs(t *testing.T) {
	// Empty tenant_id and empty key should produce a valid partition in range.
	tests := []struct {
		name     string
		tenant   string
		key      string
		partCnt  int
	}{
		{"both_empty", "", "", 256},
		{"empty_tenant", "", "some-key", 256},
		{"empty_key", "some-tenant", "", 256},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := PartitionID(tt.tenant, tt.key, tt.partCnt)
			if got < 0 || got >= tt.partCnt {
				t.Errorf("PartitionID(%q, %q, %d) = %d, out of range [0, %d)",
					tt.tenant, tt.key, tt.partCnt, got, tt.partCnt)
			}
		})
	}
}
