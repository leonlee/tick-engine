package partition

import "fmt"

// AssignPartition computes and validates the partition ID for a (tenantID, key) pair.
// Returns error if partitionCount <= 0. The result is always in [0, partitionCount).
// This is the single entry point for all schedule creation paths -- cron, interval,
// one-time, and batch -- per CONTEXT.md locked decision.
func AssignPartition(tenantID, key string, partitionCount int) (int, error) {
	if partitionCount <= 0 {
		return 0, fmt.Errorf("partition: invalid partition count %d, must be > 0", partitionCount)
	}
	id := PartitionID(tenantID, key, partitionCount)
	// Defensive: PartitionID always returns [0, partitionCount) via modulo,
	// but validate per CONTEXT.md "assert, not silent".
	if id < 0 || id >= partitionCount {
		return 0, fmt.Errorf("partition: computed partition %d outside valid range [0, %d)", id, partitionCount)
	}
	return id, nil
}
