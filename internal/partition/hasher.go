// Package partition provides application-level partition assignment for
// lease-based ownership of schedule data. The 256 application partitions
// are independent from the 16 PostgreSQL hash partitions used for query
// performance on jobs/runs tables.
package partition

import "hash/fnv"

// PartitionID computes the application-level partition ID for a (tenantID, key) pair.
// Uses FNV-1a hashing with a null byte separator to avoid collisions between
// ("ab","c") and ("a","bc"). Returns a value in [0, partitionCount).
//
// The partition ID is immutable -- assigned at schedule creation time and never
// recomputed. This function is deterministic: the same inputs always produce
// the same output.
func PartitionID(tenantID, key string, partitionCount int) int {
	h := fnv.New32a()
	h.Write([]byte(tenantID))
	h.Write([]byte{0}) // null byte separator
	h.Write([]byte(key))
	return int(h.Sum32()) % partitionCount
}
