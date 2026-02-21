package partition

import "errors"

// Sentinel errors for lease operations.
var (
	// ErrLeaseHeldByOther indicates a partition lease is held by another node
	// and has not yet expired.
	ErrLeaseHeldByOther = errors.New("lease held by another node")

	// ErrStaleFencingToken indicates that a write operation was rejected because
	// zero rows were affected, meaning the fencing token is stale and another
	// node has acquired the partition lease.
	ErrStaleFencingToken = errors.New("stale fencing token")

	// ErrLeaseExpired indicates that a lease has expired during an operation.
	ErrLeaseExpired = errors.New("lease expired")
)
