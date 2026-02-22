package response

import (
	"net/http"
	"strconv"
)

const (
	defaultOffset = 0
	defaultLimit  = 20
	maxLimit      = 100
)

// ParsePagination extracts offset and limit from query parameters.
// Default: offset=0, limit=20. Max limit: 100.
func ParsePagination(r *http.Request) (offset, limit int) {
	offset = defaultOffset
	limit = defaultLimit

	if v := r.URL.Query().Get("offset"); v != "" {
		if parsed, err := strconv.Atoi(v); err == nil && parsed >= 0 {
			offset = parsed
		}
	}

	if v := r.URL.Query().Get("limit"); v != "" {
		if parsed, err := strconv.Atoi(v); err == nil && parsed > 0 {
			limit = parsed
		}
	}

	if limit > maxLimit {
		limit = maxLimit
	}

	return offset, limit
}
