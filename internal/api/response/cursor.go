package response

import (
	"encoding/json"
	"net/http"
)

// CursorMeta contains cursor-based pagination information.
type CursorMeta struct {
	NextCursor string `json:"next_cursor,omitempty"`
	HasMore    bool   `json:"has_more"`
	Limit      int    `json:"limit"`
}

// CursorEnvelope is the response wrapper for cursor-paginated list responses.
// Intentionally separate from Envelope/Meta to avoid modifying offset-based endpoints.
type CursorEnvelope struct {
	Data interface{} `json:"data"`
	Meta *CursorMeta `json:"meta"`
}

// WriteCursorList writes a cursor-paginated list response.
func WriteCursorList(w http.ResponseWriter, status int, data interface{}, nextCursor string, hasMore bool, limit int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(CursorEnvelope{
		Data: data,
		Meta: &CursorMeta{
			NextCursor: nextCursor,
			HasMore:    hasMore,
			Limit:      limit,
		},
	}) //nolint:errcheck
}
