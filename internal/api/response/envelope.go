package response

import (
	"encoding/json"
	"net/http"
)

// Envelope is the standard JSON response wrapper.
// All successful responses use {"data": ..., "meta": ...} format.
type Envelope struct {
	Data interface{} `json:"data"`
	Meta *Meta       `json:"meta,omitempty"`
}

// Meta contains pagination information for list responses.
type Meta struct {
	Total  *int64 `json:"total,omitempty"`
	Offset *int   `json:"offset,omitempty"`
	Limit  *int   `json:"limit,omitempty"`
}

// WriteJSON writes a single-item JSON envelope response.
func WriteJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(Envelope{Data: data}) //nolint:errcheck
}

// WriteList writes a list JSON envelope response with pagination meta.
func WriteList(w http.ResponseWriter, status int, data interface{}, total int64, offset, limit int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(Envelope{
		Data: data,
		Meta: &Meta{Total: &total, Offset: &offset, Limit: &limit},
	}) //nolint:errcheck
}
