package response

import (
	"encoding/json"
	"net/http"
)

// ProblemDetail implements RFC 9457 (formerly RFC 7807) Problem Details for HTTP APIs.
// All error responses use this consistent format.
type ProblemDetail struct {
	Type     string       `json:"type"`
	Title    string       `json:"title"`
	Status   int          `json:"status"`
	Detail   string       `json:"detail,omitempty"`
	Instance string       `json:"instance,omitempty"`
	Errors   []FieldError `json:"errors,omitempty"`
}

// FieldError represents a single field-level validation error.
type FieldError struct {
	Field   string `json:"field"`
	Message string `json:"message"`
}

// WriteProblem writes a ProblemDetail response with the correct content type.
func WriteProblem(w http.ResponseWriter, p ProblemDetail) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(p.Status)
	json.NewEncoder(w).Encode(p) //nolint:errcheck
}

// BadRequest returns a 400 ProblemDetail.
func BadRequest(detail string) ProblemDetail {
	return ProblemDetail{
		Type:   "about:blank",
		Title:  "Bad Request",
		Status: http.StatusBadRequest,
		Detail: detail,
	}
}

// NotFound returns a 404 ProblemDetail.
func NotFound(detail string) ProblemDetail {
	return ProblemDetail{
		Type:   "about:blank",
		Title:  "Not Found",
		Status: http.StatusNotFound,
		Detail: detail,
	}
}

// Conflict returns a 409 ProblemDetail.
func Conflict(detail string) ProblemDetail {
	return ProblemDetail{
		Type:   "about:blank",
		Title:  "Conflict",
		Status: http.StatusConflict,
		Detail: detail,
	}
}

// TooManyRequests returns a 429 ProblemDetail.
func TooManyRequests(detail string) ProblemDetail {
	return ProblemDetail{
		Type:   "about:blank",
		Title:  "Too Many Requests",
		Status: http.StatusTooManyRequests,
		Detail: detail,
	}
}

// UnsupportedMediaType returns a 415 ProblemDetail.
func UnsupportedMediaType(detail string) ProblemDetail {
	return ProblemDetail{
		Type:   "about:blank",
		Title:  "Unsupported Media Type",
		Status: http.StatusUnsupportedMediaType,
		Detail: detail,
	}
}

// InternalError returns a 500 ProblemDetail.
func InternalError(detail string) ProblemDetail {
	return ProblemDetail{
		Type:   "about:blank",
		Title:  "Internal Server Error",
		Status: http.StatusInternalServerError,
		Detail: detail,
	}
}

// ValidationErrors returns a 400 ProblemDetail with field-level error details.
func ValidationErrors(errs []FieldError) ProblemDetail {
	return ProblemDetail{
		Type:   "about:blank",
		Title:  "Validation Error",
		Status: http.StatusBadRequest,
		Detail: "one or more fields failed validation",
		Errors: errs,
	}
}
