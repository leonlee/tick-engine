package middleware

import (
	"net/http"
	"strings"

	"github.com/tickengine/tick-engine/internal/api/response"
)

// ContentType middleware enforces application/json content type on requests
// with a body (POST, PATCH, PUT). GET and DELETE requests skip the check
// since they typically have no body.
func ContentType(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost, http.MethodPatch, http.MethodPut:
			ct := r.Header.Get("Content-Type")
			if !strings.Contains(ct, "application/json") {
				response.WriteProblem(w, response.UnsupportedMediaType(
					"Content-Type must be application/json",
				))
				return
			}
		}

		next.ServeHTTP(w, r)
	})
}
