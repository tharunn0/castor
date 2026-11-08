// Package adminhttp holds the HTTP helpers shared by the internal /admin/*
// endpoints of metadata-svc and data-svc.
package adminhttp

import (
	"crypto/subtle"
	"encoding/json"
	"net/http"
)

const TokenHeader = "X-Castor-Admin-Token"

const (
	CodeUnauthorized     = "Unauthorized"
	CodeMethodNotAllowed = "MethodNotAllowed"
	CodeInternalError    = "InternalError"
)

type ErrorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type ErrorBody struct {
	Error ErrorDetail `json:"error"`
}

// RequireToken guards next with the admin token. An empty token disables the
// check; config validation forbids that outside dev.
func RequireToken(token string, next http.Handler) http.Handler {
	if token == "" {
		return next
	}
	want := []byte(token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := r.Header.Get(TokenHeader)
		if got == "" || subtle.ConstantTimeCompare([]byte(got), want) != 1 {
			WriteError(w, http.StatusUnauthorized, CodeUnauthorized, "missing or invalid admin token")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// GetOnly rejects every method except GET and HEAD with a JSON 405, which the
// ServeMux method patterns cannot do (they answer in plain text).
func GetOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			WriteError(w, http.StatusMethodNotAllowed, CodeMethodNotAllowed, "method "+r.Method+" not allowed")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func WriteError(w http.ResponseWriter, status int, code, msg string) {
	WriteJSON(w, status, ErrorBody{Error: ErrorDetail{Code: code, Message: msg}})
}
