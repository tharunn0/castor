package adminhttp

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

var okHandler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
})

func decodeError(t *testing.T, rec *httptest.ResponseRecorder) ErrorBody {
	t.Helper()
	var body ErrorBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode error body %q: %v", rec.Body.String(), err)
	}
	return body
}

func TestRequireToken(t *testing.T) {
	tests := []struct {
		name       string
		token      string
		header     string
		wantStatus int
	}{
		{name: "missing header", token: "secret", header: "", wantStatus: http.StatusUnauthorized},
		{name: "wrong token", token: "secret", header: "nope", wantStatus: http.StatusUnauthorized},
		{name: "token prefix", token: "secret", header: "sec", wantStatus: http.StatusUnauthorized},
		{name: "right token", token: "secret", header: "secret", wantStatus: http.StatusOK},
		{name: "no token configured", token: "", header: "", wantStatus: http.StatusOK},
		{name: "no token configured ignores header", token: "", header: "anything", wantStatus: http.StatusOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/admin/x", nil)
			if tt.header != "" {
				req.Header.Set(TokenHeader, tt.header)
			}
			rec := httptest.NewRecorder()
			RequireToken(tt.token, okHandler).ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d", rec.Code, tt.wantStatus)
			}
			if tt.wantStatus == http.StatusUnauthorized {
				if got := decodeError(t, rec).Error.Code; got != CodeUnauthorized {
					t.Fatalf("error code = %q, want %q", got, CodeUnauthorized)
				}
			}
		})
	}
}

func TestGetOnly(t *testing.T) {
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		rec := httptest.NewRecorder()
		GetOnly(okHandler).ServeHTTP(rec, httptest.NewRequest(method, "/admin/x", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: status = %d, want 200", method, rec.Code)
		}
	}

	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete} {
		rec := httptest.NewRecorder()
		GetOnly(okHandler).ServeHTTP(rec, httptest.NewRequest(method, "/admin/x", nil))
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("%s: status = %d, want 405", method, rec.Code)
		}
		if got := rec.Header().Get("Allow"); got != "GET, HEAD" {
			t.Fatalf("%s: Allow = %q", method, got)
		}
		if got := decodeError(t, rec).Error.Code; got != CodeMethodNotAllowed {
			t.Fatalf("%s: error code = %q", method, got)
		}
	}
}

func TestWriteError_Envelope(t *testing.T) {
	rec := httptest.NewRecorder()
	WriteError(rec, http.StatusInternalServerError, CodeInternalError, "boom")

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q", got)
	}

	var raw map[string]map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if raw["error"]["code"] != CodeInternalError || raw["error"]["message"] != "boom" {
		t.Fatalf("body = %s", rec.Body.String())
	}
}

func TestWriteJSON(t *testing.T) {
	rec := httptest.NewRecorder()
	WriteJSON(rec, http.StatusOK, map[string]int{"term": 3})

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q", got)
	}
	if got := rec.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q", got)
	}
	if got := rec.Body.String(); got != "{\"term\":3}\n" {
		t.Fatalf("body = %q", got)
	}
}
