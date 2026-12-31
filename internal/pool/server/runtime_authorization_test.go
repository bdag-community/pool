package server

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRuntimeAuthorization(t *testing.T) {
	path := filepath.Join(t.TempDir(), "admin")
	token := strings.Repeat("ab", 32)
	t.Setenv("POOL_RUNTIME_ADMIN_TOKEN_FILE", path)
	t.Setenv("POOL_RUNTIME_ADMIN_ENABLED", "true")
	for _, handler := range []http.HandlerFunc{handleSubmissionDrainAdmin, handleTemplateTTLRefreshAdmin, handleBlockCandidateJobAgeAdmin, handleAllowMultipleBlockCandidatesAdmin} {
		for _, tc := range []struct {
			addr    string
			headers []string
			origin  bool
			status  int
		}{
			{"10.0.0.5:2244", []string{"Bearer " + token}, false, 404},
			{"127.0.0.1:2244", nil, false, 404}, {"127.0.0.1:2244", []string{"Bearer " + token, "Bearer " + token}, false, 404},
			{"127.0.0.1:2244", []string{"Bearer wrong"}, false, 404},
			{"127.0.0.1:2244", []string{"Bearer " + token}, true, 404},
			{"127.0.0.1:2244", []string{"Bearer " + token}, false, 405},
			{"[::1]:2244", []string{"Bearer " + token}, false, 405},
		} {
			if e := os.WriteFile(path, []byte(token+"\n"), 0600); e != nil {
				t.Fatal(e)
			}
			req := httptest.NewRequest("DELETE", "/admin/", nil)
			req.RemoteAddr = tc.addr
			req.Header.Set("X-Forwarded-For", "127.0.0.1")
			for _, v := range tc.headers {
				req.Header.Add("Authorization", v)
			}
			if tc.origin {
				req.Header.Set("Origin", "https://example.invalid")
			}
			w := httptest.NewRecorder()
			handler(w, req)
			if w.Code != tc.status {
				t.Fatalf("%s %d want %d", tc.addr, w.Code, tc.status)
			}
			if tc.status == 405 {
				t.Setenv("POOL_RUNTIME_ADMIN_ENABLED", "false")
				if authorizeRuntimeAdmin(req) {
					t.Fatal("disabled")
				}
				t.Setenv("POOL_RUNTIME_ADMIN_ENABLED", "true")
				if e := os.Remove(path); e != nil {
					t.Fatal(e)
				}
				if authorizeRuntimeAdmin(req) {
					t.Fatal("missing file")
				}
			}
		}
	}
}
func TestAdminTimingBounds(t *testing.T) {
	path := filepath.Join(t.TempDir(), "admin")
	token := strings.Repeat("c", 64)
	t.Setenv("POOL_RUNTIME_ADMIN_TOKEN_FILE", path)
	t.Setenv("POOL_RUNTIME_ADMIN_ENABLED", "true")
	if err := os.WriteFile(path, []byte(token), 0600); err != nil {
		t.Fatal(err)
	}
	for _, h := range []http.HandlerFunc{handleSubmissionDrainAdmin, handleTemplateTTLRefreshAdmin, handleBlockCandidateJobAgeAdmin} {
		r := httptest.NewRequest("POST", "/?ms=9223372036854775807&action=pause&timeout_ms=9223372036854775807", nil)
		r.RemoteAddr = "127.0.0.1:9999"
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		h(w, r)
		if w.Code != 400 {
			t.Fatalf("duration overflow: %d", w.Code)
		}
	}
}
