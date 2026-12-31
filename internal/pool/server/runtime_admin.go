package server

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

func runtimeAdminEnabled() bool {
	raw := strings.TrimSpace(strings.ToLower(os.Getenv("POOL_RUNTIME_ADMIN_ENABLED")))
	return raw == "1" || raw == "true" || raw == "yes"
}

// The metrics listener can be reached over a private network. Administration
// requires independent, operator-provisioned credentials on a direct local connection.
func authorizeRuntimeAdmin(r *http.Request) bool {
	if !runtimeAdminEnabled() || !requestFromLoopback(r) || len(r.Header.Values("Authorization")) != 1 || len(r.Header.Values("Origin")) > 0 {
		return false
	}
	file := os.Getenv("POOL_RUNTIME_ADMIN_TOKEN_FILE")
	if file == "" {
		file = "/run/secrets/pool-runtime-admin"
	}
	f, e := os.Open(file)
	if e != nil {
		return false
	}
	defer f.Close()
	fi, e := f.Stat()
	if e != nil || !fi.Mode().IsRegular() || fi.Size() > 513 || fi.Mode().Perm()&0022 != 0 {
		return false
	}
	b, e := io.ReadAll(io.LimitReader(f, 514))
	if e != nil || len(b) > 513 {
		return false
	}
	token := strings.TrimSuffix(string(b), "\n")
	if len(token) < 32 || len(token) > 512 || strings.IndexFunc(token, func(r rune) bool { return r < 33 || r > 126 }) >= 0 {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) == 1
}

func requestFromLoopback(r *http.Request) bool {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func writeSubmissionDrainJSON(w http.ResponseWriter, status int, report submissionDrainReport) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(report)
}

func handleSubmissionDrainAdmin(w http.ResponseWriter, r *http.Request) {
	if !authorizeRuntimeAdmin(r) {
		http.NotFound(w, r)
		return
	}
	if r.Method == http.MethodGet {
		report, err := submissionDrainStatus(r.Context(), activeSubmissionJournal)
		if err != nil {
			writeSubmissionDrainJSON(w, http.StatusServiceUnavailable, report)
			return
		}
		writeSubmissionDrainJSON(w, http.StatusOK, report)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodGet+", "+http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	operationID := strings.TrimSpace(r.URL.Query().Get("operation_id"))
	switch strings.TrimSpace(strings.ToLower(r.URL.Query().Get("action"))) {
	case "pause":
		wait := defaultSubmissionDrainWait
		if raw := strings.TrimSpace(r.URL.Query().Get("timeout_ms")); raw != "" {
			ms, err := strconv.Atoi(raw)
			if err != nil || ms < int(minimumSubmissionDrainWait/time.Millisecond) || ms > int(maximumSubmissionDrainWait/time.Millisecond) {
				http.Error(w, "timeout_ms must be between 100 and 600000", http.StatusBadRequest)
				return
			}
			wait = time.Duration(ms) * time.Millisecond
		}
		ctx, cancel := context.WithTimeout(r.Context(), wait)
		report, err := waitSubmissionDrain(ctx, activeSubmissionJournal, operationID)
		cancel()
		if err != nil {
			status := http.StatusConflict
			if report.Classification == "submission_journal_unavailable" {
				status = http.StatusServiceUnavailable
			}
			writeSubmissionDrainJSON(w, status, report)
			return
		}
		writeSubmissionDrainJSON(w, http.StatusOK, report)
	case "resume":
		if err := activeSubmissionDrain.resume(operationID); err != nil {
			report, _ := submissionDrainStatus(r.Context(), activeSubmissionJournal)
			report.Classification = "drain_owner_mismatch"
			report.Message = err.Error()
			writeSubmissionDrainJSON(w, http.StatusConflict, report)
			return
		}
		report, err := submissionDrainStatus(r.Context(), activeSubmissionJournal)
		if err != nil {
			writeSubmissionDrainJSON(w, http.StatusServiceUnavailable, report)
			return
		}
		report.Classification = "resumed"
		report.Message = "candidate ingress and job publication resumed"
		writeSubmissionDrainJSON(w, http.StatusOK, report)
	default:
		http.Error(w, "action must be pause or resume", http.StatusBadRequest)
	}
}

func handleTemplateTTLRefreshAdmin(w http.ResponseWriter, r *http.Request) {
	if !authorizeRuntimeAdmin(r) {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	raw := strings.TrimSpace(r.URL.Query().Get("ms"))
	ms, err := strconv.Atoi(raw)
	if err != nil || ms <= 0 || uint64(ms) > uint64((1<<63-1)/time.Millisecond) {
		http.Error(w, "invalid ms", http.StatusBadRequest)
		return
	}
	interval := time.Duration(ms) * time.Millisecond
	setTemplateTTLRefreshOverride(interval)
	publishBlockTimingControllerRuntime()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"ok":                      true,
		"template_ttl_refresh_ms": int(configuredTemplateTTLRefresh() / time.Millisecond),
	})
}

func handleBlockCandidateJobAgeAdmin(w http.ResponseWriter, r *http.Request) {
	if !authorizeRuntimeAdmin(r) {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	raw := strings.TrimSpace(r.URL.Query().Get("ms"))
	ms, err := strconv.Atoi(raw)
	if err != nil || ms < 0 || uint64(ms) > uint64((1<<63-1)/time.Millisecond) {
		http.Error(w, "invalid ms", http.StatusBadRequest)
		return
	}
	setBlockCandidateJobAgeOverride(time.Duration(ms) * time.Millisecond)
	publishBlockTimingControllerRuntime()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"ok":                         true,
		"block_candidate_job_age_ms": int(maxBlockCandidateJobAge(nil) / time.Millisecond),
	})
}

func handleAllowMultipleBlockCandidatesAdmin(w http.ResponseWriter, r *http.Request) {
	if !authorizeRuntimeAdmin(r) {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	raw := strings.TrimSpace(strings.ToLower(r.URL.Query().Get("enabled")))
	var value bool
	switch raw {
	case "1", "true", "yes", "on":
		value = true
	case "0", "false", "no", "off":
		value = false
	case "reset":
		setAllowMultipleBlockCandidatesOverride(false, false)
		publishBlockTimingControllerRuntime()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":                        true,
			"override_enabled":          false,
			"allow_multiple_block_jobs": shouldAllowMultipleBlockCandidatesPerJob(nil),
		})
		return
	default:
		http.Error(w, "invalid enabled", http.StatusBadRequest)
		return
	}
	setAllowMultipleBlockCandidatesOverride(value, true)
	publishBlockTimingControllerRuntime()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"ok":                        true,
		"override_enabled":          true,
		"allow_multiple_block_jobs": shouldAllowMultipleBlockCandidatesPerJob(nil),
	})
}
