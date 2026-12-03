package server

import (
	"errors"
	"testing"
)

func TestStartupAccountingFailureDefaultsToContinue(t *testing.T) {
	t.Setenv("POOL_ACCOUNTING_BEST_EFFORT", "")
	if err := tolerateStartupAccountingFailure("audit", errors.New("unresolved allocation")); err != nil {
		t.Fatalf("best-effort startup blocked: %v", err)
	}
}

func TestStartupAccountingFailureStrictMode(t *testing.T) {
	t.Setenv("POOL_ACCOUNTING_BEST_EFFORT", "0")
	cause := errors.New("unresolved allocation")
	if err := tolerateStartupAccountingFailure("audit", cause); !errors.Is(err, cause) {
		t.Fatalf("strict startup error = %v", err)
	}
}
