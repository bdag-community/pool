package server

import (
	"context"
	"errors"
	"math/big"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"asicPool/internal/pool/storage"
)

func TestDeferredRewardRuntimeKeepsShareRecordingAndWallet(t *testing.T) {
	withPoolCoinbase(t, testPoolCoinbase)
	cfg := Config{RewardIPCPath: filepath.Join(t.TempDir(), "reward.sock"), RPCURL: "http://127.0.0.1:1", RewardEVMRPCURL: "http://127.0.0.1:2", PPLNSTargetWork: 1000}
	pg := &storage.PostgresStorage{}
	runtime, err := newDeferredRewardRuntime(cfg, pg, big.NewInt(1404), "node")
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.close()
	if runtime.accounting == nil || runtime.accounting.journal != pg || runtime.wallet.Hex() != testPoolCoinbase || runtime.collector != nil || runtime.allocator != nil {
		t.Fatalf("unsafe deferred reward runtime: %+v", runtime)
	}
	if _, err := newDeferredRewardRuntime(cfg, pg, big.NewInt(1), "node"); err == nil {
		t.Fatal("deferred reward runtime accepted the wrong chain")
	}
}

func TestDeferredRewardRecoveryRetriesAndCloses(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ready, closed := make(chan struct{}), make(chan struct{})
	var attempts atomic.Int32
	go retryRewardRecovery(ctx, time.Millisecond, func() (func(), error) {
		if attempts.Add(1) == 1 {
			return nil, errors.New("unavailable")
		}
		close(ready)
		return func() { close(closed) }, nil
	})
	select {
	case <-ready:
	case <-time.After(time.Second):
		t.Fatal("reward recovery did not retry")
	}
	cancel()
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("recovered reward runtime did not close")
	}
}

func TestDeferredRewardChainIdentityDoesNotHideMismatch(t *testing.T) {
	if err := verifyRewardEVMChainIdentity(0, errors.New("timeout")); !errors.Is(err, errRewardEvidenceUnavailable) {
		t.Fatalf("unavailable RPC error = %v", err)
	}
	if err := verifyRewardEVMChainIdentity(1, nil); err == nil || errors.Is(err, errRewardEvidenceUnavailable) {
		t.Fatalf("wrong chain must be a hard mismatch: %v", err)
	}
	if err := verifyRewardEVMChainIdentity(1404, nil); err != nil {
		t.Fatalf("correct chain rejected: %v", err)
	}
}
