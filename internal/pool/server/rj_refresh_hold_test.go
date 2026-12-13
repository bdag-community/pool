package server

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// Frequent invalidated-job retries must not manufacture new node responses.
// The node can be ready to build long before it has a template to submit.
func TestCleanRefreshLocalPauseDoesNotRenewReadinessHold(t *testing.T) {
	for _, source := range []string{"template-refresh", "template-fetch"} {
		t.Run(source, func(t *testing.T) {
			resetCleanTemplateRefreshTestState(t)
			resetRouterTestState(t)
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprint(w, blockTemplateRPCResponse(123, "0xabc"))
			}))
			defer srv.Close()
			r, err := newTestRPCRouterFromConfig(t, Config{RPCURL: srv.URL, RPCRouterNodeHealthEnabled: true})
			if err != nil {
				t.Fatal(err)
			}
			activeRPCRouter = r
			b := r.selectedBackend()
			b.gbtClient = srv.Client()
			req := cleanTemplateRefreshRequest{reason: "stale-job", backendName: b.name}
			syncing := fmt.Errorf("node is syncing")
			if source == "template-refresh" {
				handleCleanTemplateRefreshFetchError(req, syncing)
			} else {
				if !recordTemplateFetchReadinessHold(r, b, syncing) {
					t.Fatal("expected real node failure to pause template fetches")
				}
			}
			original := b.snapshotState()
			if held, _ := submitReadinessHoldActive(original, time.Now()); !held {
				t.Fatal("missing initial hold")
			}
			for i := 0; i < 4; i++ {
				if err := guardTemplateSubscription(r, b); err == nil {
					t.Fatal("WS request allowed during hold")
				}
				tpl, err := getUncachedRefreshBlockTemplate()
				if tpl != nil || err == nil || calls.Load() != 0 {
					t.Fatalf("attempt %d bypassed hold, calls %d", i, calls.Load())
				}
				handleCleanTemplateRefreshFetchError(req, fmt.Errorf("refresh retry: %w", err))
				now := b.snapshotState()
				if now.submitReadinessHoldUntil != original.submitReadinessHoldUntil || now.submitReadinessHoldReason != original.submitReadinessHoldReason {
					t.Fatalf("local pause moved %s deadline by %v and changed reason to %s without contacting the node", source, now.submitReadinessHoldUntil.Sub(original.submitReadinessHoldUntil), now.submitReadinessHoldReason)
				}
			}
			// Advance only the hold clock. Health, ancestry and submission checks
			// still run through the normal router.
			b.mu.Lock()
			b.state.submitReadinessHoldUntil = time.Now().Add(-time.Second)
			b.mu.Unlock()
			r.recordNodeTemplateHealth(b, &nodeTemplateHealthResult{ReasonCode: "node_syncing", GetBlockTemplateReady: boolPtr(false), GetBlockTemplateReasonCode: "node_syncing"}, time.Millisecond)
			waitForCleanRefreshIdle(t)
			waitForCleanRefreshWorkersIdle(t)
			if guardTemplateFetch(r, b) == nil || guardTemplateSubscription(r, b) == nil {
				t.Fatal("unready node allowed after hold expired")
			}
			r.recordNodeTemplateHealth(b, &nodeTemplateHealthResult{ReasonCode: "template_unavailable", GetBlockTemplateReady: boolPtr(true), GetBlockTemplateReasonCode: "ok", ChainCurrent: true, P2PMiningFresh: true, P2PFreshConsensusPeerCount: 22, P2PConsensusPeerCount: 22}, time.Millisecond)
			if _, ok := cachedBlockTemplate(b.name); ok || b.snapshotState().nodeHealthSubmitReady || calls.Load() != 0 {
				t.Fatal("recovery readiness must not create cached work, submit readiness or an early call")
			}
			if err := guardTemplateSubscription(r, b); err != nil {
				t.Fatalf("WS did not recover: %v", err)
			}
			tpl, err := getUncachedRefreshBlockTemplate()
			if err != nil || tpl == nil || calls.Load() != 1 {
				t.Fatalf("wanted exactly one fresh HTTP fetch upon recovery, calls %d, err %v", calls.Load(), err)
			}
		})
	}
}
