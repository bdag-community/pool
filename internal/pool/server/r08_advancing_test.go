//go:build go1.25

package server

import (
	"context"
	"errors"
	"math/big"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"asicPool/internal/pool/storage"
	"github.com/ethereum/go-ethereum/common"
)

// One observation per height. Higher observations stay in the store even
// when maturity recedes, so an old upper bound cannot silently pass.
type r08Frontier struct {
	t        *testing.T
	mature   uint64
	verified map[byte]bool
	pending  error
	attempts []byte
	posted   []byte
}

func (q *r08Frontier) Check(context.Context) (uint64, bool, error) {
	return q.mature, true, nil
}

func (q *r08Frontier) NextMatureRewardExcludingV1(_ context.Context, maxHeight uint64, excluded [][32]byte) ([32]byte, bool, error) {
	if maxHeight > q.mature {
		q.t.Fatalf("selection ceiling %d exceeds current maturity %d", maxHeight, q.mature)
	}
	// Match the database's descending native height, exclusion list and
	// absence of a committed allocation. Each height has a distinct ID.
	for h := maxHeight; h > 0; h-- {
		id := [32]byte{byte(h)}
		if !slices.Contains(excluded, id) && !slices.Contains(q.posted, id[0]) {
			return id, true, nil
		}
	}
	return [32]byte{}, false, nil
}

func (q *r08Frontier) AllocateObservedRewardV1(_ context.Context, id [32]byte, _ *big.Int, _ string, _ common.Address, _ storage.MatureRewardVerifierV1) (bool, error) {
	h := id[0]
	if h == 0 || uint64(h) > q.mature {
		q.t.Fatalf("attempt above maturity: height=%d maturity=%d", h, q.mature)
	}
	q.attempts = append(q.attempts, h)
	if !q.verified[h] {
		return false, q.pending
	}
	q.posted = append(q.posted, h)
	return true, nil
}

func r08AdvancingFixture(t *testing.T) (*r08Frontier, func(uint64)) {
	t.Helper()
	q := &r08Frontier{t: t, verified: map[byte]bool{1: true}, pending: errors.New("reward attribution unresolved")}
	a := &rewardAllocator{
		store: q, gate: q, verifier: allocatorTestVerifier{}, wallet: common.HexToAddress("0x1234"),
		chainID: big.NewInt(1404), backend: "node", bestEffort: true,
	}
	return q, func(height uint64) {
		t.Helper()
		time.Sleep(5 * time.Second)
		q.mature = height
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if _, err := a.step(ctx); err != nil && !errors.Is(err, q.pending) {
			t.Fatal(err)
		}
	}
}

func TestOrdinarySyncR08AdvancingMaturity(t *testing.T) {
	t.Run("continuous", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			q, tick := r08AdvancingFixture(t)
			// A newer disputed observation matures on every production tick.
			// Height 1 is independently attributable from the beginning.
			for h := uint64(2); h <= 61; h++ {
				if h == 14 {
					if !slices.Contains(q.attempts, byte(2)) {
						t.Fatalf("fixture did not exercise a prior hold at height 2: %v", q.attempts)
					}
					q.verified[2] = true
				}
				tick(h)
			}
			slices.Sort(q.posted)
			if !slices.Equal(q.posted, []byte{1, 2}) {
				t.Fatalf("60 advancing ticks: attempts=%v posted=%v want verified 1 and resolved 2 exactly once", q.attempts, q.posted)
			}
		})
	})
	t.Run("regression", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			q, tick := r08AdvancingFixture(t)
			tick(6)
			// Both a new attributable candidate and a previously held one
			// are above the regressed gate, including after the hold expires.
			q.verified[5], q.verified[6] = true, true
			for range 9 {
				tick(1)
			}
			if !slices.Equal(q.posted, []byte{1}) {
				t.Fatalf("during regression posted=%v want only 1", q.posted)
			}
			for range 18 {
				tick(6)
			}
			slices.Sort(q.posted)
			if !slices.Equal(q.posted, []byte{1, 5, 6}) {
				t.Fatalf("after maturity recovered posted=%v want exactly 1, 5 and 6", q.posted)
			}
		})
	})
}
