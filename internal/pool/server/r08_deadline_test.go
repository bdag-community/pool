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

type r08DeadlineQueue struct{ *r08Frontier }

func (q *r08DeadlineQueue) AllocateObservedRewardV1(ctx context.Context, id [32]byte, chain *big.Int, backend string, wallet common.Address, v storage.MatureRewardVerifierV1) (bool, error) {
	if id[0] == 1 && !q.verified[1] {
		q.attempts = append(q.attempts, 1)
		<-ctx.Done()
		return false, ctx.Err()
	}
	return q.r08Frontier.AllocateObservedRewardV1(ctx, id, chain, backend, wallet, v)
}

func TestOrdinarySyncR08AllocationDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := &r08DeadlineQueue{&r08Frontier{t: t, mature: 2, verified: map[byte]bool{3: true}, pending: errors.New("attribution pending")}}
		a := &rewardAllocator{store: q, gate: q, verifier: allocatorTestVerifier{}, wallet: common.HexToAddress("0x1234"), chainID: big.NewInt(1404), backend: "node", bestEffort: true}
		step := func() error {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			_, err := a.step(ctx)
			return err
		}
		if err := step(); !errors.Is(err, q.pending) {
			t.Fatalf("hold first: %v", err)
		}
		q.mature = 3
		if err := step(); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("second candidate: %v", err)
		}
		if err := step(); err != nil || !slices.Equal(q.posted, []byte{3}) {
			t.Fatalf("unrelated credit after deadline: posted=%v err=%v", q.posted, err)
		}
		q.verified[1] = true
		time.Sleep(31 * time.Second)
		for range 3 {
			step()
		}
		if !slices.Equal(q.posted, []byte{3, 1}) {
			t.Fatalf("timed out credit could not recover once: %v", q.posted)
		}
	})
}
