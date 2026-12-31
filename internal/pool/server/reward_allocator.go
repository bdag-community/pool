package server

import (
	"context"
	"errors"
	"log"
	"math/big"
	"time"

	"asicPool/internal/pool/storage"
	"github.com/ethereum/go-ethereum/common"
)

type rewardAllocationStore interface {
	NextMatureRewardExcludingV1(context.Context, uint64, [][32]byte) ([32]byte, bool, error)
	AllocateObservedRewardV1(context.Context, [32]byte, *big.Int, string, common.Address, storage.MatureRewardVerifierV1) (bool, error)
}

type rewardMaturityGate interface {
	Check(context.Context) (uint64, bool, error)
}

type rewardAllocator struct {
	store       rewardAllocationStore
	gate        rewardMaturityGate
	verifier    storage.MatureRewardVerifierV1
	wallet      common.Address
	chainID     *big.Int
	backend     string
	held        map[[32]byte]time.Time
	bestEffort  bool
	sweepHeight uint64
}

func (a *rewardAllocator) step(ctx context.Context) (bool, error) {
	if a == nil || a.store == nil || a.gate == nil || a.verifier == nil || a.wallet == (common.Address{}) || a.chainID == nil {
		return false, errors.New("reward allocator unavailable")
	}
	maxHeight, ready, err := a.gate.Check(ctx)
	if err != nil || !ready {
		return false, err
	}
	now := time.Now()
	// In best-effort mode, finish a sweep of the mature queue before
	// recycling expired holds. With newest-first selection a long queue
	// can otherwise cycle through the same failed candidates forever.
	// Pin the sweep to the maturity height when the first hold was
	// encountered. Otherwise new arrivals can displace old rewards on
	// every tick. A lower maturity limit always takes effect immediately.
	if !a.bestEffort || len(a.held) == 0 || maxHeight < a.sweepHeight {
		a.sweepHeight = maxHeight
	}
	excluded := make([][32]byte, 0, len(a.held))
	retry := false
	for id, until := range a.held {
		if !now.Before(until) {
			if !a.bestEffort {
				delete(a.held, id)
				continue
			}
			retry = true
		}
		excluded = append(excluded, id)
	}
	id, found, err := a.store.NextMatureRewardExcludingV1(ctx, a.sweepHeight, excluded)
	if err == nil && !found && (retry || a.sweepHeight < maxHeight) && ctx.Err() == nil {
		a.sweepHeight = maxHeight
		excluded = excluded[:0]
		for heldID, until := range a.held {
			if now.Before(until) {
				excluded = append(excluded, heldID)
			} else {
				delete(a.held, heldID)
			}
		}
		id, found, err = a.store.NextMatureRewardExcludingV1(ctx, maxHeight, excluded)
	}
	if err != nil || !found {
		return false, err
	}
	created, err := a.store.AllocateObservedRewardV1(ctx, id, a.chainID, a.backend, a.wallet, a.verifier)
	// A single allocation exhausting its time budget must not pin the
	// sweep to that reward. A shutdown cancellation never creates a hold.
	canDefer := ctx.Err() == nil || (a.bestEffort && errors.Is(ctx.Err(), context.DeadlineExceeded))
	if err != nil && canDefer && (errors.Is(err, storage.ErrRewardEvidenceStale) || a.bestEffort) {
		if a.held == nil {
			a.held = make(map[[32]byte]time.Time)
		}
		delay := 30 * time.Second
		if errors.Is(err, storage.ErrRewardEvidenceStale) {
			delay = 5 * time.Minute
		}
		a.held[id] = now.Add(delay)
	}
	return created, err
}

func (a *rewardAllocator) run(ctx context.Context) {
	if ctx == nil {
		return
	}
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			attempt, cancel := context.WithTimeout(ctx, 20*time.Second)
			_, err := a.step(attempt)
			cancel()
			if err != nil && ctx.Err() == nil {
				log.Printf("pool reward allocation pending: %v", err)
			}
		}
	}
}
