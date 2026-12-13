//go:build go1.25

package server

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"asicPool/internal/pool/storage"
	"github.com/ethereum/go-ethereum/common"
)

// allocatorTestStore already selects the first nonexcluded ID. Give it the
// order from reward_pending_v1.go (descending height, then candidate ID) and
// retire successful entries as the real allocations join does.
type r08MatureQueue struct {
	allocatorTestStore
	posted []byte
}

func (s *r08MatureQueue) AllocateObservedRewardV1(ctx context.Context, id [32]byte, chain *big.Int, backend string, wallet common.Address, v storage.MatureRewardVerifierV1) (bool, error) {
	made, err := s.allocatorTestStore.AllocateObservedRewardV1(ctx, id, chain, backend, wallet, v)
	if made && err == nil {
		s.posted = append(s.posted, id[0])
		s.ids = slices.DeleteFunc(s.ids, func(other [32]byte) bool { return other == id })
	}
	return made, err
}

func TestOrdinarySyncR08MatureBacklog(t *testing.T) {
	for _, held := range []byte{1, 8} {
		t.Run(fmt.Sprintf("held_%d", held), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				q := new(r08MatureQueue)
				q.fault = make(map[[32]byte]error)
				// Each newer mature reward lacks attribution. The last has
				// independently verifiable work. No database or RPC is used.
				oldest := held + 1
				for i := byte(1); i <= oldest; i++ {
					id := [32]byte{i}
					q.ids = append(q.ids, id)
					if i != oldest {
						q.fault[id] = errors.New("reward attribution unresolved")
					}
				}
				a := &rewardAllocator{
					store: q, gate: allocatorTestGate{}, verifier: allocatorTestVerifier{},
					wallet: common.HexToAddress("0x1234"), chainID: big.NewInt(1404), backend: "node", bestEffort: true,
				}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				go a.run(ctx)
				synctest.Wait()

				// Exercise the real five-second ticker and retry clock for
				// 18 opportunities, twice the size of the larger queue.
				time.Sleep(91 * time.Second)
				synctest.Wait()
				if !slices.Equal(q.posted, []byte{oldest}) {
					var trace []byte
					for _, id := range q.attempts {
						trace = append(trace, id[0])
					}
					t.Fatalf("mature attempts=%v posted=%v want only older verified reward %d", trace, q.posted, oldest)
				}
				// Resolve the deepest held reward. A permanent skip or repeated
				// retries of only the first six would lose this credit.
				if !slices.Contains(q.attempts, [32]byte{held}) {
					t.Fatalf("held candidate %d never reached the allocator", held)
				}
				delete(q.fault, [32]byte{held})
				time.Sleep(90 * time.Second)
				synctest.Wait()
				if !slices.Equal(q.posted, []byte{oldest, held}) || len(q.ids) != int(held)-1 {
					t.Fatalf("after attribution resolved: posted=%v remaining=%d", q.posted, len(q.ids))
				}
			})
		})
	}
}
