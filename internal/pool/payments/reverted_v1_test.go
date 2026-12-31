package payments

import (
	"github.com/ethereum/go-ethereum/common"
	"math/big"
	"strings"
	"testing"
)

func TestRevertedNonceWindow(t *testing.T) {
	a := pipelinePendingV1{CreditID: 1, Nonce: 0, Hash: common.HexToHash("0x01"), Included: true, Canonical: true, Confirmations: MinimumConfirmations}
	b := a
	b.CreditID = 2
	b.Hash = common.HexToHash("0x02")
	b.Nonce = 1
	b.Successful = true
	check := func(want pipelineActionV1, mined, pending uint64, items ...pipelinePendingV1) {
		t.Helper()
		d, e := planPipelineV1(nil, mined, pending, items, pipelineWindowLimitV1)
		if d.Action != want || (want != pipelineWaitV1 && e != nil) {
			t.Fatalf("bad action %+v %v", d, e)
		}
	}
	check(pipelineRevertV1, 2, 2, a, b)
	check(pipelineWaitV1, 0, 0, a)
	check(pipelineWaitV1, 1, 2, a, b)
	a.Confirmations--
	check(pipelineWaitV1, 2, 2, a, b)
	a.Successful = true
	a.Confirmations++
	b.Successful = false
	check(pipelineConfirmV1, 2, 2, a, b)
	a.Confirmations--
	check(pipelineWaitV1, 2, 2, a, b)
	a.Held = true
	a.Included = false
	a.Canonical = false
	a.Confirmations = 0
	check(pipelineWaitV1, 0, 0, a)
}
func TestReservedBalancesAndGaps(t *testing.T) {
	mk := func(n uint64) Intent {
		return Intent{Nonce: n, Held: true, Credit: Credit{ID: int64(n) + 1, Amount: big.NewInt(113), BlockHash: strings.Repeat("a", 64), Recipient: common.HexToAddress("0x01")}}
	}
	last, reserve, err := advanceRevertsV1(nil, []Intent{mk(0), mk(1)})
	if err != nil || last == nil || *last != 1 || reserve.Int64() != 226 {
		t.Fatal(last, reserve, err)
	}
	for _, items := range [][]Intent{{mk(2)}, {mk(0), mk(2)}, {mk(0), mk(0)}, {mk(0), {}}} {
		if _, _, err := advanceRevertsV1(nil, items); err == nil {
			t.Fatal("invalid revert accepted")
		}
	}
}
