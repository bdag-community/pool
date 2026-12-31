package payments

import (
	"context"
	"errors"
	"fmt"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"math"
	"math/big"
	"strconv"
)

// Reverts consume a nonce but do not pay a credit. Keep the signed intent and
// its append-only hold event. No schema change, release of funds, or retry.
const revertPrefixV1 = "canonical revert v1:"
const legacyRevertV1 = "canonical transaction reverted; credit remains unpaid"

func revertReasonV1(r *types.Receipt) string {
	return fmt.Sprintf("%s%d:%s", revertPrefixV1, r.BlockNumber.Uint64(), r.BlockHash.Hex())
}

type revertedFenceV1 interface {
	revertedIntents(context.Context) ([]Intent, error)
	setReverified([]int64)
}

func (f *walletScopedFence) revertedIntents(ctx context.Context) ([]Intent, error) {
	return f.raw.revertedIntents(ctx)
}
func (f *walletScopedFence) setReverified(ids []int64) { f.raw.setReverified(ids) }
func (f *postgresFence) setReverified(ids []int64)     { f.verifiedReverts = append([]int64{}, ids...) }

func (f *postgresFence) revertedIntents(ctx context.Context) ([]Intent, error) {
	if err := f.live(); err != nil {
		return nil, err
	}
	rows, err := f.conn.Query(ctx, `SELECT `+intentColumns+` FROM pool_payments_v1.intents i
 WHERE chain_id=$1::numeric AND sender=$2 AND state='held' AND starts_with(hold_reason,$3)
 ORDER BY nonce`, strconv.FormatUint(f.wallet.ChainID, 10), f.wallet.Sender[:], revertPrefixV1)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Intent
	for rows.Next() {
		p, _, err := readIntent(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *p)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()
	for _, p := range out {
		var ok bool
		err = f.conn.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM public.credits c
   JOIN pool_payments_v1.events e ON c.id=e.credit_id AND e.kind='held' AND e.detail=$2
   WHERE c.id=$1 AND c.is_paid=FALSE AND c.block_hash=$3 AND c.amount=$4::numeric
   AND lower(c.miner_address)=lower($5) AND NOT EXISTS(SELECT 1 FROM public.payouts WHERE tx_hash=$6))`,
			p.Credit.ID, p.holdReason, p.Credit.BlockHash, p.Credit.Amount.String(), p.Credit.Recipient.Hex(), p.Hash.Hex()).Scan(&ok)
		if err != nil || !ok {
			return nil, errors.New("unpaid revert does not match its credit and hold event")
		}
	}
	return out, nil
}

// A saved hold is never evidence of finality. Recheck receipt, canonical
// block, depth and signed identity under the same wallet fence on every
// pass, then recheck again immediately before action. Any drift stops here.
func (e *Engine) verifyReverted(ctx context.Context, items []Intent, head *types.Header) error {
	if len(items) == 0 {
		return nil
	}
	if head == nil || head.Number == nil || !head.Number.IsUint64() {
		return errors.New("missing head for reverted payments")
	}
	for _, p := range items {
		if !p.Held || p.Wallet != e.Wallet || ValidateIntent(p) != nil {
			return errors.New("invalid reverted payment identity")
		}
		r, err := e.Network.Receipt(ctx, p.Hash)
		if err != nil || r == nil || r.TxHash != p.Hash || r.Status != types.ReceiptStatusFailed || len(r.PostState) != 0 || r.BlockNumber == nil || !r.BlockNumber.IsUint64() || r.BlockHash == (common.Hash{}) || p.holdReason != revertReasonV1(r) || r.BlockNumber.Cmp(head.Number) > 0 || head.Number.Uint64()-r.BlockNumber.Uint64() < MinimumConfirmations-1 {
			return errors.New("reverted payment evidence missing, shallow or changed")
		}
		block, err := e.Network.Header(ctx, r.BlockNumber)
		if err != nil || block == nil || block.Number == nil || block.Number.Cmp(r.BlockNumber) != 0 || block.Hash() != r.BlockHash {
			return errors.New("reverted payment is no longer canonical")
		}
	}
	return nil
}

func advanceRevertsV1(last *uint64, items []Intent) (*uint64, *big.Int, error) {
	reserve := new(big.Int)
	for i, p := range items {
		if !p.Held || validateCredit(p.Credit) != nil || (i > 0 && items[i-1].Nonce >= p.Nonce) {
			return nil, nil, errors.New("unordered or invalid reverted credit")
		}
		reserve.Add(reserve, p.Credit.Amount)
		if last != nil && p.Nonce <= *last {
			continue
		}
		if (last == nil && p.Nonce != 0) || (last != nil && (*last == math.MaxUint64 || p.Nonce != *last+1)) {
			return nil, nil, errors.New("gap before consumed revert nonce")
		}
		last = &items[i].Nonce
	}
	return last, reserve, nil
}
