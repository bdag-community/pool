package storage

import (
	"context"
	"errors"
	"math/big"

	"github.com/ethereum/go-ethereum/common"
	"github.com/jackc/pgx/v5"
)

// ReconcileAccountingWithUnpricedV1 applies only pre-existing accounting
// intents. It leaves accepted unpriced discoveries untouched until a separate
// reward and finality protocol has established their monetary value. This is
// not payout authorization and must not be wired into production yet.
func (s *PostgresStorage) ReconcileAccountingWithUnpricedV1(ctx context.Context, chainID *big.Int, backendID string, wallet common.Address) (AcceptedAccountingReconcileResultV2, error) {
	var result AcceptedAccountingReconcileResultV2
	if s == nil || s.pool == nil || ctx == nil || ctx.Err() != nil || wallet == (common.Address{}) {
		return result, errors.New("combined accounting reconciliation inputs unavailable")
	}
	if _, ok := ctx.Deadline(); !ok {
		return result, errors.New("combined accounting reconciliation requires a deadline")
	}
	if err := validateJournalIdentity(chainID, backendID); err != nil {
		return result, err
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return result, err
	}
	defer rollbackUnpricedTx(tx)
	if s.bestEffortAccounting.Load() {
		// This lane sees immutable, priced intents only. Unpriced rewards remain
		// in their separate durable journal and are not allocated here.
		return s.reconcileIndependentPricedReceiptsV1(ctx, tx, chainID, backendID)
	}
	if err = s.verifyUnpricedWorkTxV1(ctx, tx, chainID, backendID, wallet); err != nil {
		return result, err
	}
	if _, err = tx.Exec(ctx, `SET LOCAL search_path=public`); err != nil {
		return result, err
	}
	if err = s.verifyAcceptedAccountingV2Tx(ctx, tx, nil, true); err != nil {
		return result, err
	}
	rows, err := tx.Query(ctx, `SELECT r.candidate_id FROM accepted_block_submission_receipts_v1 r JOIN accepted_block_accounting_intents_v1 i USING(candidate_id) LEFT JOIN accepted_block_accounting_effects_v1 e USING(candidate_id) WHERE e.candidate_id IS NULL ORDER BY r.accepted_at,r.candidate_id LIMIT $1`, maxAccountingReconcileV1+1)
	if err != nil {
		return result, err
	}
	var pending [][32]byte
	for rows.Next() {
		var raw []byte
		if err = rows.Scan(&raw); err != nil {
			break
		}
		if len(raw) != 32 {
			err = errors.New("invalid accounting candidate")
			break
		}
		var id [32]byte
		copy(id[:], raw)
		pending = append(pending, id)
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return result, err
	}
	// Do not change any monetary row if the snapshot exceeds our bound.
	if len(pending) > maxAccountingReconcileV1 {
		return result, errors.New("accepted accounting reconciliation bound exceeded")
	}
	if err = tx.Rollback(ctx); err != nil {
		return result, err
	}
	for _, id := range pending {
		applied, err := s.ApplyAcceptedAccountingV2(ctx, id)
		if err != nil {
			return result, err
		}
		if applied.Applied {
			result.Applied++
		}
	}
	return result, nil
}

// reconcileIndependentPricedReceiptsV1 retains disputes and never guesses an
// allocation. Rechecks each selected receipt and the dispute guard inside Apply.
func (s *PostgresStorage) reconcileIndependentPricedReceiptsV1(ctx context.Context, tx pgx.Tx, chainID *big.Int, backendID string) (AcceptedAccountingReconcileResultV2, error) {
	var out AcceptedAccountingReconcileResultV2
	if _, err := tx.Exec(ctx, `SET LOCAL search_path=public`); err != nil {
		return out, err
	}
	if err := verifyJournalCatalogV1(ctx, tx); err != nil {
		return out, err
	}
	if err := verifyAcceptedAccountingCatalogV2(ctx, tx); err != nil {
		return out, err
	}
	var chain *string
	if chainID != nil {
		text := chainID.String()
		chain = &text
	}
	rows, err := tx.Query(ctx, `SELECT r.candidate_id FROM accepted_block_submission_receipts_v1 r
	JOIN block_submission_candidates_v1 c USING(candidate_id)
	JOIN accepted_block_accounting_intents_v1 i USING(candidate_id)
	LEFT JOIN accepted_block_accounting_effects_v1 e USING(candidate_id)
	WHERE e.candidate_id IS NULL AND ($1::numeric IS NULL OR (c.chain_id=$1::numeric AND c.backend_id=$2))
	AND NOT EXISTS (SELECT 1 FROM accepted_block_accounting_conflicts_v1 f JOIN block_submission_candidates_v1 disputed USING(candidate_id) WHERE f.candidate_id=c.candidate_id OR disputed.share_pow_hash=c.share_pow_hash)
	AND NOT EXISTS (SELECT 1 FROM block_submission_conflicts_v1 f WHERE f.candidate_id=c.candidate_id)
	ORDER BY r.accepted_at,r.candidate_id LIMIT $3`, chain, backendID, maxAccountingReconcileV1)
	if err != nil {
		return out, err
	}
	var ids [][32]byte
	for rows.Next() {
		var raw []byte
		if err = rows.Scan(&raw); err != nil {
			break
		}
		if len(raw) != 32 {
			err = errors.New("invalid priced receipt identity")
			break
		}
		var id [32]byte
		copy(id[:], raw)
		ids = append(ids, id)
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return out, err
	}
	if err = tx.Rollback(ctx); err != nil {
		return out, err
	}
	var candidateErrors error
	for _, id := range ids {
		if err = ctx.Err(); err != nil {
			return out, errors.Join(candidateErrors, err)
		}
		applied, applyErr := s.ApplyAcceptedAccountingV2(ctx, id)
		if applyErr != nil {
			candidateErrors = errors.Join(candidateErrors, applyErr)
			continue
		}
		if applied.Applied {
			out.Applied++
		}
	}
	return out, candidateErrors
}
