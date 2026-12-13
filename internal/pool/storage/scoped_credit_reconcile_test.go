package storage

import (
	"context"
	"crypto/sha256"
	"math/big"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
)

func TestScopedReconcileKeepsDisputeAndPostsIndependentCredit(t *testing.T) {
	mustPass := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	s := acceptedAccountingJournal(t)
	applyWideAccountingMigration(t, s)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	disputed, original := acceptedAccountingV2Receipt(t, s)
	independent := secondUnpricedCandidate(t)
	independent.SharePowHash = [32]byte{0x7a}
	payload, encErr := encodeFrozenCandidateJournalV1(independent)
	mustPass(encErr)
	independent.FrozenPayload = payload
	independent.FrozenDigest = sha256.Sum256(payload)
	if disputed.SharePowHash == independent.SharePowHash {
		t.Fatal("fixture work is not distinct")
	}
	intent := wideAccountingIntentV2(t, independent)
	_, disposition, err := s.PutCandidateV2(ctx, independent, intent)
	mustPass(err)
	if disposition != PutDispositionInserted {
		t.Fatal(disposition)
	}
	lease, err := s.ClaimCandidate(ctx, independent.CandidateID, [16]byte{3}, time.Minute)
	mustPass(err)
	if lease == nil {
		t.Fatal("missing lease")
	}
	attempt, err := s.PrepareAttempt(ctx, lease.Lease, SubmitMethodV2)
	mustPass(err)
	_, err = s.CompleteAttempt(ctx, lease.Lease, attempt.AttemptID, acceptedObservation(independent), SubmitDecisionAcceptedFinal)
	mustPass(err)
	tx, err := s.pool.Begin(ctx)
	mustPass(err)
	mustPass(insertAcceptedAccountingConflictTxV1(ctx, tx, disputed.CandidateID, "applied_effect_drift", original.IntentDigest[:], original.IntentDigest[:], "fixture requires operator review"))
	mustPass(tx.Commit(ctx))

	_, err = s.ApplyAcceptedAccountingV2(ctx, independent.CandidateID)
	if err == nil {
		t.Fatal("strict mode changed")
	}
	s.SetBestEffortAccounting(true)
	mustPass(s.VerifyAccountingCatalogForMining(ctx))
	wallet := common.HexToAddress("0x1234")
	result, err := s.ReconcileAcceptedAccountingV2(ctx)
	mustPass(err)
	if result.Applied != 1 {
		t.Fatal(result)
	}
	again, err := s.ReconcileAccountingWithUnpricedV1(ctx, big.NewInt(1404), "node", wallet)
	mustPass(err)
	if again.Applied != 0 {
		t.Fatal(again)
	}
	_, err = s.ApplyAcceptedAccountingV2(ctx, disputed.CandidateID)
	if err == nil {
		t.Fatal("disputed credit unexpectedly posted")
	}
	var disputes, effects, pricedLines, disputedLines int
	mustPass(s.pool.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM accepted_block_accounting_conflicts_v1),
		(SELECT count(*) FROM accepted_block_accounting_effects_v1),
		(SELECT count(*) FROM credits WHERE block_hash=encode($1::bytea,'hex')),
		(SELECT count(*) FROM credits WHERE block_hash=encode($2::bytea,'hex'))`, independent.SharePowHash[:], disputed.SharePowHash[:]).Scan(&disputes, &effects, &pricedLines, &disputedLines))
	if disputes != 1 || effects != 1 || pricedLines != len(intent.CreditLines) || disputedLines != 0 {
		t.Fatalf("disputes=%d effects=%d independent_credit_lines=%d disputed_credit_lines=%d", disputes, effects, pricedLines, disputedLines)
	}
}
