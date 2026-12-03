package server

import (
	"context"
	"errors"
	"math/big"
	"sync/atomic"
	"time"

	"asicPool/internal/pool/sharejournal"
	"asicPool/internal/pool/storage"
)

var errAccountingDatabaseUnavailable = errors.New("accounting database unavailable")

// accountingDatabaseGate prevents any accounting access until the database
// has reconnected and its journal identity and catalog have been verified.
// The embedded methods used only after a successful discovery remain guarded
// by PutUnpricedDiscoveryV1. Direct lifecycle and admin reads are guarded here.
type accountingDatabaseGate struct {
	*storage.PostgresStorage
	ready atomic.Bool
}

func (g *accountingDatabaseGate) available() bool {
	return g != nil && g.PostgresStorage != nil && g.ready.Load()
}

func (g *accountingDatabaseGate) VerifySubmissionJournalV1(ctx context.Context, chainID *big.Int, backend string) error {
	if !g.available() {
		return errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.VerifySubmissionJournalV1(ctx, chainID, backend)
}
func (g *accountingDatabaseGate) PutCandidate(ctx context.Context, candidate storage.FrozenCandidateV1, accounting storage.AcceptedAccountingIntentV1) (storage.CandidateViewV1, storage.PutDisposition, error) {
	if !g.available() {
		return storage.CandidateViewV1{}, "", errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.PutCandidate(ctx, candidate, accounting)
}
func (g *accountingDatabaseGate) DiscoverCandidateV2(ctx context.Context, candidate storage.FrozenCandidateV1, freeze func() (storage.AcceptedAccountingIntentV2, error)) (storage.CandidateViewV1, storage.PutDisposition, error) {
	if !g.available() {
		return storage.CandidateViewV1{}, "", errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.DiscoverCandidateV2(ctx, candidate, freeze)
}
func (g *accountingDatabaseGate) GetCandidate(ctx context.Context, id [32]byte) (storage.CandidateViewV1, error) {
	if !g.available() {
		return storage.CandidateViewV1{}, errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.GetCandidate(ctx, id)
}
func (g *accountingDatabaseGate) ReclaimExpiredLeases(ctx context.Context) (int64, error) {
	if !g.available() {
		return 0, errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.ReclaimExpiredLeases(ctx)
}
func (g *accountingDatabaseGate) ClaimCandidate(ctx context.Context, id [32]byte, owner [16]byte, lease time.Duration) (*storage.LeasedCandidateV1, error) {
	if !g.available() {
		return nil, errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.ClaimCandidate(ctx, id, owner, lease)
}
func (g *accountingDatabaseGate) ClaimNextDueCandidate(ctx context.Context, owner [16]byte, lease time.Duration) (*storage.LeasedCandidateV1, error) {
	if !g.available() {
		return nil, errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.ClaimNextDueCandidate(ctx, owner, lease)
}
func (g *accountingDatabaseGate) PrepareAttempt(ctx context.Context, lease storage.LeaseV1, method storage.SubmitMethod) (storage.PreparedAttemptV1, error) {
	if !g.available() {
		return storage.PreparedAttemptV1{}, errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.PrepareAttempt(ctx, lease, method)
}
func (g *accountingDatabaseGate) CompleteAttempt(ctx context.Context, lease storage.LeaseV1, id [16]byte, observation storage.RPCObservationV1, decision storage.SubmitDecisionV1) (storage.TransitionResultV1, error) {
	if !g.available() {
		return storage.TransitionResultV1{}, errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.CompleteAttempt(ctx, lease, id, observation, decision)
}
func (g *accountingDatabaseGate) VerifyAcceptedAccountingV1(ctx context.Context) error {
	if !g.available() {
		return errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.VerifyAcceptedAccountingV1(ctx)
}
func (g *accountingDatabaseGate) ApplyAcceptedAccountingV1(ctx context.Context, id [32]byte) (storage.AcceptedAccountingApplyResultV1, error) {
	if !g.available() {
		return storage.AcceptedAccountingApplyResultV1{}, errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.ApplyAcceptedAccountingV1(ctx, id)
}
func (g *accountingDatabaseGate) ReconcileAcceptedAccountingV1(ctx context.Context) (storage.AcceptedAccountingReconcileResultV1, error) {
	if !g.available() {
		return storage.AcceptedAccountingReconcileResultV1{}, errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.ReconcileAcceptedAccountingV1(ctx)
}
func (g *accountingDatabaseGate) VerifyAcceptedAccountingV2(ctx context.Context) error {
	if !g.available() {
		return errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.VerifyAcceptedAccountingV2(ctx)
}
func (g *accountingDatabaseGate) ApplyAcceptedAccountingV2(ctx context.Context, id [32]byte) (storage.AcceptedAccountingApplyResultV2, error) {
	if !g.available() {
		return storage.AcceptedAccountingApplyResultV2{}, errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.ApplyAcceptedAccountingV2(ctx, id)
}
func (g *accountingDatabaseGate) ReconcileAcceptedAccountingV2(ctx context.Context) (storage.AcceptedAccountingReconcileResultV2, error) {
	if !g.available() {
		return storage.AcceptedAccountingReconcileResultV2{}, errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.ReconcileAcceptedAccountingV2(ctx)
}

func (g *accountingDatabaseGate) AppendAcceptedShareV1(ctx context.Context, share sharejournal.Share) (int64, bool, error) {
	if !g.available() {
		return 0, false, errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.AppendAcceptedShareV1(ctx, share)
}

func (g *accountingDatabaseGate) PutUnpricedDiscoveryV1(ctx context.Context, candidate storage.FrozenCandidateV1, share *sharejournal.Share, target uint64, policy sharejournal.BoundaryPolicy, fee float64) (storage.UnpricedDiscoveryV1, storage.PutDisposition, error) {
	if !g.available() {
		return storage.UnpricedDiscoveryV1{}, "", errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.PutUnpricedDiscoveryV1(ctx, candidate, share, target, policy, fee)
}

func (g *accountingDatabaseGate) ReadSubmissionMetrics(ctx context.Context) (storage.SubmissionMetricsV1, error) {
	if !g.available() {
		return storage.SubmissionMetricsV1{}, errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.ReadSubmissionMetrics(ctx)
}

func (g *accountingDatabaseGate) AddMiner(ctx context.Context, address string) error {
	if !g.available() {
		return errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.AddMiner(ctx, address)
}
func (g *accountingDatabaseGate) AddBlock(ctx context.Context, hash string, height, reward, fees uint64) error {
	if !g.available() {
		return errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.AddBlock(ctx, hash, height, reward, fees)
}
func (g *accountingDatabaseGate) RecordBlockSubmission(ctx context.Context, submission storage.BlockSubmission) error {
	if !g.available() {
		return errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.RecordBlockSubmission(ctx, submission)
}
func (g *accountingDatabaseGate) AddCredits(ctx context.Context, hash string, credits map[string]uint64) error {
	if !g.available() {
		return errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.AddCredits(ctx, hash, credits)
}
func (g *accountingDatabaseGate) GetPendingBlocks(ctx context.Context, height uint64) ([]storage.Block, error) {
	if !g.available() {
		return nil, errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.GetPendingBlocks(ctx, height)
}
func (g *accountingDatabaseGate) GetMatureBlocks(ctx context.Context, height uint64) ([]storage.Block, error) {
	if !g.available() {
		return nil, errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.GetMatureBlocks(ctx, height)
}
func (g *accountingDatabaseGate) UpdateBlockStatus(ctx context.Context, hash, status string) error {
	if !g.available() {
		return errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.UpdateBlockStatus(ctx, hash, status)
}
func (g *accountingDatabaseGate) GetUnpaidCredits(ctx context.Context, hash string) ([]storage.Credit, error) {
	if !g.available() {
		return nil, errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.GetUnpaidCredits(ctx, hash)
}
func (g *accountingDatabaseGate) MarkCreditPaid(ctx context.Context, id int, hash string, amount *big.Int, address string) error {
	if !g.available() {
		return errAccountingDatabaseUnavailable
	}
	return g.PostgresStorage.MarkCreditPaid(ctx, id, hash, amount, address)
}
