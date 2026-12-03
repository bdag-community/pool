package server

import (
	"context"
	"errors"
	"testing"

	"asicPool/internal/pool/sharejournal"
	"asicPool/internal/pool/storage"
)

func TestAccountingDatabaseGateFailsClosedBeforeVerification(t *testing.T) {
	gate := &accountingDatabaseGate{PostgresStorage: &storage.PostgresStorage{}}
	ctx := context.Background()
	if _, _, err := gate.AppendAcceptedShareV1(ctx, sharejournal.Share{}); !errors.Is(err, errAccountingDatabaseUnavailable) {
		t.Fatalf("share error = %v", err)
	}
	if _, _, err := gate.PutUnpricedDiscoveryV1(ctx, storage.FrozenCandidateV1{}, nil, 0, sharejournal.PartialShare, 0); !errors.Is(err, errAccountingDatabaseUnavailable) {
		t.Fatalf("discovery error = %v", err)
	}
	if _, err := gate.ReadSubmissionMetrics(ctx); !errors.Is(err, errAccountingDatabaseUnavailable) {
		t.Fatalf("metrics error = %v", err)
	}
	if _, _, err := gate.DiscoverCandidateV2(ctx, storage.FrozenCandidateV1{}, nil); !errors.Is(err, errAccountingDatabaseUnavailable) {
		t.Fatalf("wide discovery error = %v", err)
	}
	if _, err := gate.ReclaimExpiredLeases(ctx); !errors.Is(err, errAccountingDatabaseUnavailable) {
		t.Fatalf("lease recovery error = %v", err)
	}
	if _, err := gate.ReconcileAcceptedAccountingV2(ctx); !errors.Is(err, errAccountingDatabaseUnavailable) {
		t.Fatalf("accounting reconciliation error = %v", err)
	}
	if err := gate.AddMiner(ctx, "invalid"); !errors.Is(err, errAccountingDatabaseUnavailable) {
		t.Fatalf("miner error = %v", err)
	}
	if _, err := gate.GetPendingBlocks(ctx, 0); !errors.Is(err, errAccountingDatabaseUnavailable) {
		t.Fatalf("pending blocks error = %v", err)
	}
}
