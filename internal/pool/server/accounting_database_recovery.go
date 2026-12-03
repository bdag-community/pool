package server

import (
	"context"
	"errors"
	"log"
	"math/big"
	"strings"
	"time"

	"asicPool/internal/pool/storage"
)

// Reconnect without stopping mining. The gate opens only after journal
// identity, catalog and lease recovery are verified. No credits are invented.
func startAccountingDatabaseRecovery(cfg Config, pg *storage.PostgresStorage, gate *accountingDatabaseGate, chainID *big.Int, backend string, reconciler *submissionReconciler, consumer *acceptedAccountingConsumer, stop <-chan struct{}) <-chan struct{} {
	return startAccountingDatabaseRecoveryInterval(cfg, pg, gate, chainID, backend, reconciler, consumer, stop, 15*time.Second)
}

func startAccountingDatabaseRecoveryInterval(cfg Config, pg *storage.PostgresStorage, gate *accountingDatabaseGate, chainID *big.Int, backend string, reconciler *submissionReconciler, consumer *acceptedAccountingConsumer, stop <-chan struct{}, interval time.Duration) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go func() {
			select {
			case <-stop:
				cancel()
			case <-ctx.Done():
			}
		}()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			if strings.TrimSpace(cfg.PGURL) == "" {
				continue
			}
			pg.Close()
			attempt, finish := context.WithTimeout(ctx, 30*time.Second)
			err := pg.Connect(attempt)
			if err == nil {
				err = pg.VerifySubmissionJournalV1(attempt, chainID, backend)
			}
			if err == nil {
				err = pg.VerifyShareJournalCatalogV1(attempt)
			}
			if err == nil {
				_, err = pg.ReclaimExpiredLeases(attempt)
			}
			finish()
			if err != nil {
				pg.Close()
				continue
			}
			reward, err := newRewardRuntimeWithContext(ctx, cfg, pg, chainID, backend)
			if errors.Is(err, errRewardEvidenceUnavailable) {
				reward, err = newDeferredRewardRuntime(cfg, pg, chainID, backend)
			}
			if err != nil {
				pg.Close()
				continue
			}
			if ctx.Err() != nil {
				if reward != nil {
					reward.close()
				}
				pg.Close()
				return
			}
			if reward != nil {
				wallet := reward.wallet
				consumer.reconcileOverride = func(ctx context.Context) (storage.AcceptedAccountingReconcileResultV2, error) {
					return pg.ReconcileAccountingWithUnpricedV1(ctx, chainID, backend, wallet)
				}
			}
			// Start recovery workers before making the verified store available
			// to submissions. Shutdown joins this goroutine before closing pg.
			reconciler.start()
			consumer.start()
			if reward != nil {
				reward.start()
			}
			gate.ready.Store(true)
			log.Print("[ACCOUNTING] database reconnected and journal identity verified; recording resumed")
			<-ctx.Done()
			gate.ready.Store(false)
			reconciler.wait()
			consumer.wait()
			if reward != nil {
				reward.close()
			}
			return
		}
	}()
	return done
}
