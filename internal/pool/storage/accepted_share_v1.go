package storage

import (
	"context"
	"errors"

	"asicPool/internal/pool/sharejournal"
)

// AppendAcceptedShareV1 records a share after the submitter has checked its
// proof, target, and authorized miner. The returned sequence is durable only
// when err is nil; a failed commit acknowledgement must be retried with the
// same share identity and inputs.
func (s *PostgresStorage) AppendAcceptedShareV1(ctx context.Context, share sharejournal.Share) (int64, bool, error) {
	if s == nil || s.pool == nil {
		return 0, false, errors.New("accepted share database unavailable")
	}
	journal, err := sharejournal.New(s.pool)
	if err != nil {
		return 0, false, err
	}
	return journal.Append(ctx, share)
}

// VerifyShareJournalCatalogV1 checks the reviewed share and discovery schema
// before an unavailable accounting database is allowed to record new work.
func (s *PostgresStorage) VerifyShareJournalCatalogV1(ctx context.Context) error {
	if s == nil || s.pool == nil || ctx == nil || ctx.Err() != nil {
		return errors.New("accepted share database unavailable")
	}
	return sharejournal.VerifyCatalog(ctx, s.pool)
}
