//go:build local_pool_journal_test

package server

import (
	"asicPool/internal/pool/sharejournal"
	"context"
	"github.com/jackc/pgx/v5/pgxpool"
	"math/big"
	"net/url"
	"os"
	"testing"
	"time"
)

func TestPrivateJournalTarget(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	dsn := os.Getenv("POOL_SUBMISSION_JOURNAL_TEST_DATABASE_URL")
	u, e := url.Parse(dsn)
	if e != nil || u.Hostname() != "127.0.0.1" || u.Path != "/pool_submission_journal_test_local" || u.Port() == "" {
		t.Fatal("disposable journal test database required")
	}
	db, e := pgxpool.New(ctx, dsn)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	j, e := sharejournal.New(db)
	if e != nil {
		t.Fatal(e)
	}
	want := new(big.Int).Lsh(big.NewInt(65535), 208)
	// Synthetic decision boundaries only. No Stratum network, miners or payments.
	for _, delta := range []int64{1, 0, -1} {
		h := new(big.Int).Add(want, big.NewInt(delta))
		if !meetsShareTarget(h, 1) {
			continue
		}
		work, err := acceptedShareWork(1)
		if err != nil {
			t.Fatal(err)
		}
		s := sharejournal.Share{Miner: "0x0000000000000000000000000000000000000001", Work: work}
		h.FillBytes(s.ID[:])
		id, created, err := j.Append(ctx, s)
		if err != nil || !created {
			t.Fatal("missing accepted entry", err)
		}
		again, created, err := j.Append(ctx, s)
		if err != nil || created || id != again {
			t.Fatal("non-idempotent retry", err)
		}
	}
	// Reconnect on an independent pool before reading the two durable rows.
	db.Close()
	db, e = pgxpool.New(ctx, dsn)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	var n, w int64
	if e = db.QueryRow(ctx, "SELECT count(*),coalesce(sum(work),0)::bigint FROM pool_share_journal_v1.shares").Scan(&n, &w); e != nil || n != 2 || w != 2_000_000_000 {
		t.Fatalf("rows %d work %d err %v", n, w, e)
	}
}
