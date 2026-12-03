package server

import (
	"context"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"asicPool/internal/pool/sharejournal"
	"asicPool/internal/pool/storage"
	"github.com/jackc/pgx/v5"
)

func TestAccountingDatabaseRecoveryWithDisposablePostgres(t *testing.T) {
	dsn := os.Getenv("POOL_GATE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("a disposable PostgreSQL database is required")
	}
	parsed, err := pgx.ParseConfig(dsn)
	if err != nil || parsed.Host != "127.0.0.1" || parsed.Port != 55433 || !strings.HasPrefix(parsed.Database, "pool_gate_test_") || !strings.HasPrefix(parsed.User, "pool_gate_test_") {
		t.Fatal("refusing a PostgreSQL target outside the dedicated test database and role")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal("cannot connect to disposable test database")
	}
	defer conn.Close(context.Background())
	var database, user string
	if err := conn.QueryRow(ctx, "SELECT current_database(),current_user").Scan(&database, &user); err != nil || database != parsed.Database || user != parsed.User {
		t.Fatal("disposable database identity did not match")
	}
	pg := storage.NewPostgresStorage(dsn)
	pg.SetBestEffortAccounting(true)
	defer pg.Close()
	gate := &accountingDatabaseGate{PostgresStorage: pg}
	stop := make(chan struct{})
	coordinator := newSubmissionCoordinator(gate, big.NewInt(1404), "node", nil)
	reconciler := newSubmissionReconciler(gate, coordinator, time.Second, time.Second, stop)
	consumer := newAcceptedAccountingConsumer(gate, time.Second, stop, coordinator.metricsPublisher)
	done := startAccountingDatabaseRecoveryInterval(Config{PGURL: dsn}, pg, gate, big.NewInt(1404), "node", reconciler, consumer, stop, 50*time.Millisecond)
	defer func() { close(stop); <-done }()
	time.Sleep(150 * time.Millisecond)
	if gate.ready.Load() {
		t.Fatal("gate opened before journal verification")
	}
	for i, name := range []string{"20260901_block_submission_journal_v1.sql", "20261117_durable_share_journal_v1.sql", "20261117_unpriced_discovery_v1.sql"} {
		body, err := os.ReadFile(filepath.Join("..", "..", "..", "migrations", name))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Exec(ctx, string(body)); err != nil {
			t.Fatalf("test migration %s failed: %v", name, err)
		}
		if i == 1 {
			time.Sleep(150 * time.Millisecond)
			if gate.ready.Load() {
				t.Fatal("gate opened with an incomplete share-journal catalog")
			}
		}
	}
	deadline := time.Now().Add(10 * time.Second)
	for !gate.ready.Load() && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if !gate.ready.Load() {
		t.Fatal("verified database did not reconnect")
	}
	share := sharejournal.Share{ID: [32]byte{1}, Miner: testPoolCoinbase, Work: 5}
	if _, created, err := gate.AppendAcceptedShareV1(ctx, share); err != nil || !created {
		t.Fatalf("verified share was not recorded: created=%t err=%v", created, err)
	}
	var count int
	if err := conn.QueryRow(ctx, "SELECT count(*) FROM pool_share_journal_v1.shares").Scan(&count); err != nil || count != 1 {
		t.Fatalf("share count = %d, err = %v", count, err)
	}
}
