//go:build local_pool_journal_test

package payments

import (
	"context"
	"crypto/ecdsa"
	"errors"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/jackc/pgx/v5/pgxpool"
	"math/big"
	"os"
	"strings"
	"testing"
	"time"
)

// The only network adapter is this in-memory fake. Every transaction uses
// a fresh throwaway key, with no RPC URL, broadcaster or wallet file.
type disposableNetwork struct {
	key          *ecdsa.PrivateKey
	balance      int64
	nonce, tip   uint64
	signed, sent int
	receipts     map[common.Hash]*types.Receipt
	changed      bool
}

func (n *disposableNetwork) ChainID(context.Context) (*big.Int, error) { return big.NewInt(1404), nil }
func (n *disposableNetwork) Balance(context.Context, common.Address) (*big.Int, error) {
	return big.NewInt(n.balance), nil
}
func (n *disposableNetwork) GasPrice(context.Context) (*big.Int, error) { return big.NewInt(1), nil }
func (n *disposableNetwork) MinedNonce(context.Context, common.Address) (uint64, error) {
	return n.nonce, nil
}
func (n *disposableNetwork) PendingNonce(context.Context, common.Address) (uint64, error) {
	return n.nonce, nil
}
func (n *disposableNetwork) Receipt(_ context.Context, h common.Hash) (*types.Receipt, error) {
	return n.receipts[h], nil
}
func (n *disposableNetwork) Header(_ context.Context, num *big.Int) (*types.Header, error) {
	if num == nil {
		num = new(big.Int).SetUint64(n.tip)
	}
	h := &types.Header{Number: num, Difficulty: big.NewInt(1)}
	if n.changed && num.Uint64() == 42 {
		h.Extra = []byte("reorg")
	}
	return h, nil
}
func (n *disposableNetwork) Broadcast(context.Context, []byte) error {
	n.sent++
	return errors.New("synthetic lost acknowledgement")
}
func (n *disposableNetwork) Sign(_ context.Context, c Credit, k uint64, p *big.Int) ([]byte, error) {
	n.signed++
	tx, e := types.SignTx(types.NewTransaction(k, c.Recipient, c.Amount, 21000, p, nil), types.LatestSignerForChainID(big.NewInt(1404)), n.key)
	if e != nil {
		return nil, e
	}
	return tx.MarshalBinary()
}
func (n *disposableNetwork) include(h common.Hash, num int64, status uint64) {
	b, _ := n.Header(context.Background(), big.NewInt(num))
	n.receipts[h] = &types.Receipt{TxHash: h, BlockHash: b.Hash(), BlockNumber: b.Number, Status: status}
	n.nonce++
}

type syntheticGuard struct{ stale bool }

func (g *syntheticGuard) VerifyScopedCredit(context.Context, WalletID, Credit) error {
	if g.stale {
		return errors.New("reward changed")
	}
	return nil
}
func TestRevertedPostgres(t *testing.T) {
	url := os.Getenv("PAYMENT_RC1_TEST_URL")
	if url == "" {
		t.Skip("requires disposable postgres")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	db, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { db.Close() }()
	var safe bool
	if err = db.QueryRow(ctx, "SELECT current_database()='rc1_isolated_revert_test' AND inet_server_addr()='127.0.0.1' AND current_setting('data_directory')=$1 AND to_regclass('public.credits') IS NULL", os.Getenv("PAYMENT_RC1_TEST_CLUSTER")).Scan(&safe); err != nil || !safe {
		t.Fatal("requires fresh isolated database")
	}
	run := func(sql string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	run(`CREATE TABLE public.blocks(hash text PRIMARY KEY, status text, height bigint);
 CREATE TABLE public.credits(id integer PRIMARY KEY,block_hash text,miner_address text,amount numeric,is_paid boolean);
 CREATE TABLE public.payouts(tx_hash text PRIMARY KEY,amount numeric,created_at timestamptz);
 CREATE SCHEMA pool_reward_observations_v1;
 CREATE TABLE pool_reward_observations_v1.credit_bindings(candidate_id integer,credit_id integer,wallet bytea,miner_address text,amount_wei numeric);
 CREATE TABLE pool_reward_observations_v1.observations(candidate_id integer,wallet bytea,native_block_hash bytea);
 CREATE TABLE pool_reward_observations_v1.allocations(candidate_id integer,wallet bytea);
 CREATE TABLE pool_reward_observations_v1.conflicts(candidate_id integer)`)
	fp, err := ApplyMigration(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	t.Log("catalog matches packaged fingerprint", fp == ReviewedSchemaFingerprint)
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	wallet := WalletID{1404, crypto.PubkeyToAddress(key.PublicKey)}
	n := &disposableNetwork{key: key, balance: 1000000, tip: 41, receipts: make(map[common.Hash]*types.Receipt)}
	guard := &syntheticGuard{}
	engine := Engine{Wallet: wallet, Network: n, Signer: n, Ready: func(context.Context) error { return nil }, EnablePipeline: true, RequireFreshWalletHistory: true}
	reopen := func() {
		db.Close()
		db, err = pgxpool.New(ctx, url)
		if err != nil {
			t.Fatal(err)
		}
		base, err := NewPostgresJournal(db, fp)
		if err != nil {
			t.Fatal(err)
		}
		engine.Journal, err = NewWalletScopedJournal(base, guard, true)
		if err != nil {
			t.Fatal(err)
		}
	}
	for id := 1; id <= 2; id++ {
		b := strings.Repeat(string(rune('a'+id)), 64)
		dest := common.BigToAddress(big.NewInt(int64(id + 9))).Hex()
		run("INSERT INTO public.blocks VALUES($1,'MATURE',$2)", b, id)
		run("INSERT INTO public.credits VALUES($1,$2,$3,1000,FALSE)", id, b, dest)
		run("INSERT INTO pool_reward_observations_v1.credit_bindings VALUES($1,$1,$2,$3,1000)", id, wallet.Sender[:], dest)
		run("INSERT INTO pool_reward_observations_v1.observations VALUES($1,$2,decode($3,'hex'))", id, wallet.Sender[:], b)
		run("INSERT INTO pool_reward_observations_v1.allocations VALUES($1,$2)", id, wallet.Sender[:])
	}
	reopen()
	step := func() (Result, error) { return engine.Step(ctx, 100) }
	check := func(want string, withErr bool) Result {
		t.Helper()
		res, err := step()
		if res.State != want || (err != nil) != withErr {
			t.Fatalf("want %s got %+v err %v", want, res, err)
		}
		return res
	}
	run("INSERT INTO pool_reward_observations_v1.conflicts VALUES(1),(2)")
	check("no_eligible_credit", false)
	run("DELETE FROM pool_reward_observations_v1.conflicts WHERE candidate_id=1")
	first := check("awaiting_confirmation", true)
	if n.sent != 1 || n.signed != 1 {
		t.Fatal("first intent")
	}
	run("INSERT INTO pool_reward_observations_v1.conflicts VALUES(1)")
	if _, err = step(); err == nil || n.sent != 1 {
		t.Fatal("disputed pending credit allowed")
	}
	run("DELETE FROM pool_reward_observations_v1.conflicts")
	n.include(first.Hash, 42, types.ReceiptStatusFailed)
	n.tip = 52
	engine.PreviewPipeline = true
	check("pipeline_preview_wait", false)
	var state string
	if err = db.QueryRow(ctx, "SELECT state FROM pool_payments_v1.intents WHERE credit_id=1").Scan(&state); err != nil || state != "pending" {
		t.Fatal("preview modified payment")
	}
	engine.PreviewPipeline = false
	check("awaiting_confirmation", false)
	reopen()
	n.tip = 53
	check("reverted_credit_reserved", false)
	reopen()
	n.changed = true
	check("awaiting_revert_evidence", true)
	n.changed = false
	held := n.receipts[first.Hash]
	delete(n.receipts, first.Hash)
	check("awaiting_revert_evidence", true)
	n.receipts[first.Hash] = held
	n.tip = 52
	check("awaiting_revert_evidence", true)
	n.tip = 53
	n.balance = 22999
	check("awaiting_funds", false)
	guard.stale = true
	if _, err = step(); err == nil {
		t.Fatal("stale reward passed")
	}
	guard.stale = false
	if n.sent != 1 || n.signed != 1 {
		t.Fatal("uncertain payment caused new intent")
	}
	n.balance = 23000
	next := check("awaiting_confirmation", true)
	if next.CreditID != 2 || n.sent != 2 || n.signed != 2 {
		t.Fatal("unrelated credit blocked")
	}
	n.include(next.Hash, 54, types.ReceiptStatusSuccessful)
	n.tip = 65
	reopen()
	check("confirmed", false)
	check("no_eligible_credit", false)
	var ok bool
	err = db.QueryRow(ctx, `SELECT
 (SELECT count(*)=1 FROM public.payouts) AND
 (SELECT count(*)=1 FROM pool_payments_v1.intents i JOIN public.credits c ON i.credit_id=c.id WHERE i.nonce=0 AND i.state='held' AND c.id=1 AND NOT c.is_paid) AND
 (SELECT count(*)=1 FROM pool_payments_v1.intents i JOIN public.credits c ON i.credit_id=c.id WHERE i.nonce=1 AND i.state='confirmed' AND c.id=2 AND c.is_paid)`).Scan(&ok)
	if err != nil || !ok || n.sent != 2 || n.signed != 2 {
		t.Fatal("payment count, balance or nonce changed", err)
	}
}
