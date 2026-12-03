package server

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"asicPool/internal/pool/payments"
	"asicPool/internal/pool/sharejournal"
	"asicPool/internal/pool/storage"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/rpc"
)

type rewardRuntime struct {
	store            *storage.PostgresStorage
	chainID          *big.Int
	backend          string
	wallet           common.Address
	accounting       *durableShareAccounting
	collector        *rewardEvidenceCollector
	allocator        *rewardAllocator
	ipc, native, evm *rpc.Client
	ctx              context.Context
	cancel           context.CancelFunc
	retryConfig      *Config
	retryWG          sync.WaitGroup
}

var errRewardEvidenceUnavailable = errors.New("reward evidence temporarily unavailable")

// newRewardRuntime is enabled only when the dedicated node socket is
// configured. It never installs a signer in the Stratum process.
func newRewardRuntime(cfg Config, pg *storage.PostgresStorage, chainID *big.Int, backend string) (*rewardRuntime, error) {
	return newRewardRuntimeWithContext(context.Background(), cfg, pg, chainID, backend)
}

func newRewardRuntimeWithContext(parent context.Context, cfg Config, pg *storage.PostgresStorage, chainID *big.Int, backend string) (*rewardRuntime, error) {
	if strings.TrimSpace(cfg.RewardIPCPath) == "" {
		return nil, nil
	}
	if !filepath.IsAbs(cfg.RewardIPCPath) || filepath.Clean(cfg.RewardIPCPath) != cfg.RewardIPCPath || cfg.RPCURL == "" || cfg.RewardEVMRPCURL == "" || chainID == nil || chainID.Cmp(big.NewInt(1404)) != 0 || strings.TrimSpace(cfg.PoolPrivateKey) != "" {
		return nil, errors.New("durable reward configuration is incomplete")
	}
	wallet, _, err := configuredPoolCoinbaseAddress()
	if err != nil {
		return nil, err
	}
	target := cfg.PPLNSTargetWork
	if target <= 0 {
		target = 1000
	}
	targetWork, err := acceptedShareWork(target)
	if err != nil {
		return nil, err
	}
	timeout := 60 * time.Second
	if os.Getenv("POOL_ACCOUNTING_BEST_EFFORT") != "0" {
		timeout = 2 * time.Second
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	if _, _, err = pg.NextMatureRewardV1(ctx, 0); err != nil {
		return nil, fmt.Errorf("%w: reward database", errRewardEvidenceUnavailable)
	}
	ipc, err := rpc.DialIPC(ctx, cfg.RewardIPCPath)
	if err != nil {
		return nil, fmt.Errorf("%w: reward socket", errRewardEvidenceUnavailable)
	}
	options := []rpc.ClientOption{}
	if cfg.RPCUser != "" {
		auth := base64.StdEncoding.EncodeToString([]byte(cfg.RPCUser + ":" + cfg.RPCPassword))
		options = append(options, rpc.WithHeader("Authorization", "Basic "+auth))
	}
	native, err := rpc.DialOptions(ctx, cfg.RPCURL, options...)
	if err != nil {
		ipc.Close()
		return nil, fmt.Errorf("%w: native RPC", errRewardEvidenceUnavailable)
	}
	evm, err := rpc.DialContext(ctx, cfg.RewardEVMRPCURL)
	if err != nil {
		ipc.Close()
		native.Close()
		return nil, fmt.Errorf("%w: EVM RPC", errRewardEvidenceUnavailable)
	}
	var actualChain hexutil.Uint64
	err = evm.CallContext(ctx, &actualChain, "eth_chainId")
	if err = verifyRewardEVMChainIdentity(uint64(actualChain), err); err != nil {
		ipc.Close()
		native.Close()
		evm.Close()
		return nil, err
	}
	life, stop := context.WithCancel(parent)
	verifier := storage.RPCMatureRewardVerifierV1{Native: native, EVM: evm, Confirmations: payments.NativePayoutMaturity, RecoveryDirectory: os.Getenv("POOL_REWARD_RECOVERY_DIR")}
	gate := &payments.NativeGate{Native: native, EVM: evm, Wallet: payments.WalletID{ChainID: 1404, Sender: wallet}}
	return &rewardRuntime{store: pg, chainID: new(big.Int).Set(chainID), backend: backend, wallet: wallet,
		accounting: &durableShareAccounting{journal: pg, target: targetWork, policy: sharejournal.PartialShare},
		collector:  &rewardEvidenceCollector{node: ipc, store: pg, wallet: wallet},
		allocator:  &rewardAllocator{store: pg, gate: gate, verifier: verifier, wallet: wallet, chainID: new(big.Int).Set(chainID), backend: backend, bestEffort: os.Getenv("POOL_ACCOUNTING_BEST_EFFORT") != "0"},
		ipc:        ipc, native: native, evm: evm, ctx: life, cancel: stop}, nil
}

func verifyRewardEVMChainIdentity(chainID uint64, rpcErr error) error {
	if rpcErr != nil {
		return fmt.Errorf("%w: EVM chain identity", errRewardEvidenceUnavailable)
	}
	if chainID != 1404 {
		return errors.New("reward EVM chain identity mismatch")
	}
	return nil
}

// A missing reward socket must not prevent verified shares from being recorded
// or stop mining. Collection and allocation remain disabled until the same
// independently checked reward runtime can be established.
func newDeferredRewardRuntime(cfg Config, pg *storage.PostgresStorage, chainID *big.Int, backend string) (*rewardRuntime, error) {
	if pg == nil || chainID == nil || chainID.Cmp(big.NewInt(1404)) != 0 ||
		!filepath.IsAbs(cfg.RewardIPCPath) || filepath.Clean(cfg.RewardIPCPath) != cfg.RewardIPCPath ||
		cfg.RPCURL == "" || cfg.RewardEVMRPCURL == "" || strings.TrimSpace(cfg.PoolPrivateKey) != "" {
		return nil, errors.New("durable reward configuration is incomplete")
	}
	wallet, _, err := configuredPoolCoinbaseAddress()
	if err != nil {
		return nil, err
	}
	target := cfg.PPLNSTargetWork
	if target <= 0 {
		target = 1000
	}
	targetWork, err := acceptedShareWork(target)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &rewardRuntime{store: pg, chainID: new(big.Int).Set(chainID), backend: backend, wallet: wallet,
		accounting: &durableShareAccounting{journal: pg, target: targetWork, policy: sharejournal.PartialShare},
		ctx:        ctx, cancel: cancel, retryConfig: &cfg}, nil
}

func (r *rewardRuntime) verifyAndReconcile(ctx context.Context) error {
	if r == nil {
		return errors.New("reward runtime unavailable")
	}
	return r.store.PrepareRewardStartupV1(ctx, r.chainID, r.backend, r.wallet)
}

func (r *rewardRuntime) start() {
	if r.retryConfig != nil {
		r.retryWG.Add(1)
		go func() {
			defer r.retryWG.Done()
			retryRewardRecovery(r.ctx, time.Minute, func() (func(), error) {
				ready, err := newRewardRuntimeWithContext(r.ctx, *r.retryConfig, r.store, r.chainID, r.backend)
				if err != nil || ready == nil {
					return nil, errors.New("reward evidence remains unavailable")
				}
				if r.ctx.Err() != nil {
					ready.close()
					return nil, r.ctx.Err()
				}
				log.Print("[ACCOUNTING] reward evidence is available again")
				ready.start()
				return ready.close, nil
			})
		}()
		return
	}
	go r.collector.run(r.ctx)
	go r.allocator.run(r.ctx)
}

func retryRewardRecovery(ctx context.Context, interval time.Duration, connect func() (func(), error)) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			closeReady, err := connect()
			if err != nil || closeReady == nil {
				continue
			}
			<-ctx.Done()
			closeReady()
			return
		}
	}
}

func (r *rewardRuntime) close() {
	if r == nil {
		return
	}
	r.cancel()
	r.retryWG.Wait()
	if r.ipc != nil {
		r.ipc.Close()
	}
	if r.native != nil {
		r.native.Close()
	}
	if r.evm != nil {
		r.evm.Close()
	}
}
