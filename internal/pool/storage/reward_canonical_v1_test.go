package storage

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/ethereum/go-ethereum/common"
	"testing"
)

type canonicalFixture struct {
	obs             RewardObservationV1
	mode            string
	orders, heights int
}

func (f *canonicalFixture) CallContext(ctx context.Context, dst interface{}, method string, args ...interface{}) error {
	var value interface{}
	o := f.obs
	switch method {
	case "eth_chainId":
		value = "0x57c"
		if f.mode == "network" {
			value = "0x1"
		}
	case "eth_syncing":
		value = f.mode == "sync"
	case "getMainChainHeight":
		f.heights++
		value = 18
		if f.mode == "shallow" || f.mode == "regress" && f.heights == 2 {
			value = 17
		}
	case "getBlockhash":
		f.orders++
		value = o.NativeBlockHash.Hex()
		if f.mode == "reorg" && f.orders == 2 {
			value = common.Hash{}.Hex()
		}
	case "getStateRoot":
		if len(args) != 2 || args[0] != int64(o.NativeOrder) || args[1] != true {
			return errors.New("wrong order")
		}
		p := rewardNativeStateV1{Hash: o.NativeBlockHash, Order: o.NativeOrder, Height: o.NativeHeight, Valid: true, EVMRoot: o.EVMStateRoot, EVMHeight: o.EVMBlockNumber, EVMHead: o.EVMBlockHash}
		switch f.mode {
		case "invalid":
			p.Valid = false
		case "missing":
			return errors.New("unavailable")
		case "split":
			p.EVMRoot[0] ^= 1
		case "link":
			p.EVMHead[0] ^= 1
		case "order":
			p.Order++
		case "nativeHeight":
			p.Height++
		case "evmHeight":
			p.EVMHeight++
		}
		value = p
	case "eth_getBlockByNumber":
		root := o.EVMStateRoot
		if f.mode == "evm" {
			root[0] ^= 1
		}
		value = map[string]interface{}{"number": "0x9", "hash": o.EVMBlockHash, "stateRoot": root}
	default:
		return errors.New("unsupported RPC")
	}
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, dst)
}
func TestNativeEVMMaturityAgreement(t *testing.T) {
	c := storageTestCandidate()
	o := RewardObservationV1{NativeBlockHash: common.Hash(c.ExpectedBlockHash), NativeHeight: 7, NativeOrder: 11, EVMBlockNumber: 9, EVMBlockHash: common.HexToHash("0x01"), EVMStateRoot: common.HexToHash("0x02"), Wallet: common.BytesToAddress(c.HeaderBytes[148:168]), SubsidyWei: "25", OtherFeesWei: "10", SelfPaidFeesWei: "3"}
	for _, mode := range []string{"good", "network", "sync", "shallow", "regress", "reorg", "invalid", "missing", "split", "link", "order", "nativeHeight", "evmHeight", "evm"} {
		t.Run(mode, func(t *testing.T) {
			r := &canonicalFixture{mode: mode, obs: o}
			v := RPCMatureRewardVerifierV1{Native: r, EVM: r, Confirmations: 12}
			id, err := v.VerifyMatureRewardIdentityV1(context.Background(), c, o)
			if mode == "good" {
				if err != nil || id != o.EVMBlockHash || r.orders != 2 || r.heights != 2 {
					t.Fatal(id, err)
				}
			} else if err == nil {
				t.Fatal("bad evidence passed")
			}
		})
	}
}
