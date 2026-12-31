package server

import (
	"asicPool/internal/pool/pplns"
	"math"
	"math/big"
	"testing"
)

func TestAssignedTargetExact(t *testing.T) {
	one := new(big.Int).Lsh(big.NewInt(65535), 208)
	if one.Cmp(Diff1TargetPool) != 0 {
		t.Fatal("difficulty-one basis changed")
	}
	for _, x := range []struct {
		d      float64
		n, den int64
	}{{1, 1, 1}, {0.05, 1, 20}, {0.0001, 1, 10000}, {0.1, 1, 10}, {3, 3, 1}, {123.456, 15432, 125}, {10000, 10000, 1}} {
		exact := new(big.Int).Quo(new(big.Int).Mul(one, big.NewInt(x.den)), big.NewInt(x.n))
		if ShareTargetFromDiff(Diff1TargetPool, x.d).Cmp(exact) != 0 || !meetsShareTarget(exact, x.d) || !meetsShareTarget(new(big.Int).Sub(exact, big.NewInt(1)), x.d) || meetsShareTarget(new(big.Int).Add(exact, big.NewInt(1)), x.d) {
			t.Fatalf("inclusive target failed for %v", x.d)
		}
	}
	if one.Cmp(Diff1TargetPool) != 0 {
		t.Fatal("shared constant mutated")
	}
	for _, v := range []float64{0, -1, math.NaN(), math.Inf(1), math.Inf(-1)} {
		if meetsShareTarget(one, v) {
			t.Fatalf("invalid difficulty %v", v)
		}
		if _, err := acceptedShareWork(v); err == nil {
			t.Fatal("invalid work")
		}
	}
	if meetsShareTarget(nil, 1) || meetsShareTarget(big.NewInt(-1), 1) || meetsShareTarget(new(big.Int).Lsh(big.NewInt(1), 256), 0.05) {
		t.Fatal("invalid hash")
	}
}

func TestAssignedCreditAndRetarget(t *testing.T) {
	window := pplns.NewWindow(100)
	one := new(big.Int).Set(Diff1TargetPool)
	if meetsShareTarget(one, 2) || !meetsShareTarget(one, 1) {
		t.Fatal("difficulty changed retrospectively")
	}
	for _, account := range []string{"a", "b"} {
		work, err := acceptedShareWork(1)
		if err != nil || work != 1_000_000_000 {
			t.Fatal("unexpected accounting scale")
		}
		window.PushShare(account, 1)
	}
	byMiner, total := window.Snapshot()
	if byMiner["a"] != 1_000_000_000 || byMiner["b"] != byMiner["a"] || total != 2_000_000_000 {
		t.Fatal("unexpected accepted work")
	}
}
