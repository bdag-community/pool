package server

import (
	"math"
	"math/big"
	"strconv"
)

// ShareTargetFromDiff returns floor(diffOne / difficulty) in the 256-bit
// header domain. Stratum sends a JSON decimal. Use the same shortest decimal
// here so the final integer comparison never depends on floating-point rounding.
func ShareTargetFromDiff(diffOne *big.Int, difficulty float64) *big.Int {
	if diffOne == nil || diffOne.Sign() <= 0 || diffOne.BitLen() > 256 ||
		difficulty <= 0 || math.IsNaN(difficulty) || math.IsInf(difficulty, 0) {
		return nil
	}
	d, ok := new(big.Rat).SetString(strconv.FormatFloat(difficulty, 'g', -1, 64))
	if !ok || d.Sign() <= 0 {
		return nil
	}
	t := new(big.Int).Mul(diffOne, d.Denom())
	t.Quo(t, d.Num())
	if t.BitLen() > 256 {
		t.Sub(new(big.Int).Lsh(big.NewInt(1), 256), big.NewInt(1))
	}
	return t
}

func meetsShareTarget(hash *big.Int, difficulty float64) bool {
	if hash == nil || hash.Sign() < 0 || hash.BitLen() > 256 {
		return false
	}
	target := ShareTargetFromDiff(Diff1TargetPool, difficulty)
	return target != nil && hash.Cmp(target) <= 0
}

// Diagnostics only. Never use observed share luck to award work.
func observedShareDifficulty(hash *big.Int) float64 {
	if hash.Sign() == 0 {
		return math.Inf(1)
	}
	diff, _ := new(big.Rat).SetFrac(Diff1TargetPool, hash).Float64()
	return diff
}
