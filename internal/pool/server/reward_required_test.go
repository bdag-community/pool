package server

import (
	"math/big"
	"testing"
)

func TestMainnetSharesRequireJournal(t *testing.T) {
	for _, path := range []string{"", " ", "relative.sock", "/no/private/verified.ipc"} {
		r, err := newRewardRuntime(Config{RewardIPCPath: path}, nil, big.NewInt(1404), "normal")
		if err == nil || r != nil {
			t.Fatalf("incomplete accounting accepted for %q", path)
		}
	}
}
