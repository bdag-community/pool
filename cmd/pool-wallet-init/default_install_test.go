package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestDefaultPoolWalletIsUniquePrivateAndVerifiable(t *testing.T) {
	root := t.TempDir()
	a, b := filepath.Join(root, "first.env"), filepath.Join(root, "second.env")
	ad, err := createWallet(a)
	if err != nil {
		t.Fatal(err)
	}
	bd, err := createWallet(b)
	if err != nil {
		t.Fatal(err)
	}
	if ad == bd {
		t.Fatal("distinct deployments received the same wallet")
	}
	s, err := os.Stat(a)
	if err != nil || s.Mode().Perm() != 0600 {
		t.Fatal("wallet is not private")
	}
	got, err := verifiedPublicAddress(a)
	if err != nil || got != ad {
		t.Fatal("private wallet did not verify as its original public address")
	}
	if _, err = createWallet(a); err == nil {
		t.Fatal("existing wallet was overwritten")
	}
	got, err = verifiedPublicAddress(a)
	if err != nil || got != ad {
		t.Fatal("failed second creation replaced the wallet")
	}
	raw, err := os.ReadFile(a)
	if err != nil {
		t.Fatal(err)
	}
	defer clear(raw)
	wrong := bytes.ReplaceAll(raw, []byte(ad), []byte(bd))
	defer clear(wrong)
	if err = os.WriteFile(a, wrong, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = verifiedPublicAddress(a); err == nil {
		t.Fatal("mismatched public metadata was accepted")
	}
}
