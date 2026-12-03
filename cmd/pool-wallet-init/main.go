// pool-wallet-init creates an inactive local reward wallet without overwriting
// an existing configuration. It never sends a transaction or contacts an RPC.
package main

import (
	"bytes"
	"crypto/ecdsa"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"github.com/ethereum/go-ethereum/crypto"
)

func createWallet(path string) (string, error) {
	key, err := crypto.GenerateKey()
	if err != nil {
		return "", errors.New("wallet key generation failed")
	}
	defer key.D.SetInt64(0)
	return writeWallet(path, key)
}

// importWallet reads a private key from an owner-only file rather than a
// command-line argument. The destination must be new, preserving old wallets.
func importWallet(path, keyPath string) (string, error) {
	fullPath, err := filepath.Abs(keyPath)
	if err != nil {
		return "", errors.New("invalid private key path")
	}
	resolved, err := filepath.EvalSymlinks(fullPath)
	if err != nil || resolved != fullPath {
		return "", errors.New("private key path must not contain symlinks")
	}
	file, err := os.OpenFile(fullPath, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return "", errors.New("cannot open private key file")
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return "", errors.New("private key file must be owner-only")
	}
	owner, ok := info.Sys().(*syscall.Stat_t)
	if !ok || owner.Uid != uint32(os.Geteuid()) {
		return "", errors.New("private key file must be owned by the current user")
	}
	raw, err := io.ReadAll(io.LimitReader(file, 129))
	defer clear(raw)
	if err != nil || len(raw) > 128 {
		return "", errors.New("invalid private key file")
	}
	text := bytes.TrimSpace(raw)
	text = bytes.TrimPrefix(text, []byte("0x"))
	if len(text) != 64 {
		return "", errors.New("invalid private key")
	}
	private := make([]byte, 32)
	defer clear(private)
	if _, err = hex.Decode(private, text); err != nil {
		return "", errors.New("invalid private key")
	}
	key, err := crypto.ToECDSA(private)
	if err != nil {
		return "", errors.New("invalid private key")
	}
	defer key.D.SetInt64(0)
	return writeWallet(path, key)
}

func writeWallet(path string, key *ecdsa.PrivateKey) (string, error) {
	fullPath, err := filepath.Abs(path)
	if err != nil {
		return "", errors.New("invalid wallet configuration path")
	}
	parent := filepath.Dir(fullPath)
	resolved, err := filepath.EvalSymlinks(parent)
	info, statErr := os.Stat(parent)
	if err != nil || statErr != nil || resolved != parent || !info.IsDir() || info.Mode().Perm()&0022 != 0 {
		return "", errors.New("wallet configuration directory is missing, symlinked, or writable by others")
	}
	owner, ok := info.Sys().(*syscall.Stat_t)
	if !ok || owner.Uid != uint32(os.Geteuid()) {
		return "", errors.New("wallet configuration directory must be owned by the current user")
	}
	private := crypto.FromECDSA(key)
	defer clear(private)
	address := crypto.PubkeyToAddress(key.PublicKey).Hex()
	file, err := os.OpenFile(fullPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return "", errors.New("cannot create wallet configuration; existing files are never overwritten")
	}
	payload := make([]byte, 0, 256)
	payload = append(payload, "# Private pool wallet; protect this file and back it up securely.\nPOOL_COINBASE_ADDRESS="...)
	payload = append(payload, address...)
	payload = append(payload, "\nMINING_POOL_ADDRESS="...)
	payload = append(payload, address...)
	payload = append(payload, "\nPOOL_PRIVATE_KEY="...)
	payload = hex.AppendEncode(payload, private)
	payload = append(payload, '\n')
	defer clear(payload)
	if _, err = file.Write(payload); err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return "", errors.New("wallet configuration write failed; inspect the file before retrying")
	}
	dir, err := os.Open(parent)
	if err != nil {
		return "", errors.New("wallet configuration directory sync failed")
	}
	err = dir.Sync()
	closeErr := dir.Close()
	if err != nil || closeErr != nil {
		return "", errors.New("wallet configuration directory sync failed")
	}
	return address, nil
}

func main() {
	path := flag.String("env", ".env", "new private wallet configuration file")
	keyFile := flag.String("import-key-file", "", "owner-only file containing an existing private key")
	flag.Parse()
	if flag.NArg() != 0 {
		_, _ = fmt.Fprintln(os.Stderr, "unexpected argument")
		os.Exit(2)
	}
	var address string
	var err error
	if *keyFile == "" {
		address, err = createWallet(*path)
	} else {
		address, err = importWallet(*path, *keyFile)
	}
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("Pool wallet created: %s\n", address)
}
