// pool-wallet-init creates an inactive local reward wallet without overwriting
// an existing configuration. It never sends a transaction or contacts an RPC.
package main

import (
	"bytes"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/ethereum/go-ethereum/crypto"
)

func createWallet(path string) (string, error) {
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
	key, err := crypto.GenerateKey()
	if err != nil {
		return "", errors.New("wallet key generation failed")
	}
	private := crypto.FromECDSA(key)
	defer clear(private)
	defer key.D.SetInt64(0)
	address := crypto.PubkeyToAddress(key.PublicKey).Hex()
	file, err := os.CreateTemp(parent, ".pool-wallet-")
	if err != nil {
		return "", errors.New("cannot stage private wallet configuration")
	}
	defer os.Remove(file.Name())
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
		return "", errors.New("wallet configuration write failed")
	}
	if err := os.Link(file.Name(), fullPath); err != nil {
		return "", errors.New("cannot create wallet configuration; existing files are never overwritten")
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
	path := flag.String("env", ".env", "private wallet configuration file")
	addressOnly := flag.Bool("address-only", false, "validate the wallet and print only its public address")
	flag.Parse()
	if flag.NArg() != 0 {
		_, _ = fmt.Fprintln(os.Stderr, "unexpected argument")
		os.Exit(2)
	}
	if *addressOnly {
		address, err := verifiedPublicAddress(*path)
		if err != nil {
			_, _ = fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Println(address)
		return
	}
	address, err := createWallet(*path)
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("Pool wallet created: %s\n", address)
}

// Verify that the stored secret and public metadata are one wallet. Neither
// errors nor successful output contain signing material.
func verifiedPublicAddress(path string) (string, error) {
	fullPath, err := filepath.Abs(path)
	if err != nil {
		return "", errors.New("invalid wallet path")
	}
	parent := filepath.Dir(fullPath)
	resolved, err := filepath.EvalSymlinks(parent)
	if err != nil || resolved != parent {
		return "", errors.New("unsafe wallet directory")
	}
	fd, err := syscall.Open(fullPath, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC|syscall.O_NONBLOCK, 0)
	if err != nil {
		return "", errors.New("wallet configuration unavailable")
	}
	file := os.NewFile(uintptr(fd), "private-pool-wallet")
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > 4096 {
		return "", errors.New("unsafe wallet configuration file")
	}
	owner, ok := info.Sys().(*syscall.Stat_t)
	if !ok || owner.Uid != uint32(os.Geteuid()) {
		return "", errors.New("wallet configuration file has unexpected owner")
	}
	raw, err := io.ReadAll(io.LimitReader(file, 4097))
	if err != nil || len(raw) > 4096 {
		return "", errors.New("cannot read wallet configuration")
	}
	defer clear(raw)
	values := map[string][]byte{}
	for _, line := range bytes.Split(raw, []byte("\n")) {
		k, v, found := bytes.Cut(line, []byte("="))
		key := string(k)
		if !found || (key != "POOL_COINBASE_ADDRESS" && key != "MINING_POOL_ADDRESS" && key != "POOL_PRIVATE_KEY") {
			continue
		}
		if _, ok := values[key]; ok {
			return "", errors.New("duplicate wallet configuration key")
		}
		values[key] = bytes.TrimSpace(v)
	}
	private := make([]byte, 32)
	defer clear(private)
	if len(values["POOL_PRIVATE_KEY"]) != 64 {
		return "", errors.New("missing or invalid wallet signing material")
	}
	if _, err := hex.Decode(private, values["POOL_PRIVATE_KEY"]); err != nil {
		return "", errors.New("invalid wallet signing material")
	}
	key, err := crypto.ToECDSA(private)
	if err != nil {
		return "", errors.New("invalid wallet signing material")
	}
	defer key.D.SetInt64(0)
	addr := crypto.PubkeyToAddress(key.PublicKey).Hex()
	if !strings.EqualFold(addr, string(values["POOL_COINBASE_ADDRESS"])) ||
		!strings.EqualFold(addr, string(values["MINING_POOL_ADDRESS"])) {
		return "", errors.New("wallet public addresses do not match signing material")
	}
	return addr, nil
}
