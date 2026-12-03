package server

import (
	"fmt"
	"log"
	"os"
)

// Accounting failures do not stop mining by default. This does not bypass
// independent chain, reward, wallet, or payment validation.
func tolerateStartupAccountingFailure(stage string, err error) error {
	if err == nil {
		return nil
	}
	if os.Getenv("POOL_ACCOUNTING_BEST_EFFORT") == "0" {
		return fmt.Errorf("%s failed: %w", stage, err)
	}
	log.Printf("[ACCOUNTING] %s failed; mining continues with unresolved rewards unallocated", stage)
	return nil
}
