package store

import (
	"os"
	"strconv"
)

const (
	DefaultScanPageLimit = 1024
	ScanPageLimitEnv     = "ELASTICKV_SCAN_PAGE_LIMIT"
)

// ScanPageLimit is the maximum row count for one user-facing scan page.
// Replicated commands must use a fixed page size when page boundaries form
// part of their persisted state.
func ScanPageLimit() int {
	limit, err := strconv.ParseInt(os.Getenv(ScanPageLimitEnv), 10, 32)
	if err != nil || limit <= 0 {
		return DefaultScanPageLimit
	}
	return int(limit)
}
