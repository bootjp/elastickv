package rawtrace

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
)

// Enabled is opt-in because each raw operation adds diagnostic log volume.
// Hosted grpc-raw Jepsen enables it for synthetic workload data.
func Enabled() bool {
	return os.Getenv("ELASTICKV_RAW_TRACE") == "1"
}

// Fingerprint identifies the same synthetic key or value across nodes without
// writing the original bytes to the diagnostic log.
func Fingerprint(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:16])
}
