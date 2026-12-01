package casbenchmark

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSeedBoundariesAreStrict(t *testing.T) {
	t.Parallel()
	valid := SeedRequest{Prefix: "bench1535/test/", First: MaxKeys - MaxSeedKeys, Count: MaxSeedKeys, Value: []byte("v")}
	body, err := json.Marshal(valid)
	require.NoError(t, err)
	decoded, err := parseSeed(body)
	require.NoError(t, err)
	require.Equal(t, valid, decoded)
	for name, change := range map[string]func(*SeedRequest){
		"private":   func(r *SeedRequest) { r.Prefix = "private/" },
		"no slash":  func(r *SeedRequest) { r.Prefix = "bench1535/test" },
		"empty":     func(r *SeedRequest) { r.Count = 0 },
		"oversized": func(r *SeedRequest) { r.Count++ },
		"past end":  func(r *SeedRequest) { r.First++ },
		"overflow":  func(r *SeedRequest) { r.First = ^uint32(0) },
		"value":     func(r *SeedRequest) { r.Value = make([]byte, maxValueBytes+1) },
	} {
		t.Run(name, func(t *testing.T) { input := valid; change(&input); require.Error(t, input.validate()) })
	}
	for _, invalid := range []string{string(body) + "{}", `{"prefix":"bench1535/test/","count":1,"unknown":true}`, strings.Repeat(" ", maxSeedWireBytes+1)} {
		_, err := parseSeed([]byte(invalid))
		require.Error(t, err)
	}
}
