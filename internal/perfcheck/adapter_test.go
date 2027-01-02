package perfcheck

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReadbackDetectsMissingMiddlePutItem(t *testing.T) {
	const prefix = "one_follower_down:follower"
	for _, missing := range []int{-1, 1} {
		t.Run(fmt.Sprint(missing), func(t *testing.T) {
			values := make(map[string]string)
			for i := range 3 {
				if i != missing {
					values[fmt.Sprintf("%s:%d", prefix, i)] = valueFor(i)
				}
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct {
					Key            map[string]attr
					ConsistentRead bool
				}
				if !assert.NoError(t, json.NewDecoder(r.Body).Decode(&req)) {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				assert.True(t, req.ConsistentRead)
				assert.Equal(t, "DynamoDB_20120810.GetItem", r.Header.Get("X-Amz-Target"))
				key := req.Key["id"].S
				out := make(map[string]map[string]attr)
				if value, ok := values[key]; ok {
					out["Item"] = map[string]attr{"id": {S: key}, "value": {S: value}}
				}
				assert.NoError(t, json.NewEncoder(w).Encode(out))
			}))
			defer server.Close()
			_, port, err := net.SplitHostPort(server.Listener.Addr().String())
			require.NoError(t, err)
			n, err := strconv.Atoi(port)
			require.NoError(t, err)
			err = verifyAdapterWrites(t.Context(), n, prefix, 3)
			if missing < 0 {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, prefix+":1")
			}
		})
	}
}

func TestStableTermRejectsSameLeaderReelection(t *testing.T) {
	c := cluster{output: t.TempDir()}
	for node := range 2 {
		for _, label := range []string{healthy + "-before", healthy} {
			metric := []byte("elastickv_raft_term{group=\"1\"} 4\n")
			require.NoError(t, writeFile(c.metricPath(label, node), metric))
		}
	}
	require.NoError(t, c.stableTerm(healthy, 0, 1))
	require.NoError(t, writeFile(c.metricPath(healthy, 0), []byte("elastickv_raft_term{group=\"1\"} 5\n")))
	require.ErrorContains(t, c.stableTerm(healthy, 0, 1), "raft term changed on voter 1")
}
