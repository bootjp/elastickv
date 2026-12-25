package adapter

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDynamoReadPageResponse(t *testing.T) {
	key := "next"
	for _, tc := range []struct {
		name string
		last map[string]attributeValue
		want string
	}{
		{"empty", map[string]attributeValue{}, `{"Items":[],"Count":0,"ScannedCount":3}`},
		{"filtered page with cursor", map[string]attributeValue{"pk": {S: &key}}, `{"Items":[],"Count":0,"ScannedCount":3,"LastEvaluatedKey":{"pk":{"S":"next"}}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := &dynamoRequestMetricsState{}
			ctx := context.WithValue(t.Context(), dynamoRequestMetricsContextKey{}, state)
			req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/", nil)
			w := httptest.NewRecorder()
			new(DynamoDBServer).writeReadPage(w, req, "items", &queryOutput{items: []map[string]attributeValue{}, scannedCount: 3, lastEvaluatedKey: tc.last})
			require.Equal(t, http.StatusOK, w.Code)
			require.JSONEq(t, tc.want, w.Body.String())
			metrics := state.tableMetrics()["items"]
			require.Zero(t, metrics.ReturnedItems)
			require.Equal(t, 3, metrics.ScannedItems)
		})
	}
}
