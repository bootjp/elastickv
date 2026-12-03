package adapter

import (
	"fmt"
	"testing"

	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestScanPageLimitOverrideAcrossAdapters(t *testing.T) {
	t.Setenv(store.ScanPageLimitEnv, "2")
	limit, err := rawScanLimit(2)
	require.NoError(t, err)
	require.Equal(t, 2, limit)
	_, err = rawScanLimit(3)
	require.Error(t, err)
	require.Equal(t, 2, defaultBackupConfig().scanPageSize)

	s, _ := redisPropagationServer(t)
	for _, name := range []string{"a", "b", "c"} {
		redisPropagationCommand(t, s, cmdSet, name, "value")
	}
	scan := redisPropagationCommand(t, s, cmdScan, "0", "COUNT", "8")
	require.Equal(t, "*2\r\n$1\r\n2\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n", scan.raw.String())

	schema, dynamo, tracking := newStreamingTestServer(t, false)
	writer := newDynamoFixtureWriter(t, tracking)
	writer.writeSchema(schema)
	for i := range 3 {
		writer.writeItem(schema, map[string]attributeValue{
			"pk": newStringAttributeValue(fmt.Sprintf("pk-%d", i)),
			"sk": newStringAttributeValue("row"),
		})
	}
	page, err := dynamo.scanItems(t.Context(), scanInput{TableName: schema.TableName})
	require.NoError(t, err)
	require.Len(t, page.items, 2)
	require.NotEmpty(t, page.lastEvaluatedKey)
	next, err := dynamo.scanItems(t.Context(), scanInput{TableName: schema.TableName, ExclusiveStartKey: page.lastEvaluatedKey})
	require.NoError(t, err)
	require.Len(t, next.items, 1)
	for _, limit := range tracking.scanLimits {
		require.LessOrEqual(t, limit, 2)
	}
}
