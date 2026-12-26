package backup

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDynamoAttributePayloadRejectsInvalidTypes(t *testing.T) {
	for _, raw := range []string{
		"null", "{}", `{"S":"x","BOOL":true}`, `{"S":null}`, `{"N":1}`, `{"B":null}`,
		`{"BOOL":null}`, `{"NULL":null}`, `{"L":null}`, `{"L":[null]}`, `{"M":null}`, `{"M":{"key":null}}`,
		`{"SS":[null]}`, `{"NS":[1]}`, `{"BS":[null]}`, `{"SS":null}`, `{"L":[{"M":{"x":{"BOOL":"false"}}}]}`,
	} {
		var attr publicAttribute
		require.NoError(t, json.Unmarshal([]byte(raw), &attr))
		_, err := publicToAttributeValue(attr)
		require.ErrorIs(t, err, ErrDDBEncodeInvalidItem, raw)
	}
}
