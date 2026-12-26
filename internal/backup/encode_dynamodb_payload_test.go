package backup

import (
	"encoding/json"
	"strings"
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

func BenchmarkDynamoNested(b *testing.B) {
	for _, tc := range []struct{ name, prefix, suffix string }{
		{"flat", "", ""}, {"list", strings.Repeat(`{"L":[`, 31), strings.Repeat(`]}`, 31)}, {"map", strings.Repeat(`{"M":{"k":`, 31), strings.Repeat(`}}`, 31)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			data := []byte(tc.prefix + `{"S":"` + strings.Repeat("x", 128<<10) + `"}` + tc.suffix)
			b.ReportAllocs()
			for b.Loop() {
				var attr publicAttribute
				require.NoError(b, json.Unmarshal(data, &attr))
				_, err := publicToAttributeValue(attr)
				require.NoError(b, err)
			}
		})
	}
}

func TestDynamoNestedAttributeStream(t *testing.T) {
	var attr publicAttribute
	require.NoError(t, json.Unmarshal([]byte(`{"L":[{"M":{"x":{"L":[{"S":"leaf"}]},"y":{"BOOL":true}}},{"N":"01"}]}`), &attr))
	av, err := publicToAttributeValue(attr)
	require.NoError(t, err)
	list := av.GetL().GetValues()
	require.Len(t, list, 2)
	m := list[0].GetM().GetValues()
	require.Equal(t, "leaf", m["x"].GetL().GetValues()[0].GetS())
	require.True(t, m["y"].GetBoolValue())
	require.Equal(t, "01", list[1].GetN())
	for _, raw := range []string{`{"L":[{}]}`, `{"M":{"x":{"N":"1","S":"2"}}}`, `{"L":[{"M":[]}]}`, `{"M":{"a":{"L":{}}}}`} {
		attr = nil
		require.NoError(t, json.Unmarshal([]byte(raw), &attr))
		_, err = publicToAttributeValue(attr)
		require.ErrorIs(t, err, ErrDDBEncodeInvalidItem)
	}
}

func TestDynamoNestedRepeatedTag(t *testing.T) {
	var attr publicAttribute
	require.NoError(t, json.Unmarshal([]byte(`{"L":[{"S":"first","S":"last"}]}`), &attr))
	av, err := publicToAttributeValue(attr)
	require.NoError(t, err)
	require.Equal(t, "last", av.GetL().GetValues()[0].GetS())
}

func TestDynamoNestedOverwrittenInvalidValues(t *testing.T) {
	for _, raw := range []string{
		`{"L":[{"S":null,"S":"last"}]}`,
		`{"L":[{"M":{"x":{"S":null},"x":{"S":"last"}}}]}`,
		`{"L":[{"L":null,"L":[{"S":"last"}]}]}`,
	} {
		var attr publicAttribute
		require.NoError(t, json.Unmarshal([]byte(raw), &attr))
		av, err := publicToAttributeValue(attr)
		require.NoError(t, err, raw)
		child := av.GetL().GetValues()[0]
		if child.GetM() != nil {
			child = child.GetM().GetValues()["x"]
		}
		if child.GetL() != nil {
			child = child.GetL().GetValues()[0]
		}
		require.Equal(t, "last", child.GetS())
	}
	for _, raw := range []string{`{"L":[{"S":"first","S":null}]}`, `{"M":{"x":{"S":"first"},"x":{"S":null}}}`, `{"M":{"x":{"N":1},"x":{"N":123}}}`} {
		var attr publicAttribute
		require.NoError(t, json.Unmarshal([]byte(raw), &attr))
		_, err := publicToAttributeValue(attr)
		require.ErrorIs(t, err, ErrDDBEncodeInvalidItem, raw)
	}
}
