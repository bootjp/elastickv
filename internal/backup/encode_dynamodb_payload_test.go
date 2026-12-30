package backup

import (
	"encoding/json"
	"os"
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

func TestDynamoRepeatedItemAttribute(t *testing.T) {
	root, err := os.OpenRoot(t.TempDir())
	require.NoError(t, err)
	defer func() { require.NoError(t, root.Close()) }()
	const file = "item.json"
	for _, raw := range []string{`{"pk":false,"pk":{"S":"last"}}`, `{"pk":{"N":"2"},"pk":{"S":"last"}}`} {
		require.NoError(t, root.WriteFile(file, []byte(raw), 0600))
		public, readErr := readRootJSONItem(root, file)
		require.NoError(t, readErr)
		item, itemErr := publicToItem(public)
		require.NoError(t, itemErr)
		require.Equal(t, "last", item.GetAttributes()["pk"].GetS())
	}
	require.NoError(t, root.WriteFile(file, []byte(`{"pk":{"S":"first"},"pk":false}`), 0600))
	public, err := readRootJSONItem(root, file)
	require.NoError(t, err)
	_, err = publicToItem(public)
	require.ErrorIs(t, err, ErrDDBEncodeInvalidItem)
}

func TestDynamoOverwrittenNumberRange(t *testing.T) {
	t.Parallel()
	root, err := os.OpenRoot(t.TempDir())
	require.NoError(t, err)
	defer func() { require.NoError(t, root.Close()) }()
	const path = "item.json"
	for _, raw := range []string{
		`{"pk":1e400,"pk":{"S":"last"}}`,
		`{"pk":{"S":-1E+400,"S":"last"}}`,
		`{"pk":{"M":{"x":{"S":1e400},"x":{"S":"last"}}}}`,
		`{"pk":{"L":[{"S":[0,1e400],"S":"last"}]}}`,
		`{"pk":` + strings.Repeat("9", 310) + `,"pk":{"S":"last"}}`,
	} {
		require.NoError(t, root.WriteFile(path, []byte(raw), 0o600))
		_, err = readRootJSONItem(root, path)
		require.ErrorIs(t, err, ErrDDBEncodeInvalidItem, raw)
	}
	for _, raw := range []string{
		`{"pk":1e300,"pk":{"S":"last"}}`,
		`{"pk":-1e-500,"pk":{"S":"last"}}`,
		`{"pk":{"S":1e2,"S":"last"}}`,
		`{"pk":{"S":"1e400" ,"S":"last"}}`,
		`{"pk":{"M":{"x":{"S":123},"x":{"S":"last"}}}}`,
	} {
		require.NoError(t, root.WriteFile(path, []byte(raw), 0o600))
		public, readErr := readRootJSONItem(root, path)
		require.NoError(t, readErr, raw)
		_, itemErr := publicToItem(public)
		require.NoError(t, itemErr, raw)
	}
}

func TestDynamoBareNumbersAfterEscapedStrings(t *testing.T) {
	t.Parallel()
	var item map[string]itemAttribute
	raw := []byte(`{"id":{"S":"abc\\"},"n":{"N":"1e400"},"text":{"S":"\"123\u0034"}}`)
	require.NoError(t, json.Unmarshal(raw, &item))
	decoded, err := publicToItem(item)
	require.NoError(t, err)
	require.Equal(t, "1e400", decoded.GetAttributes()["n"].GetN())
	require.Equal(t, "\"1234", decoded.GetAttributes()["text"].GetS())
	for _, raw := range []string{
		`{"id":{"L":[{"S":"a\\"},1e400]},"id":{"S":"x"}}`,
		`{"id":{"M":{"a\"b":{"N":-1e400}}},"id":{"S":"x"}}`,
	} {
		require.Error(t, json.Unmarshal([]byte(raw), &item), raw)
	}
}

func BenchmarkDynamoPublicItem(b *testing.B) {
	for _, tc := range []struct{ name, body string }{
		{"small", `{"id":{"S":"abc"},"version":{"N":"12"},"ok":{"BOOL":true}}`},
		{"large", `{"id":{"S":"test"},"data":{"S":"` + strings.Repeat("x", 128<<10) + `"}}`},
		{"nested", `{"id":{"S":"test"},"data":` + strings.Repeat(`{"L":[`, 31) + `{"S":"value"}` + strings.Repeat(`]}`, 31) + `}`},
	} {
		data := []byte(tc.body)
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				var item map[string]itemAttribute
				if err := json.Unmarshal(data, &item); err != nil {
					b.Fatal(err)
				}
				if _, err := publicToItem(item); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
