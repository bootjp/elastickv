package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"testing"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/stretchr/testify/require"
)

func TestV4SealProgressAcrossPages(t *testing.T) {
	var p v4SealProgress
	var stream []byte
	for i := 1; i <= 4; i++ {
		events := &v4.Events{}
		if i != 2 {
			events.Events = []*v4.Event{{RawKey: []byte("m"), OriginalTS: uint64(5 - i), Kind: v4Value, Payload: bytes.Repeat([]byte{byte(i)}, 55*i)}}
		}
		raw, err := testV4Codec.EncodeEvents(events)
		require.NoError(t, err)
		stream = append(stream, raw...)
		require.NoError(t, p.extend(testV4Codec, &v4.Page{Sequence: uint64(i), OrderedEvents: events, Terminal: i == 4}))
		encoded, err := binary.Append(nil, binary.BigEndian, p)
		require.NoError(t, err)
		sum := sha256.Sum256(encoded)
		encoded = append(encoded, sum[:]...)
		restored, err := decodeSealProgress(encoded)
		require.NoError(t, err)
		require.Equal(t, p, restored)
		p = restored
		encoded[92]++
		_, err = decodeSealProgress(encoded)
		require.ErrorIs(t, err, errV4Stream)
	}
	h, err := p.hasher()
	require.NoError(t, err)
	require.Equal(t, sha256.Sum256(stream), [32]byte(h.Sum(nil)))
	require.EqualValues(t, 3, p.Events)
	require.True(t, p.Terminal)
}
