package peersession

import (
	"bytes"
	"io"
	"testing"

	"github.com/bootjp/elastickv/internal/peersession/wire"
	"github.com/cockroachdb/errors"
	"pgregory.net/rapid"
)

type grantCodecStream struct {
	body []byte
}

func (s *grantCodecStream) SendMsg(v any) error {
	frame, ok := v.(*wire.Frame)
	if !ok {
		return ErrFormat
	}
	s.body = bytes.Clone(frame.Body)
	return nil
}

func (s *grantCodecStream) RecvMsg(v any) error {
	frame, ok := v.(*wire.Frame)
	if !ok {
		return ErrFormat
	}
	if s.body == nil {
		return io.EOF
	}
	frame.Body = bytes.Clone(s.body)
	return nil
}

func TestLearnerGrantBlobCodec(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		var nonce Nonce
		copy(nonce[:], rapid.SliceOfN(rapid.Byte(), len(nonce), len(nonce)).Draw(t, "nonce"))
		nonce[0] = 1
		record := rapid.SliceOfN(rapid.Byte(), 1, 512).Draw(t, "record")
		var stream grantCodecStream
		if err := sendGrantFrame(&stream, grantOfferKind, nonce[:], record); err != nil {
			t.Fatal(err)
		}
		got, body, err := recvGrantBlob(&stream, grantOfferKind)
		if err != nil || got != nonce || !bytes.Equal(body, record) {
			t.Fatalf("grant round trip changed nonce or payload: %v", err)
		}
		if _, _, err := recvGrantBlob(&stream, grantRequestKind); !errors.Is(err, ErrFormat) {
			t.Fatalf("expected frame-kind rejection, got %v", err)
		}
		clear(stream.body[len(magic)+1 : len(magic)+1+len(nonce)])
		if _, _, err := recvGrantBlob(&stream, grantOfferKind); !errors.Is(err, ErrFormat) {
			t.Fatalf("expected zero-nonce rejection, got %v", err)
		}
	})
}
