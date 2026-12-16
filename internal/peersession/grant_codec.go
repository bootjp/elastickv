package peersession

import (
	"bytes"

	"github.com/bootjp/elastickv/internal/peersession/wire"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/cockroachdb/errors"
)

func sendGrantFrame(stream grantStream, kind uint8, parts ...[]byte) error {
	e := newEncoder(kind)
	for _, part := range parts {
		e.raw(part)
	}
	body, err := e.result()
	if err != nil {
		return err
	}
	return errors.WithStack(stream.SendMsg(&wire.Frame{Body: body}))
}

func recvGrantFrame(stream grantStream, kind uint8) ([]byte, error) {
	var frame wire.Frame
	if err := stream.RecvMsg(&frame); err != nil {
		return nil, errors.WithStack(err)
	}
	if _, err := newDecoder(frame.Body, kind); err != nil {
		return nil, err
	}
	return frame.Body[len(magic)+1:], nil
}

func validGrantBlob(record []byte) bool {
	return len(record) > 0 && len(record) <= maxBody-len(magic)-1-len(Nonce{})
}

func recvGrantBlob(stream grantStream, kind uint8) (Nonce, []byte, error) {
	var nonce Nonce
	body, err := recvGrantFrame(stream, kind)
	if err != nil {
		return nonce, nil, err
	}
	if len(body) <= len(nonce) {
		return nonce, nil, ErrFormat
	}
	copy(nonce[:], body)
	if nonce == (Nonce{}) {
		return nonce, nil, ErrFormat
	}
	return nonce, body[len(nonce):], nil
}

func recvGrantDigest(stream grantStream, kind uint8, expected raftbootstrap.Digest) error {
	digest, err := recvGrantFrame(stream, kind)
	if err != nil {
		return err
	}
	if !bytes.Equal(digest, expected[:]) {
		return ErrDenied
	}
	return nil
}
