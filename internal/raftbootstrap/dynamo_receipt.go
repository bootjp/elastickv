package raftbootstrap

import (
	"bytes"
	"os"
	"strings"

	"github.com/cockroachdb/errors"
)

const dynamoMarkerSuffix = "+ddi1\n"

// SplitDynamoReceiptMarker recognizes only canonical extensions. The
// original parser must still reject a truncated or repeated suffix.
func SplitDynamoReceiptMarker(raw string) (string, bool) {
	prefix, ok := strings.CutSuffix(raw, dynamoMarkerSuffix)
	if ok {
		switch base := prefix + "\n"; base {
		case "etcd\n", MarkerLegacyFenced, MarkerV1, MarkerV2:
			return base, true
		}
	}
	return raw, false
}

// WithDynamoReceiptMarker preserves an existing barrier when publishing a
// different engine generation. Its input is a validated base marker.
func WithDynamoReceiptMarker(base string, required bool) string {
	if !required {
		return base
	}
	return strings.TrimSuffix(base, "\n") + dynamoMarkerSuffix
}

// DynamoReceiptFence reports the negotiated wire mode from disk. A missing
// file is possible in a fresh engine or when using the embedded API.
func DynamoReceiptFence(dir string) (bool, error) {
	data, present, err := readBounded(dir, MarkerFile)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if errors.Is(err, ErrInvalid) && isCopiedLegacyEngineMarker(dir) {
		return false, nil
	}
	if err != nil || !present {
		return false, errors.WithStack(err)
	}
	_, required := SplitDynamoReceiptMarker(string(data))
	if !required && bytes.Contains(data, []byte("+ddi")) {
		return false, ErrUnsupported
	}
	return required, nil
}

// Ordinary engine markers predate the stricter receipt fence. Preserve
// startup of conventional copies of those markers without accepting a
// protected or receipt-required marker in the legacy file mode.
func isCopiedLegacyEngineMarker(dir string) bool {
	data, present, err := readBoundedFile(dir, MarkerFile, false)
	if err != nil || !present {
		return false
	}
	// Match the ordinary engine reader's legacy spelling rules. Fenced
	// markers retain their exact spelling, and extensions are never legacy.
	raw := string(data)
	plain := strings.TrimSpace(raw)
	return raw == MarkerLegacyFenced || plain == "" || strings.EqualFold(plain, "etcd")
}

// RequireDynamoReceipts publishes only under the server's exclusive Raft
// directory lock, before transport starts. It cannot create a missing base
// marker or turn an inconsistent bootstrap pair into a valid one.
func (s *Store) RequireDynamoReceipts(expected *Intent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	old, err := s.inspect(Evidence{})
	if err != nil {
		return err
	}
	if err := matchDynamoReceiptDirectory(old, expected); err != nil {
		return err
	}
	data, present, err := readBounded(s.dir, MarkerFile)
	if err != nil || !present {
		return errors.Join(ErrInconsistent, err)
	}
	base, required := SplitDynamoReceiptMarker(string(data))
	if required {
		// A previous crash or error could have followed the rename but
		// preceded its directory sync. Complete it before advertising.
		dir, err := s.ops.openDir(s.dir)
		if err != nil {
			return errors.WithStack(err)
		}
		return errors.WithStack(errors.CombineErrors(dir.Sync(), dir.Close()))
	}
	return s.replace(MarkerFile, []byte(WithDynamoReceiptMarker(base, true)))
}

func matchDynamoReceiptDirectory(old Inspection, expected *Intent) error {
	if expected == nil {
		if old.Marker != MarkerLegacy || old.Intent != nil {
			return ErrInconsistent
		}
		return nil
	}
	if old.Marker != MarkerRequired || old.Intent == nil {
		return ErrInconsistent
	}
	encoded, err := MarshalIntent(*expected)
	if err != nil {
		return err
	}
	actual, err := MarshalIntent(*old.Intent)
	if err != nil || !bytes.Equal(encoded, actual) {
		return errors.Join(ErrInconsistent, err)
	}
	return nil
}
