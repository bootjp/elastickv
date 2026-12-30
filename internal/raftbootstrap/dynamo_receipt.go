package raftbootstrap

import (
	"bytes"
	"os"
	"strings"

	"github.com/cockroachdb/errors"
)

const dynamoMarkerSuffix = "+ddi1\n"

const legacyEtcdMarker = "etcd\n"

// SplitDynamoReceiptMarker recognizes only canonical extensions. The
// original parser must still reject a truncated or repeated suffix.
func SplitDynamoReceiptMarker(raw string) (string, bool) {
	prefix, ok := strings.CutSuffix(raw, dynamoMarkerSuffix)
	if ok {
		switch base := prefix + "\n"; base {
		case legacyEtcdMarker, MarkerLegacyFenced, MarkerV1, MarkerV2:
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
	if errors.Is(err, ErrInvalid) && readLegacyEngineMarker(dir) != "" {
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
func readLegacyEngineMarker(dir string) string {
	data, present, err := readBoundedFile(dir, MarkerFile, false)
	if err != nil || !present {
		return ""
	}
	// Match the ordinary engine reader's legacy spelling rules. Fenced
	// markers retain their exact spelling, and extensions are never legacy.
	raw := string(data)
	if raw == MarkerLegacyFenced {
		return raw
	}
	plain := strings.TrimSpace(raw)
	if plain == "" || strings.EqualFold(plain, "etcd") {
		return legacyEtcdMarker
	}
	return ""
}

// RequireDynamoReceipts publishes only under the server's exclusive Raft
// directory lock, before transport starts. It cannot create a missing base
// marker or turn an inconsistent bootstrap pair into a valid one.
func (s *Store) RequireDynamoReceipts(expected *Intent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, present, readErr := s.readReceiptEnrollmentMarker(expected == nil)
	old, err := s.inspectMarker(Evidence{}, data, present, readErr)
	if err != nil {
		return err
	}
	if err := matchDynamoReceiptDirectory(old, expected); err != nil {
		return err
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

// An ordinary group may have a readable unprotected marker in a
// legacy mode or spelling. Validate the bootstrap pair before publishing
// the canonical extended marker. Protected markers always use strict reads.
func (s *Store) readReceiptEnrollmentMarker(ordinary bool) ([]byte, bool, error) {
	data, present, err := readBounded(s.dir, MarkerFile)
	if ordinary && (present || errors.Is(err, ErrInvalid)) {
		if legacy := readLegacyEngineMarker(s.dir); legacy != "" {
			return []byte(legacy), true, nil
		}
	}
	return data, present, err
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
