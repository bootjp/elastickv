package raftbootstrap

import (
	"bytes"
	"os"
	"strings"

	"github.com/cockroachdb/errors"
)

const legacyEtcdMarker = "etcd\n"

// RequiredFeatures is the set of formats a group must preserve on disk
// and negotiate on every Raft message. Both upgrades are irreversible.
type RequiredFeatures struct {
	DynamoReceipts bool
	TxnOwners      bool
}

func (r RequiredFeatures) With(other RequiredFeatures) RequiredFeatures {
	return RequiredFeatures{
		DynamoReceipts: r.DynamoReceipts || other.DynamoReceipts,
		TxnOwners:      r.TxnOwners || other.TxnOwners,
	}
}

// SplitFeatureMarker recognizes only canonical extensions. A truncated,
// repeated or reordered suffix must still fail the base marker parser.
func SplitFeatureMarker(raw string) (string, RequiredFeatures) {
	line, ok := strings.CutSuffix(raw, "\n")
	if !ok {
		return raw, RequiredFeatures{}
	}
	line, owned := strings.CutSuffix(line, "+own1")
	line, receipts := strings.CutSuffix(line, "+ddi1")
	switch base := line + "\n"; base {
	case legacyEtcdMarker, MarkerLegacyFenced, MarkerV1, MarkerV2:
		return base, RequiredFeatures{DynamoReceipts: receipts, TxnOwners: owned}
	default:
		return raw, RequiredFeatures{}
	}
}

func WithFeatureMarker(base string, required RequiredFeatures) string {
	if required == (RequiredFeatures{}) {
		return base
	}
	line := strings.TrimSuffix(base, "\n")
	if required.DynamoReceipts {
		line += "+ddi1"
	}
	if required.TxnOwners {
		line += "+own1"
	}
	return line + "\n"
}

// A missing marker is possible in a fresh engine or embedded API.
func ReadRequiredFeatures(dir string) (RequiredFeatures, error) {
	data, present, err := readBounded(dir, MarkerFile)
	if errors.Is(err, os.ErrNotExist) {
		return RequiredFeatures{}, nil
	}
	if errors.Is(err, ErrInvalid) && readLegacyEngineMarker(dir) != "" {
		return RequiredFeatures{}, nil
	}
	if err != nil || !present {
		return RequiredFeatures{}, errors.WithStack(err)
	}
	_, required := SplitFeatureMarker(string(data))
	if required == (RequiredFeatures{}) && (bytes.Contains(data, []byte("+ddi")) || bytes.Contains(data, []byte("+own"))) {
		return RequiredFeatures{}, ErrUnsupported
	}
	return required, nil
}

func DynamoReceiptFence(dir string) (bool, error) {
	r, err := ReadRequiredFeatures(dir)
	return r.DynamoReceipts, err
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

func (s *Store) RequireDynamoReceipts(expected *Intent) error {
	return s.RequireFeatures(expected, RequiredFeatures{DynamoReceipts: true})
}

// RequireFeatures runs only under the server's exclusive Raft directory
// lock, before transport starts. It cannot create a missing base marker or
// turn an inconsistent bootstrap pair into a valid one.
func (s *Store) RequireFeatures(expected *Intent, add RequiredFeatures) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, present, readErr := s.readReceiptEnrollmentMarker(expected == nil)
	old, err := s.inspectMarker(Evidence{}, data, present, readErr)
	if err != nil {
		return err
	}
	if err := matchFeatureDirectory(old, expected); err != nil {
		return err
	}
	base, existing := SplitFeatureMarker(string(data))
	required := existing.With(add)
	if existing == required {
		// A previous crash or error could have followed the rename but
		// preceded its directory sync. Complete it before advertising.
		dir, err := s.ops.openDir(s.dir)
		if err != nil {
			return errors.WithStack(err)
		}
		return errors.WithStack(errors.CombineErrors(dir.Sync(), dir.Close()))
	}
	return s.replace(MarkerFile, []byte(WithFeatureMarker(base, required)))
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

func matchFeatureDirectory(old Inspection, expected *Intent) error {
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
