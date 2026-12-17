package store

import (
	"bytes"
	"context"
	"crypto/sha256"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// Never mix transfer observations with a different PREPARE or owner cut.
// Only control rows are retained, not the bulk page or directory namespaces.
func (s *pebbleStore) readV4TransferRows(ctx context.Context, view pebble.Reader, job uint64, role string, brackets []uint64) (map[string][]byte, error) {
	kinds := "x"
	if role == v4TargetRole {
		kinds = "hldns"
	}
	rows := make(map[string][]byte)
	for _, bracket := range brackets {
		if bracket == 0 {
			return nil, errV4ParticipantEvidence
		}
		prefix := v4JobKey(&v4.JobHeader{JobID: job, BracketID: bracket})
		for i := range len(kinds) {
			if err := ctx.Err(); err != nil {
				return nil, errors.WithStack(err)
			}
			key := string(v4MetadataKey(prefix, kinds[i], 0))
			value, err := s.readMigrationControl(view, key)
			if errors.Is(err, pebble.ErrNotFound) {
				continue
			}
			if err != nil {
				return nil, err
			}
			rows[key] = value
		}
	}
	return rows, errors.WithStack(ctx.Err())
}

// V4TerminalDigest compares both applied checkpoints against the coordinator's
// independently reconstructed header. The catalog must check the entire plan.
func (d V4PrepareDecision) V4TerminalDigest(source, target V4PreparedCut, codec v4.Codec, header *v4.JobHeader) ([32]byte, error) {
	var zero [32]byte
	if codec == nil || header == nil || header.JobID != d.JobID || header.BracketID == 0 {
		return zero, errV4Stream
	}
	pair, err := V4PreparedPairDigest(source, target, d.JobID, d.Attempt)
	if err != nil || pair != d.PairDigest || !source.participant.receipt.Prepare.matchesExport(header, d.Profile) {
		return zero, errors.Join(errV4ParticipantEvidence, err)
	}
	job := v4JobKey(header)
	c, err := decodeV4ExportCheckpoint(source.transfer[string(v4MetadataKey(job, 'x', 0))])
	if err != nil || c.Next != zero {
		return zero, errors.Join(errV4Stream, err)
	}
	return target.verifyTerminal(codec, header, d, c)
}

func (target V4PreparedCut) verifyTerminal(codec v4.Codec, header *v4.JobHeader, d V4PrepareDecision, c v4ExportCheckpoint) ([32]byte, error) {
	var zero [32]byte
	job := v4JobKey(header)
	im := v4DataImage{streams: map[string]bool{string(job): true}, get: func(key []byte) ([]byte, error) {
		row, ok := target.transfer[string(key)]
		if !ok {
			return nil, ErrKeyNotFound
		}
		return row, nil
	}}
	stored, err := readV4StoredProfile(im.get, job)
	if err != nil || v4StreamSeed(stored.header, stored.profile) != c.Seed {
		return zero, errors.Join(errV4Stream, err)
	}
	if err := stored.verifyTransferHeader(codec, header, d); err != nil {
		return zero, err
	}
	cut, err := im.cut(string(job))
	if err != nil || cut.header != stored.digest || cut.root != c.Chain || cut.last != c.Sequence {
		return zero, errors.Join(errV4Stream, err)
	}
	raw := target.transfer[string(v4MetadataKey(job, 's', 0))]
	if err := cut.verifyTerminalSeal(codec, raw, header.PhysicalEnd); err != nil {
		return zero, err
	}
	return sha256.Sum256(append(bytes.Clone(c.Chain[:]), raw...)), nil
}

func (s v4StoredProfile) verifyTransferHeader(codec v4.Codec, expected *v4.JobHeader, d V4PrepareDecision) error {
	var auth v4.AuthenticatedHeader
	if err := codec.DecodeAuthenticatedHeader(s.header, &auth); err != nil {
		return errors.WithStack(err)
	}
	if !codec.EqualJobHeaders(auth.Header, expected) || !bytes.Equal(auth.AuthorityProof, d.PairDigest[:]) {
		return errV4ParticipantEvidence
	}
	profile, err := decodeV4Profile(s.profile, s.digest)
	if err != nil || profile != d.Profile {
		return errors.Join(errV4Stream, err)
	}
	return nil
}

func (c v4DataCut) verifyTerminalSeal(codec v4.Codec, raw, end []byte) error {
	var seal v4.Seal
	if err := codec.DecodeSeal(raw, &seal); err != nil {
		return errors.Join(errV4Stream, err)
	}
	if seal.TerminalSequence != c.last || !bytes.Equal(seal.HeaderDigest, c.header[:]) || !bytes.Equal(seal.RangeEnd, end) {
		return errV4Stream
	}
	return nil
}
