package store

import (
	"encoding/binary"

	"github.com/cockroachdb/errors"
)

const v4ExportJobPrefix = "migration-v4/"

func (im *v4DataImage) observeExport(key string) {
	if im.exports == nil {
		im.exports = make(map[string]struct{})
	}
	im.exports[key] = struct{}{}
}

func (c v4ExportCheckpoint) permits(next v4ExportCheckpoint) bool {
	return c == next || (next.Seed == c.Seed && next.Sequence > c.Sequence && c.Next != [32]byte{})
}

// observe has already matched the job prefix and the 'x' kind at its fixed offset.
func (im v4DataImage) readExportCheckpoint(key string) (v4ExportCheckpoint, error) {
	fields := []byte(key[len(v4ExportJobPrefix):])
	if len(fields) != 3*v4SequenceBytes+1 || binary.BigEndian.Uint64(fields[v4SequenceBytes:]) == 0 ||
		binary.BigEndian.Uint64(fields[2*v4SequenceBytes+1:]) != 0 {
		return v4ExportCheckpoint{}, errV4Stream
	}
	job := binary.BigEndian.Uint64(fields)
	if job == 0 {
		return v4ExportCheckpoint{}, errV4Stream
	}
	receiptKey := v4ParticipantKey(job)
	raw, err := im.get(receiptKey)
	if err != nil {
		return v4ExportCheckpoint{}, errors.Join(errV4ParticipantEvidence, err)
	}
	var participant v4SnapshotParticipant
	if err := participant.read(receiptKey, raw); err != nil {
		return v4ExportCheckpoint{}, err
	}
	if participant.receipt.Prepare.Role != v4SourceRole {
		return v4ExportCheckpoint{}, errV4ParticipantEvidence
	}
	raw, err = im.get([]byte(key))
	if err != nil {
		return v4ExportCheckpoint{}, errors.Join(errV4Stream, err)
	}
	return decodeV4ExportCheckpoint(raw)
}

func (im v4DataImage) verifyExportReplacement(old v4DataImage) error {
	for key := range old.exports {
		if _, ok := im.exports[key]; !ok {
			return errV4Stream
		}
	}
	for key := range im.exports {
		next, err := im.readExportCheckpoint(key)
		if err != nil {
			return err
		}
		if _, exists := old.exports[key]; !exists {
			continue
		}
		prior, err := old.readExportCheckpoint(key)
		if err != nil {
			return err
		}
		if !prior.permits(next) {
			return errV4Stream
		}
	}
	return nil
}
