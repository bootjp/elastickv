package store

import (
	"bytes"
	"context"
	"crypto/sha256"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
)

// ExportWitness is read only after the source proposal has been applied.
// It is a consistency check, not a credential for an external caller.
func (c V4PreparedCut) ExportWitness(bracket uint64, page []byte) ([]byte, error) {
	p := c.participant.receipt.Prepare
	if p.Role != v4SourceRole || bracket == 0 {
		return nil, errV4ParticipantEvidence
	}
	key := v4JobKey(&v4.JobHeader{JobID: p.JobID, BracketID: bracket})
	raw := c.transfer[string(v4MetadataKey(key, 'x', 0))]
	checkpoint, err := decodeV4ExportCheckpoint(raw)
	if err != nil || checkpoint.Page != sha256.Sum256(page) {
		return nil, errors.Join(errV4ParticipantEvidence, err)
	}
	return bytes.Clone(raw), nil
}

// StageCheckpointPage joins the independently observed source checkpoint to
// the target chain inside one indexed write. An error must abort the batch.
func (t *MigrationV4Transfer) StageCheckpointPage(raw, witness []byte) error {
	if !t.indexedTarget() {
		return ErrMigrationOwnership
	}
	c, err := decodeV4ExportCheckpoint(witness)
	if err != nil || c.Page != sha256.Sum256(raw) {
		return errors.Join(errV4Stream, err)
	}
	limits, err := t.job.authenticateProfile(t.ctx, t.authority.PageProfile)
	if err != nil {
		return err
	}
	profile, err := t.job.encodeProfile(limits)
	if err != nil || c.Seed != v4StreamSeed(t.job.header, profile) {
		return errors.Join(errV4Stream, err)
	}
	local := *t
	last, _, err := t.job.progress(t.ctx, t.st)
	if err != nil {
		return err
	}
	local.authority.SourcePageEvidence = c.evidence(t.job.headerDigest, limits)
	ack, err := local.StagePage(raw, c.Page)
	if err != nil {
		return err
	}
	// StagePage checks the exact stored bytes and digest on replay. Never
	// compare a historical chain head with the current head or advance twice.
	if c.Sequence <= last {
		return nil
	}
	return t.verifyCheckpointPage(raw, c, ack)
}

func (t *MigrationV4Transfer) indexedTarget() bool {
	return t.source == nil && v4IndexedScope(t.ctx, t.st) != nil
}

func (c v4ExportCheckpoint) evidence(header [32]byte, limits MigrationV4PageLimits) v4SourcePageEvidence {
	return func(_ context.Context, h [32]byte, seq uint64, l MigrationV4PageLimits) (MigrationV4PageEvidence, error) {
		if h != header || seq != c.Sequence || l != limits {
			return MigrationV4PageEvidence{}, errV4Stream
		}
		return MigrationV4PageEvidence{Digest: c.Page}, nil
	}
}

func (t *MigrationV4Transfer) verifyCheckpointPage(raw []byte, c v4ExportCheckpoint, ack *v4.PageAck) error {
	if ack == nil || ack.Sequence != c.Sequence {
		return errV4Stream
	}
	var page v4.Page
	if err := t.job.codec.DecodePage(raw, &page); err != nil || c.Next != v4CursorDigest(page.NextCursor) {
		return errors.Join(errV4Stream, err)
	}
	layout, err := readV4Metadata(t.ctx, t.st, t.job.key('d', 0))
	if err != nil || len(layout) != v4LayoutBytes || !bytes.Equal(layout[:sha256.Size], t.job.headerDigest[:]) || !bytes.Equal(layout[sha256.Size:], c.Chain[:]) {
		return errors.Join(errV4Stream, err)
	}
	return t.advanceSealProgress(c, &page)
}
