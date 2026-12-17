package store

import (
	"bytes"
	"encoding/binary"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
)

type V4ResumePoint struct {
	Sequence uint64
	Prior    *v4.Cursor
	Terminal bool
}

func (c V4PreparedCut) TargetState(bracket uint64) (opened, sealed bool) {
	key := v4JobKey(&v4.JobHeader{JobID: c.participant.receipt.Prepare.JobID, BracketID: bracket})
	_, opened = c.transfer[string(v4MetadataKey(key, 'h', 0))]
	_, sealed = c.transfer[string(v4MetadataKey(key, 's', 0))]
	return opened, sealed
}

// Always resume from the last durable target page, not a driver cursor.
func (t *MigrationV4Transfer) ResumeTarget() (V4ResumePoint, error) {
	var point V4ResumePoint
	if t.source != nil || v4IndexedScope(t.ctx, t.st) == nil {
		return point, ErrMigrationOwnership
	}
	s := t.job
	raw, err := readV4Metadata(t.ctx, t.st, s.key('h', 0))
	if err != nil || !bytes.Equal(raw, s.header) {
		return point, errors.Join(errV4Stream, err)
	}
	last, _, err := s.progress(t.ctx, t.st)
	if err != nil || last+1 == 0 {
		return point, errors.Join(errV4Stream, err)
	}
	if last == 0 {
		return V4ResumePoint{Sequence: 1}, nil
	}
	page, err := s.readProjectedPage(t.ctx, t.st, last)
	if err != nil {
		return point, err
	}
	return V4ResumePoint{Sequence: last + 1, Prior: page.NextCursor.Clone(), Terminal: page.Terminal}, nil
}

// A nil witness means this exact digest must first be committed at source.
func (t *MigrationV4Transfer) PreviewExport(point V4ResumePoint) (page, witness []byte, err error) {
	if point.Terminal || point.Sequence == 0 || t.source == nil || v4IndexedScope(t.ctx, t.st) == nil {
		return nil, nil, ErrMigrationOwnership
	}
	c, err := t.exportCheckpoint()
	if err != nil {
		return nil, nil, err
	}
	page, digest, err := t.ExportPage(point.Sequence, point.Prior)
	if err != nil || !c.accepts(point.Sequence, point.Prior, digest) {
		return nil, nil, errors.Join(errV4Stream, err)
	}
	if c.Sequence != point.Sequence {
		return page, nil, nil
	}
	witness, err = binary.Append(nil, binary.BigEndian, c)
	return page, witness, errors.WithStack(err)
}
