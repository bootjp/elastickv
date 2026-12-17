package store

import (
	"bytes"
	"crypto/sha256"
	"encoding"
	"encoding/binary"
	"hash"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
)

// One fixed-size control record per stream. Both groups advance the legacy
// concatenated event hash independently, atomically with their page checkpoint.
// sha256's binary encoding includes the partial block, so use the same
// protected metadata path as the pages, never a plaintext external receipt.
type v4SealProgress struct {
	Sequence, Events uint64
	Seed, Chain      [32]byte
	Terminal         bool
	State            [108]byte // SHA-256 marshal format: tag, 8 words, partial block, length.
}

func (t *MigrationV4Transfer) readSealProgress() (v4SealProgress, error) {
	var p v4SealProgress
	raw, err := readV4Metadata(t.ctx, t.st, t.job.key('g', 0))
	if err != nil {
		return p, err
	}
	return decodeSealProgress(raw)
}

func decodeSealProgress(raw []byte) (v4SealProgress, error) {
	var p v4SealProgress
	size := binary.Size(p)
	if len(raw) != size+sha256.Size || sha256.Sum256(raw[:size]) != [32]byte(raw[size:]) {
		return p, errV4Stream
	}
	if err := binary.Read(bytes.NewReader(raw), binary.BigEndian, &p); err != nil {
		return p, errors.WithStack(err)
	}
	if p.Sequence == 0 {
		return p, errV4Stream
	}
	_, err := p.hasher()
	return p, err
}

func (p v4SealProgress) hasher() (hash.Hash, error) {
	h := sha256.New()
	if p.Sequence == 0 {
		return h, nil
	}
	decoder, ok := h.(encoding.BinaryUnmarshaler)
	if !ok {
		return nil, ErrNotSupported
	}
	if err := decoder.UnmarshalBinary(p.State[:]); err != nil {
		return nil, errors.Join(errV4Stream, err)
	}
	return h, nil
}
func (p *v4SealProgress) extend(codec v4.Codec, page *v4.Page) error {
	raw, err := codec.EncodeEvents(page.OrderedEvents)
	if err != nil {
		return errors.WithStack(err)
	}
	h, err := p.hasher()
	if err != nil {
		return err
	}
	if _, err := h.Write(raw); err != nil {
		return errors.WithStack(err)
	}
	encoder, ok := h.(encoding.BinaryMarshaler)
	if !ok {
		return ErrNotSupported
	}
	state, err := encoder.MarshalBinary()
	if err != nil || len(state) != len(p.State) {
		return errors.Join(errV4Stream, err)
	}
	copy(p.State[:], state)
	n := uint64(len(page.OrderedEvents.Events))
	if p.Events+n < p.Events {
		return errV4Stream
	}
	p.Sequence, p.Events, p.Terminal = page.Sequence, p.Events+n, page.Terminal
	return nil
}
func (t *MigrationV4Transfer) advanceSealProgress(c v4ExportCheckpoint, page *v4.Page) error {
	key := t.job.key('g', 0)
	p, err := t.readSealProgress()
	if c.Sequence == 1 && errors.Is(err, ErrKeyNotFound) {
		p.Seed, p.Chain = c.Seed, c.Seed
		if err := t.reserveSealProgress(key); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	if !p.acceptsNext(c, len(page.OrderedEvents.Events) > 0) {
		return errV4Stream
	}
	if err := p.extend(t.job.codec, page); err != nil {
		return err
	}
	p.Chain = c.Chain
	raw, err := binary.Append(nil, binary.BigEndian, p)
	if err != nil {
		return errors.WithStack(err)
	}
	sum := sha256.Sum256(raw)
	return stageV4Metadata(t.ctx, t.st, key, append(raw, sum[:]...))
}

func (p v4SealProgress) acceptsNext(c v4ExportCheckpoint, nonempty bool) bool {
	return p.Sequence+1 == c.Sequence && !p.Terminal && p.Seed == c.Seed && v4PageChain(p.Chain, c.Page, nonempty) == c.Chain
}
func (t *MigrationV4Transfer) reserveSealProgress(key []byte) error {
	budget, err := v4AdmissionBudget(t.ctx, t.st, false)
	if err != nil || !budget.certified {
		return errors.Join(ErrInvalidExportBudget, err)
	}
	budget.add(len(key), binary.Size(v4SealProgress{})+sha256.Size)
	return budget.stage(t.ctx, t.st)
}
func (t *MigrationV4Transfer) checkpointSeal(seq uint64, chain, seed [32]byte) (*v4.Seal, error) {
	p, err := t.readSealProgress()
	if err != nil || !p.Terminal || seq == 0 || p.Sequence != seq || p.Chain != chain || p.Seed != seed {
		return nil, errors.Join(errV4Stream, err)
	}
	h, err := p.hasher()
	if err != nil {
		return nil, err
	}
	return &v4.Seal{HeaderDigest: bytes.Clone(t.job.headerDigest[:]), RangeEnd: bytes.Clone(t.job.end), TerminalSequence: seq, EventCount: p.Events, StreamDigest: h.Sum(nil)}, nil
}

func (t *MigrationV4Transfer) SourceCheckpointSeal() (*v4.Seal, error) {
	if t.source == nil || v4IndexedScope(t.ctx, t.st) == nil {
		return nil, ErrMigrationOwnership
	}
	c, err := t.exportCheckpoint()
	if err != nil || c.Next != [32]byte{} {
		return nil, errors.Join(errV4Stream, err)
	}
	return t.checkpointSeal(c.Sequence, c.Chain, c.Seed)
}
func (t *MigrationV4Transfer) StageCheckpointSeal(raw []byte) error {
	if t.source != nil || v4IndexedScope(t.ctx, t.st) == nil {
		return ErrMigrationOwnership
	}
	var expected v4.Seal
	if err := t.job.codec.DecodeSeal(raw, &expected); err != nil {
		return errors.WithStack(err)
	}
	actual, err := t.targetCheckpointSeal()
	if err != nil || !actual.Equal(&expected) {
		return errors.Join(errV4Stream, err)
	}
	return t.persistProjectedSeal(raw)
}
func (t *MigrationV4Transfer) targetCheckpointSeal() (*v4.Seal, error) {
	s := t.job
	job := string(s.job)
	im := v4DataImage{streams: map[string]bool{job: true}, get: func(key []byte) ([]byte, error) { return readV4Metadata(t.ctx, t.st, key) }}
	cut, err := im.cut(job)
	if err != nil || cut.header != s.headerDigest {
		return nil, errors.Join(errV4Stream, err)
	}
	stored, err := readV4StoredProfile(im.get, s.job)
	if err != nil || !bytes.Equal(stored.header, s.header) {
		return nil, errors.Join(errV4Stream, err)
	}
	return t.checkpointSeal(cut.last, cut.root, v4StreamSeed(stored.header, stored.profile))
}
