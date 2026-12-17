package store

import (
	"bytes"

	"github.com/cockroachdb/errors"
)

// Check the candidate independently: a fresh learner has no prior progress.
func (im v4DataImage) requireSealProgress() error {
	const size = len(v4ExportJobPrefix) + 2*v4SequenceBytes
	for key := range im.exports {
		if _, ok := im.sealProgress[string(v4MetadataKey([]byte(key[:size]), 'g', 0))]; !ok {
			return errV4Stream
		}
	}
	for job, dedicated := range im.streams {
		if !dedicated {
			continue
		}
		if _, ok := im.sealProgress[string(v4MetadataKey([]byte(job), 'g', 0))]; ok {
			continue
		}
		// V10 had dedicated pages but no indexed transfer protocol.
		raw, err := im.get([]byte(migrationMarker))
		if err != nil {
			return errors.Join(errV4Stream, err)
		}
		route, err := DecodeRouteActivationRecord(raw)
		if err != nil || route.DedicatedControl || !route.DedicatedData {
			return errors.Join(errV4Stream, err)
		}
		return nil
	}
	return nil
}

func (im v4DataImage) verifySealReplacement(old v4DataImage) error {
	if err := im.requireSealProgress(); err != nil {
		return err
	}
	for k := range old.sealProgress {
		if _, ok := im.sealProgress[k]; !ok {
			return errV4Stream
		}
	}
	for k := range im.sealProgress {
		p, err := im.sealCheckpoint(k)
		if err != nil {
			return err
		}
		if _, ok := old.sealProgress[k]; !ok {
			continue
		}
		prior, err := old.sealCheckpoint(k)
		if err != nil {
			return err
		}
		if !prior.permits(p) {
			return errV4Stream
		}
	}
	return nil
}

func (p v4SealProgress) permits(next v4SealProgress) bool {
	return p == next || (!p.Terminal && p.Seed == next.Seed && p.Sequence < next.Sequence && p.Events <= next.Events)
}

func (im v4DataImage) sealCheckpoint(k string) (v4SealProgress, error) {
	const size = len(v4ExportJobPrefix) + 2*v4SequenceBytes
	var p v4SealProgress
	job := []byte(k[:size])
	if !bytes.Equal(v4MetadataKey(job, 'g', 0), []byte(k)) {
		return p, errV4Stream
	}
	raw, err := im.get([]byte(k))
	if err != nil {
		return p, err
	}
	p, err = decodeSealProgress(raw)
	if err != nil {
		return p, err
	}
	return p, im.matchSealCheckpoint(job, p)
}

func (im v4DataImage) matchSealCheckpoint(job []byte, p v4SealProgress) error {
	x := string(v4MetadataKey(job, 'x', 0))
	if _, ok := im.exports[x]; ok {
		c, err := im.readExportCheckpoint(x)
		if err != nil || !p.matchesExport(c) {
			return errors.Join(errV4Stream, err)
		}
		return nil
	}
	cut, err := im.cut(string(job))
	if err != nil || cut.last != p.Sequence || cut.root != p.Chain {
		return errors.Join(errV4Stream, err)
	}
	seed, err := v4DataSeed(im.get, job, cut.header)
	if err != nil || seed != p.Seed {
		return errors.Join(errV4Stream, err)
	}
	return nil
}

func (p v4SealProgress) matchesExport(c v4ExportCheckpoint) bool {
	return p.Seed == c.Seed && p.Chain == c.Chain && p.Sequence == c.Sequence && p.Terminal == (c.Next == [32]byte{})
}
