package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"strings"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

const v4LayoutBytes = 2 * sha256.Size

type v4StoredProfile struct {
	header, profile []byte
	digest          [sha256.Size]byte
}

func readV4StoredProfile(get func([]byte) ([]byte, error), job []byte) (v4StoredProfile, error) {
	header, err := get(v4MetadataKey(job, 'h', 0))
	if err != nil {
		return v4StoredProfile{}, errors.Join(errV4Stream, err)
	}
	raw, jobID, bracket := v4.StoredJobHeader(header)
	if raw == nil || !bytes.Equal(job, v4JobKey(&v4.JobHeader{JobID: jobID, BracketID: bracket})) {
		return v4StoredProfile{}, errV4Stream
	}
	digest := sha256.Sum256(raw)
	profile, err := get(v4MetadataKey(job, 'l', 0))
	if err != nil {
		return v4StoredProfile{}, errors.Join(errV4Stream, err)
	}
	if _, err := decodeV4Profile(profile, digest); err != nil {
		return v4StoredProfile{}, err
	}
	return v4StoredProfile{header: header, profile: profile, digest: digest}, nil
}

func v4DataSeed(get func([]byte) ([]byte, error), job []byte, digest [sha256.Size]byte) ([sha256.Size]byte, error) {
	stored, err := readV4StoredProfile(get, job)
	if err != nil || stored.digest != digest {
		return [sha256.Size]byte{}, errors.Join(errV4Stream, err)
	}
	return v4StreamSeed(stored.header, stored.profile), nil
}

func v4StreamSeed(header, profile []byte) [sha256.Size]byte {
	h := sha256.Sum256(header)
	return sha256.Sum256(append(h[:], profile...))
}

// Each indexed page application commits both the authenticated page digest
// and whether the page emitted events. Directory placement is thus covered
// even when scan-only pages occur between two nonempty pages.
func v4PageChain(previous, digest [sha256.Size]byte, indexed bool) [sha256.Size]byte {
	var buf [v4LayoutBytes + 1]byte
	copy(buf[:], previous[:])
	copy(buf[sha256.Size:], digest[:])
	if indexed {
		buf[v4LayoutBytes] = 1
	}
	return sha256.Sum256(buf[:])
}

type v4DataImage struct {
	sealProgress map[string]struct{}
	get          func([]byte) ([]byte, error)
	streams      map[string]bool     // true when the job has a dedicated layout
	exports      map[string]struct{} // source checkpoint keys, including malformed suffixes
	rows         uint64
}

func (im *v4DataImage) observe(k string) {
	const jobSize = len(v4ExportJobPrefix) + 2*v4SequenceBytes
	if strings.HasPrefix(k, v4DataPrefix) {
		im.rows++
		return
	}
	if len(k) <= jobSize || !strings.HasPrefix(k, v4ExportJobPrefix) {
		return
	}
	if k[jobSize] == 'x' {
		im.observeExport(k)
		return
	}
	if im.observeSeal(k, jobSize) {
		return
	}
	im.observeLayout(k, jobSize)
}

func (im *v4DataImage) observeSeal(k string, jobSize int) bool {
	if k[jobSize] != 'g' {
		return false
	}
	if im.sealProgress == nil {
		im.sealProgress = make(map[string]struct{})
	}
	im.sealProgress[k] = struct{}{}
	return true
}

func (im *v4DataImage) observeLayout(k string, jobSize int) {
	if len(k) == jobSize+1+v4SequenceBytes {
		switch k[jobSize] {
		case 'd':
			im.streams[k[:jobSize]] = true
		case 'n':
			if binary.BigEndian.Uint64([]byte(k[jobSize+1:])) == 0 && !im.streams[k[:jobSize]] {
				im.streams[k[:jobSize]] = false
			}
		}
	}
}

func memoryDataImage(rows map[string][]byte) v4DataImage {
	im := v4DataImage{streams: make(map[string]bool), get: func(k []byte) ([]byte, error) {
		v, ok := rows[string(k)]
		if !ok {
			return nil, ErrKeyNotFound
		}
		return v, nil
	}}
	for k := range rows {
		im.observe(k)
	}
	return im
}

func (s *pebbleStore) dataImage() (im v4DataImage, err error) {
	im = v4DataImage{streams: make(map[string]bool), get: s.readControlMetadataLocked}
	prefix := s.keys.meta([]byte(RaftControlMetadataPrefix + "migration-v4"))
	it, err := s.db.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: PrefixScanEnd(prefix)})
	if err != nil {
		return im, errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, it.Close()) }()
	for ok := it.First(); ok; ok = it.Next() {
		im.observe(string(s.keys.rawMetadata(it.Key())[len(RaftControlMetadataPrefix):]))
	}
	return im, errors.WithStack(it.Error())
}

type v4DataCut struct {
	header, root [sha256.Size]byte
	last, count  uint64
}

func (im v4DataImage) cut(job string) (v4DataCut, error) {
	var c v4DataCut
	if !im.streams[job] {
		return c, nil
	}
	d, err := im.get(v4MetadataKey([]byte(job), 'd', 0))
	if err != nil || len(d) != v4LayoutBytes {
		return c, errors.Join(errV4Stream, err)
	}
	c.header = [sha256.Size]byte(d[:sha256.Size])
	c.root = [sha256.Size]byte(d[sha256.Size:])
	p, err := im.get(v4MetadataKey([]byte(job), 'n', 0))
	if err != nil || len(p) != v4ProgressBytes {
		return c, errors.Join(errV4Stream, err)
	}
	c.last = binary.BigEndian.Uint64(p)
	c.count = binary.BigEndian.Uint64(p[v4SequenceBytes:])
	if c.last == 0 || c.count > c.last {
		return c, errV4Stream
	}
	return c, nil
}

func (im v4DataImage) slot(header [sha256.Size]byte, index uint64) (uint64, error) {
	k := binary.BigEndian.AppendUint64(append([]byte("migration-v4-index/"), header[:]...), index)
	raw, err := im.get(v4DataKey(k))
	if err != nil || len(raw) != v4SequenceBytes {
		return 0, errors.Join(errV4Stream, err)
	}
	return binary.BigEndian.Uint64(raw), nil
}

func (im v4DataImage) advanceDataCut(job string, current *v4DataCut, next v4DataCut, position uint64) (uint64, error) {
	seq := current.last + 1
	if position < seq && current.count < next.count {
		var err error
		position, err = im.slot(next.header, current.count+1)
		if err != nil || position < seq || position > next.last {
			return 0, errors.Join(errV4Stream, err)
		}
	}
	if position == seq {
		current.count++
	}
	key := v4DataKey(v4MetadataKey([]byte(job), 'p', seq))
	raw, err := im.get(key)
	if err != nil || !validV4DataRecord(string(key), raw) {
		return 0, errors.Join(errV4Stream, err)
	}
	current.root = v4PageChain(current.root, [sha256.Size]byte(raw[:sha256.Size]), position == seq)
	current.last = seq
	return position, nil
}

func (im v4DataImage) verifyStream(job string, old, next v4DataCut) error {
	if old.last > next.last || (old.last != 0 && old.header != next.header) {
		return errV4Stream
	}
	seed, err := v4DataSeed(im.get, []byte(job), next.header)
	if err != nil {
		return err
	}
	current := v4DataCut{header: next.header, root: seed}
	var position uint64
	for range next.last {
		position, err = im.advanceDataCut(job, &current, next, position)
		if err != nil {
			return err
		}
		if current.last == old.last && current != old {
			return errV4Stream
		}
	}
	if current != next {
		return errV4Stream
	}
	return nil
}

func (im v4DataImage) verifyReplacement(old v4DataImage) error {
	if err := im.verifySealReplacement(old); err != nil {
		return err
	}
	if err := im.verifyExportReplacement(old); err != nil {
		return err
	}
	return im.verifyStreamReplacement(old)
}

func (im v4DataImage) verifyStreamReplacement(old v4DataImage) error {
	for job, dedicated := range old.streams {
		if dedicated && !im.streams[job] {
			return errV4Stream
		}
		key := v4MetadataKey([]byte(job), 's', 0)
		prior, err := old.get(key)
		if errors.Is(err, ErrKeyNotFound) {
			continue
		}
		if err != nil {
			return errors.Join(errV4Stream, err)
		}
		if _, exists := im.streams[job]; !exists {
			return errV4Stream
		}
		replacement, err := im.get(key)
		if err != nil || !bytes.Equal(prior, replacement) {
			return errors.Join(errV4Stream, err)
		}
	}
	return im.verifyBacking(old)
}

func (im v4DataImage) verifyBacking(old v4DataImage) error {
	left := im.rows
	for job, dedicated := range im.streams {
		if !dedicated {
			if err := im.verifyLegacyBacking(job); err != nil {
				return err
			}
			continue
		}
		prior, err := old.cut(job)
		if err != nil {
			return err
		}
		c, err := im.cut(job)
		if err != nil || c.last > left || c.count > left-c.last {
			return errors.Join(errV4Stream, err)
		}
		left -= c.last + c.count
		if err := im.verifyStream(job, prior, c); err != nil {
			return err
		}
	}
	if left != 0 {
		return errV4Stream
	}
	return nil
}

// A missing layout can also mean the stream predates dedicated storage.
// Its progress must still be backed by the original page and directory keys.
func (im v4DataImage) verifyLegacyBacking(job string) error {
	p, err := im.get(v4MetadataKey([]byte(job), 'n', 0))
	if err != nil || len(p) != v4ProgressBytes {
		return errors.Join(errV4Stream, err)
	}
	last, count := binary.BigEndian.Uint64(p), binary.BigEndian.Uint64(p[v4SequenceBytes:])
	if count > last {
		return errV4Stream
	}
	stored, err := readV4StoredProfile(im.get, []byte(job))
	if err != nil {
		return err
	}
	return im.verifyLegacyPages(job, stored.digest, last, count)
}

func (im v4DataImage) verifyLegacyPages(job string, digest [sha256.Size]byte, last, count uint64) error {
	prefix := append([]byte("migration-v4-index/"), digest[:]...)
	var slots uint64
	for i := range last {
		key := v4MetadataKey([]byte(job), 'p', i+1)
		raw, err := im.get(key)
		if err != nil || !validV4DataRecord(string(v4DataKey(key)), raw) {
			return errors.Join(errV4Stream, err)
		}
		indexed, valid := v4.StoredPageEvents(raw[sha256.Size:], digest, i+1)
		if !valid {
			return errV4Stream
		}
		if !indexed {
			continue
		}
		slots++
		slot, err := im.get(binary.BigEndian.AppendUint64(prefix, slots))
		if err != nil || len(slot) != v4SequenceBytes || binary.BigEndian.Uint64(slot) != i+1 {
			return errors.Join(errV4Stream, err)
		}
	}
	if slots != count {
		return errV4Stream
	}
	return nil
}

func (s *pebbleStore) verifyDataReplacement(candidate *pebbleStore) error {
	// The staged Raft tail may have changed the candidate since the
	// directory's initial reader-floor check. Check the final control cut
	// before publishing the snapshot, even on a replica without a receipt.
	route, err := candidate.routeRecord(candidate.db)
	if err != nil {
		return err
	}
	if route.DedicatedControl {
		if err := candidate.verifyNativeV4Controls(candidate.db); err != nil {
			return err
		}
	}
	old, err := s.dataImage()
	if err != nil {
		return err
	}
	next, err := candidate.dataImage()
	if err != nil {
		return err
	}
	return next.verifyReplacement(old)
}
