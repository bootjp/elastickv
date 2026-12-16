package store

import (
	"crypto/sha256"
	"encoding/binary"
	"strings"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
	"google.golang.org/protobuf/proto"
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
	var auth pb.MigrationV4AuthenticatedHeader
	if err := pb.UnmarshalMigrationV4(header, &auth); err != nil {
		return v4StoredProfile{}, errors.Join(errV4Stream, err)
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(auth.Header)
	if err != nil {
		return v4StoredProfile{}, errors.Join(errV4Stream, err)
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
	h := sha256.Sum256(stored.header)
	return sha256.Sum256(append(h[:], stored.profile...)), nil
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
	get     func([]byte) ([]byte, error)
	streams map[string]bool // true when the job has a dedicated layout
	rows    uint64
}

func (im *v4DataImage) observe(k string) {
	const prefix = "migration-v4/"
	const jobSize = len(prefix) + 2*v4SequenceBytes
	if strings.HasPrefix(k, v4DataPrefix) {
		im.rows++
		return
	}
	if len(k) == jobSize+1+v4SequenceBytes && strings.HasPrefix(k, prefix) {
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
	for job, dedicated := range old.streams {
		if dedicated && !im.streams[job] {
			return errV4Stream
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
	if err := im.verifyLegacyPages(job, last); err != nil {
		return err
	}
	return im.verifyLegacyDirectory(stored.digest, last, count)
}

func (im v4DataImage) verifyLegacyPages(job string, last uint64) error {
	for i := range last {
		key := v4MetadataKey([]byte(job), 'p', i+1)
		raw, err := im.get(key)
		if err != nil || !validV4DataRecord(string(v4DataKey(key)), raw) {
			return errors.Join(errV4Stream, err)
		}
	}
	return nil
}

func (im v4DataImage) verifyLegacyDirectory(digest [sha256.Size]byte, last, count uint64) error {
	if count == 0 {
		return nil
	}
	prefix := append([]byte("migration-v4-index/"), digest[:]...)
	var previous uint64
	for i := range count {
		raw, err := im.get(binary.BigEndian.AppendUint64(prefix, i+1))
		if err != nil || len(raw) != v4SequenceBytes {
			return errors.Join(errV4Stream, err)
		}
		seq := binary.BigEndian.Uint64(raw)
		if seq <= previous || seq > last {
			return errV4Stream
		}
		previous = seq
	}
	return nil
}

func (s *pebbleStore) verifyDataReplacement(candidate *pebbleStore) error {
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
