package etcd

import (
	"bytes"
	"crypto/sha256"
	"hash/crc32"
	"io"
	"os"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
)

type receivedPayload struct {
	file   *os.File
	path   string
	inline []byte
	size   int64
	digest [sha256.Size]byte
}

func (p *receivedPayload) reader() io.Reader {
	if p.file != nil {
		return io.NewSectionReader(p.file, 0, p.size)
	}
	return bytes.NewReader(p.inline)
}
func (p *receivedPayload) close() error {
	if p == nil || p.file == nil {
		return nil
	}
	return errors.WithStack(p.file.Close())
}
func (p *receivedPayload) verifyPath() error {
	if p.file == nil {
		return nil
	}
	a, err := p.file.Stat()
	if err != nil {
		return errors.WithStack(err)
	}
	b, err := baselineLstat(p.path)
	if err != nil {
		return errors.WithStack(err)
	}
	if !os.SameFile(a, b) || b.Size() != p.size+fsmFooterSize {
		return errors.New("received payload replaced")
	}
	return nil
}
func pinReceivedFile(path string, crc uint32) (*receivedPayload, error) {
	if err := baselineRegularFile(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, errors.Join(ErrFSMSnapshotNotFound, err)
		}
		return nil, err
	}
	f, n, err := openPersistedFSMSnapshotForExport(path, crc)
	if err != nil {
		return nil, err
	}
	p := &receivedPayload{file: f, size: n, path: path}
	h, c := sha256.New(), crc32.New(crc32cTable)
	read, err := io.Copy(io.MultiWriter(h, c), p.reader())
	if err == nil && read != n {
		err = io.ErrUnexpectedEOF
	}
	if err == nil && c.Sum32() != crc {
		err = errors.Wrapf(ErrFSMSnapshotFileCRC, "path=%s", path)
	}
	if err == nil {
		err = p.verifyPath()
	}
	if err != nil {
		return nil, errors.Join(err, p.close())
	}
	copy(p.digest[:], h.Sum(nil))
	return p, nil
}
func pinReceivedPayload(fsmDir string, s *raftpb.Snapshot) (*receivedPayload, error) {
	if !isSnapshotToken(s.GetData()) {
		return &receivedPayload{inline: s.GetData(), size: int64(len(s.GetData())), digest: sha256.Sum256(s.GetData())}, nil
	}
	tok, err := snapshotTokenForMetadata(s)
	if err != nil {
		return nil, err
	}
	return pinReceivedFile(fsmSnapPath(fsmDir, tok.Index), tok.CRC32C)
}
func receivedMarkerRead(fsm any) func() (uint64, bool, error) {
	if r, ok := fsm.(raftengine.SnapshotMarkerReader); ok {
		return r.DurableSnapshotMarker
	}
	if r, ok := fsm.(raftengine.AppliedIndexReader); ok {
		return r.LastAppliedIndex
	}
	return nil
}

func requireReceivedMarker(fsm any) error {
	if _, ok := fsm.(raftengine.AppliedIndexWriter); !ok || receivedMarkerRead(fsm) == nil {
		return errors.New("protected received snapshot requires a durable marker reader and writer")
	}
	return nil
}

func guardReceivedMarker(fsm any, commit uint64) error {
	read := receivedMarkerRead(fsm)
	if read == nil {
		return nil
	}
	index, present, err := read()
	if err != nil {
		return errors.Wrap(err, "read durable applied index")
	}
	if present && index > commit {
		return errors.Errorf("durable applied index %d exceeds recovered commit %d", index, commit)
	}
	return nil
}
