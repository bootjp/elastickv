package encryptionwiring

import (
	"bytes"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"strconv"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryption/fsmwire"
	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// LegacySelection is read under continuous group root ownership. Split
// metadata takes precedence over the older monolithic image, as in migration.
const (
	legacySmallMessage   = 1 << 20
	legacyInlineSnapshot = 257 << 20
	legacyEntryLimit     = 65 << 20
	legacyEntryCount     = 1 << 20
)

type LegacySelection struct {
	body       *os.File
	length     int64
	hard       *raftpb.HardState
	snapshot   *raftpb.Snapshot
	anchor     string
	file       os.FileInfo
	root       string
	split      bool
	tailOffset int64
}

func legacyFile(root, name string) (*os.File, error) {
	path := filepath.Join(root, name)
	info, err := os.Lstat(path)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("irregular legacy Raft file")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	got, err := f.Stat()
	if err != nil || !os.SameFile(info, got) {
		return nil, errors.Join(err, f.Close(), errors.New("legacy Raft file replaced"))
	}
	return f, nil
}

func readLegacyHeader(r io.Reader, magic string) error {
	var header [8]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return errors.WithStack(err)
	}
	if string(header[:4]) != magic || binary.BigEndian.Uint32(header[4:]) != 1 {
		return errors.New("invalid legacy Raft header")
	}
	return nil
}

func readLegacyMessage(r io.Reader, msg proto.Message, limit uint32) error {
	var size uint32
	if err := binary.Read(r, binary.BigEndian, &size); err != nil {
		return errors.WithStack(err)
	}
	if size > limit {
		return errors.New("legacy Raft message exceeds format bound")
	}
	raw := make([]byte, size)
	if _, err := io.ReadFull(r, raw); err != nil {
		return errors.WithStack(err)
	}
	return errors.WithStack(proto.Unmarshal(raw, msg))
}

func SelectLegacyState(dir string) (*LegacySelection, error) {
	if _, err := os.Lstat(filepath.Join(dir, "wal")); !errors.Is(err, os.ErrNotExist) {
		return nil, errors.WithStack(err)
	}
	s := &LegacySelection{root: dir, anchor: "etcd-raft-meta.bin", split: true, hard: new(raftpb.HardState), snapshot: new(raftpb.Snapshot)}
	f, err := legacyFile(dir, s.anchor)
	if errors.Is(err, os.ErrNotExist) {
		s.anchor, s.split = "etcd-raft-state.bin", false
		f, err = legacyFile(dir, s.anchor)
	}
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer f.Close()
	if err = s.readBase(f); err != nil {
		return nil, errors.WithStack(err)
	}
	s.file, err = f.Stat()
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if s.SnapshotIndex() > s.CommitIndex() || s.snapshot.GetMetadata().GetTerm() > s.hard.GetTerm() {
		return nil, errors.New("legacy snapshot exceeds HardState")
	}
	if err := s.pinBody(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *LegacySelection) pinBody() error {
	if !s.split {
		return nil
	}
	s.snapshot.Data = nil
	body, err := legacyFile(s.root, "etcd-fsm-snapshot.bin")
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	info, err := body.Stat()
	if err != nil {
		return errors.Join(err, body.Close())
	}
	s.body, s.length = body, info.Size()
	return nil
}

func (s *LegacySelection) Close() error {
	if s == nil || s.body == nil {
		return nil
	}
	err := s.body.Close()
	s.body = nil
	return errors.WithStack(err)
}

func (s *LegacySelection) readBase(f *os.File) error {
	magic := "EKVR"
	limit := uint32(legacyInlineSnapshot)
	if s.split {
		magic = "EKVM"
		limit = legacySmallMessage
	}
	if err := readLegacyHeader(f, magic); err != nil {
		return errors.WithStack(err)
	}
	if err := readLegacyMessage(f, s.hard, legacySmallMessage); err != nil {
		return errors.WithStack(err)
	}
	if err := readLegacyMessage(f, s.snapshot, limit); err != nil {
		return errors.WithStack(err)
	}
	var err error
	s.tailOffset, err = f.Seek(0, io.SeekCurrent)
	return errors.WithStack(err)
}

func (s *LegacySelection) CommitIndex() uint64   { return s.hard.GetCommit() }
func (s *LegacySelection) SnapshotIndex() uint64 { return s.snapshot.GetMetadata().GetIndex() }
func (s *LegacySelection) payload() (io.Reader, bool) {
	if s.body != nil {
		return io.NewSectionReader(s.body, 0, s.length), s.length != 0
	}
	return bytes.NewReader(s.snapshot.Data), len(s.snapshot.Data) != 0
}

func (s *LegacySelection) visitCommitted(visit func(*raftpb.Entry) error) error {
	next := s.SnapshotIndex()
	if next == s.CommitIndex() {
		return nil
	}
	name := s.anchor
	if s.split {
		name = "etcd-raft-entries.bin"
	}
	f, err := legacyFile(s.root, name)
	if err != nil {
		return errors.WithStack(err)
	}
	defer f.Close()
	count, err := s.tailCount(f)
	if err != nil {
		return err
	}
	return s.visitEntries(f, count, next, visit)
}

func (s *LegacySelection) tailCount(f *os.File) (uint32, error) {
	if s.split {
		return legacyEntryCount, readLegacyHeader(f, "EKVW")
	}
	info, err := f.Stat()
	if err != nil || !os.SameFile(info, s.file) {
		return 0, errors.Join(err, errors.New("legacy state replaced"))
	}
	if _, err := f.Seek(s.tailOffset, io.SeekStart); err != nil {
		return 0, errors.WithStack(err)
	}
	var count uint32
	if err := binary.Read(f, binary.BigEndian, &count); err != nil {
		return 0, errors.WithStack(err)
	}
	if count > legacyEntryCount {
		return 0, errors.New("excessive legacy entry count")
	}
	return count, nil
}

func (s *LegacySelection) visitEntries(f *os.File, count uint32, next uint64, visit func(*raftpb.Entry) error) error {
	for range count {
		e := new(raftpb.Entry)
		if err := readLegacyMessage(f, e, legacyEntryLimit); err != nil {
			return errors.WithStack(err)
		}
		if e.GetIndex() <= s.SnapshotIndex() {
			continue
		}
		if e.GetIndex() != next+1 || e.GetTerm() == 0 || e.GetTerm() > s.hard.GetTerm() {
			return errors.New("inconsistent legacy committed tail")
		}
		if err := visit(e); err != nil {
			return errors.WithStack(err)
		}
		next = e.GetIndex()
		if next == s.CommitIndex() {
			return nil
		}
	}
	return errors.New("incomplete legacy committed tail")
}

func (s *LegacySelection) checkRegistryTail(sc *encryption.Sidecar, local uint64, cipher *encryption.Cipher) error {
	// Restore replaces the FSM body, but the encryption applier replays
	// against the durable sidecar. Start with that exact active key and
	// advance it in entry order, including rotations already in the sidecar.
	// Its write-once cutover independently identifies the successful enable.
	active := sc.Active.Raft
	return s.visitCommitted(func(e *raftpb.Entry) error {
		payload, err := legacyEntryPlaintext(e, sc, cipher)
		if err != nil || len(payload) == 0 {
			return err
		}
		rows, err := legacyRegistrationRows(payload, e.GetIndex(), sc.RaftEnvelopeCutoverIndex, &active)
		if err != nil {
			return errors.WithStack(err)
		}
		for _, row := range rows {
			if encryption.NodeID16(row.FullNodeID) != encryption.NodeID16(local) {
				continue
			}
			if row.FullNodeID != local {
				return foreignRegistryRowBeforeBump(row.FullNodeID, local, row.DEKID)
			}
			key, ok := sc.Keys[strconv.FormatUint(uint64(row.DEKID), 10)]
			if !ok || row.LocalEpoch > key.LocalEpoch {
				return errors.WithStack(encryption.ErrLocalEpochRollback)
			}
		}
		return nil
	})
}

func legacyRegistrationRows(payload []byte, index, cutover uint64, active *uint32) ([]fsmwire.RegistrationPayload, error) {
	switch payload[0] {
	case fsmwire.OpRegistration:
		row, err := fsmwire.DecodeRegistration(payload[1:])
		return []fsmwire.RegistrationPayload{row}, errors.WithStack(err)
	case fsmwire.OpBootstrap:
		b, err := fsmwire.DecodeBootstrap(payload[1:])
		*active = b.RaftDEKID
		return b.BatchRegistry, errors.WithStack(err)
	case fsmwire.OpRotation:
		return legacyRotationRows(payload[1:], index, cutover, active)
	default:
		if payload[0] >= fsmwire.OpEncryptionMin && payload[0] <= fsmwire.OpEncryptionMax {
			return nil, errors.New("unsupported legacy encryption entry")
		}
		return nil, nil
	}
}

func legacyEntryPlaintext(e *raftpb.Entry, sc *encryption.Sidecar, cipher *encryption.Cipher) ([]byte, error) {
	switch e.GetType() {
	case raftpb.EntryConfChange, raftpb.EntryConfChangeV2:
		return nil, nil
	case raftpb.EntryNormal:
	default:
		return nil, errors.New("unknown legacy committed entry type")
	}
	if len(e.Data) == 0 {
		return nil, nil
	}
	if len(e.Data) < 9 || e.Data[0] != 1 {
		return nil, errors.New("unknown legacy committed proposal envelope")
	}
	payload := e.Data[9:]
	if sc.RaftEnvelopeCutoverIndex != 0 && e.GetIndex() > sc.RaftEnvelopeCutoverIndex {
		var err error
		payload, err = encryption.UnwrapRaftPayload(cipher, payload)
		if err != nil {
			return nil, errors.WithStack(err)
		}
	}
	return payload, nil

}

func legacyRotationRows(payload []byte, index, cutover uint64, active *uint32) ([]fsmwire.RegistrationPayload, error) {
	r, err := fsmwire.DecodeRotation(payload)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if r.SubTag == fsmwire.RotateSubRotateDEK && r.Purpose == fsmwire.PurposeRaft {
		*active = r.DEKID
	}
	if r.SubTag != fsmwire.RotateSubEnableRaftEnvelope {
		return []fsmwire.RegistrationPayload{r.ProposerRegistration}, nil
	}
	return legacyEnableRows(r, index, cutover, *active)
}

func legacyEnableRows(r fsmwire.RotationPayload, index, cutover uint64, active uint32) ([]fsmwire.RegistrationPayload, error) {
	if r.Purpose != fsmwire.PurposeRaft || len(r.Wrapped) != 0 || r.DEKID != r.ProposerRegistration.DEKID {
		return nil, errors.WithStack(encryption.ErrEncryptionApply)
	}
	if cutover == 0 || index < cutover {
		if active != 0 && r.DEKID != active {
			return nil, nil // Stale at this slot: production apply skips registration.
		}
		return nil, errors.WithStack(encryption.ErrEnvelopeCutoverDivergence)
	}
	if index > cutover {
		return nil, nil
	} // Already active: production apply skips registration.
	return []fsmwire.RegistrationPayload{r.ProposerRegistration}, nil
}
