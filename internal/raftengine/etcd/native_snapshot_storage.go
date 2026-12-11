package etcd

import (
	"bytes"
	"crypto/sha256"
	"hash"
	"sync"

	"github.com/cockroachdb/errors"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

type raftMemoryStorage interface {
	etcdraft.Storage
	localSnapshotPublisher
	sync.Locker
	Append([]*raftpb.Entry) error
	SetHardState(*raftpb.HardState) error
	ApplySnapshot(*raftpb.Snapshot) error
}

// Every production MemoryStorage is constructed here, including replacement
// and recovery. The identity belongs to this particular storage instance.
type trackedMemoryStorage struct {
	raftMemoryStorage
	publication sync.Mutex
	identity    *nativeSnapshotIdentity
	reference   nativeSnapshotReference
}

func newTrackedMemoryStorage() *trackedMemoryStorage {
	s := &trackedMemoryStorage{raftMemoryStorage: etcdraft.NewMemoryStorage()}
	s.recordSnapshot(raftpb.EnsureSnapshot(nil))
	return s
}

func (s *trackedMemoryStorage) ApplySnapshot(snapshot *raftpb.Snapshot) error {
	s.publication.Lock()
	defer s.publication.Unlock()
	if err := s.raftMemoryStorage.ApplySnapshot(snapshot); err != nil {
		return errors.WithStack(err)
	}
	s.recordSnapshot(snapshot)
	return nil
}

func (s *trackedMemoryStorage) CreateSnapshot(index uint64, cs *raftpb.ConfState, data []byte) (*raftpb.Snapshot, error) {
	s.publication.Lock()
	defer s.publication.Unlock()
	// Native CreateSnapshot retains data and returns a clone. Own the input
	// so a caller cannot change the published bytes after identity capture.
	snapshot, err := s.raftMemoryStorage.CreateSnapshot(index, cs, bytes.Clone(data))
	if err == nil {
		s.recordSnapshot(snapshot)
	}
	return snapshot, errors.WithStack(err)
}

func (s *trackedMemoryStorage) InitialState() (*raftpb.HardState, *raftpb.ConfState, error) {
	hs, cs, err := s.raftMemoryStorage.InitialState()
	return hs, proto.CloneOf(cs), err
}

// Ingress needs only the installed index and the validity of a file token.
type nativeSnapshotReference struct {
	metadata *raftpb.SnapshotMetadata // immutable after publication
	tokenErr error
}

func snapshotReference(snapshot *raftpb.Snapshot) nativeSnapshotReference {
	return nativeSnapshotReference{metadata: snapshot.GetMetadata(), tokenErr: validateSnapshotTokenIndex(snapshot)}
}

func (s *trackedMemoryStorage) recordSnapshot(snapshot *raftpb.Snapshot) {
	s.identity = snapshotIdentity(snapshot)
	s.reference = snapshotReference(snapshot)
	if s.identity != nil {
		s.reference.metadata = s.identity.metadata
	} else {
		s.reference.metadata = proto.CloneOf(snapshot.GetMetadata())
	}
}

// Pin the storage instance before inspecting it from a transport or API goroutine.
// Normalization only holds storageMu for the pointer swap, never across file I/O.
func (e *Engine) publishedStorage() raftMemoryStorage {
	e.storageMu.Lock()
	defer e.storageMu.Unlock()
	return e.storage
}

func installedSnapshotReference(storage raftMemoryStorage) (nativeSnapshotReference, error) {
	if s, ok := storage.(*trackedMemoryStorage); ok {
		s.publication.Lock()
		defer s.publication.Unlock()
		return s.reference, nil
	}
	snapshot, err := storage.Snapshot()
	if err != nil {
		return nativeSnapshotReference{}, errors.WithStack(err)
	}
	return snapshotReference(snapshot), nil
}

type nativeSnapshotIdentity struct {
	metadata    *raftpb.SnapshotMetadata
	bodyPresent bool
	body        [sha256.Size]byte
	unknown     map[protowire.Number][sha256.Size]byte
}

// Unknown fields compare in occurrence order within each field number, as in
// proto.Equal. The cut itself still hashes the descriptor's original ordering.
type unknownFieldHashes map[protowire.Number]hash.Hash

func (u unknownFieldHashes) field(n protowire.Number) hash.Hash {
	if u[n] == nil {
		u[n] = sha256.New()
	}
	return u[n]
}

func snapshotIdentity(snapshot *raftpb.Snapshot) *nativeSnapshotIdentity {
	id := &nativeSnapshotIdentity{
		metadata:    raftpb.EnsureSnapshotMetadata(proto.CloneOf(snapshot.GetMetadata())),
		bodyPresent: snapshot.GetData() != nil,
		body:        sha256.Sum256(snapshot.GetData()),
	}
	fields := unknownFieldHashes{}
	for raw := snapshot.ProtoReflect().GetUnknown(); len(raw) > 0; {
		n, _, size := protowire.ConsumeField(raw)
		if size < 0 {
			return nil
		}
		_, _ = fields.field(n).Write(raw[:size])
		raw = raw[size:]
	}
	if len(fields) > 0 {
		id.unknown = make(map[protowire.Number][sha256.Size]byte, len(fields))
		for n, h := range fields {
			id.unknown[n] = [sha256.Size]byte(h.Sum(nil))
		}
	}
	return id
}
