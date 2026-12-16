package etcd

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"hash/crc32"
	"os"
	"path/filepath"

	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap/snappb"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// The WAL writer owns this handle across checkpoints. Relative operations
// stay in the original directory even if its canonical name is moved.
type checkpointDirectory struct{ *os.Root }

// Store the body digest in an optional protobuf field. Older markers carry
// only metadata. The native WAL decoder preserves unknown fields on replay.
const checkpointBodyField protowire.Number = 50001

type checkpointBodyKind byte

const (
	absentCheckpointBody checkpointBodyKind = iota
	inlineCheckpointBody
	tokenCheckpointBody
)

func checkpointBodyType(s *raftpb.Snapshot) checkpointBodyKind {
	switch {
	case s.GetData() == nil:
		return absentCheckpointBody
	case isSnapshotToken(s.GetData()):
		return tokenCheckpointBody
	default:
		return inlineCheckpointBody
	}
}

func raftSnapshotMarker(s *raftpb.Snapshot) *walpb.Snapshot {
	record := walSnapshotFor(*s)
	digest := sha256.Sum256(s.GetData())
	value := append([]byte{byte(checkpointBodyType(s))}, digest[:]...)
	field := protowire.AppendTag(nil, checkpointBodyField, protowire.BytesType)
	record.ProtoReflect().SetUnknown(protowire.AppendBytes(field, value))
	return &record
}

func verifyCheckpointBody(dir string, s *raftpb.Snapshot, record *walpb.Snapshot) error {
	return verifyPinnedCheckpointBody(dir, s, record, nil)
}

func verifyPinnedCheckpointBody(dir string, s *raftpb.Snapshot, record *walpb.Snapshot, payload *receivedPayload) error {
	if record.GetIndex() == 0 {
		return nil
	}
	for fields := record.ProtoReflect().GetUnknown(); len(fields) > 0; {
		num, typ, n := protowire.ConsumeField(fields)
		if n < 0 {
			return errors.Wrap(protowire.ParseError(n), "parse WAL checkpoint field")
		}
		field := fields[:n]
		fields = fields[n:]
		if num != checkpointBodyField {
			continue
		}
		_, _, tag := protowire.ConsumeTag(field)
		value, size := protowire.ConsumeBytes(field[tag:])
		if typ != protowire.BytesType || size < 0 || len(value) != 1+sha256.Size {
			return errors.New("invalid WAL checkpoint digest")
		}
		if err := matchCheckpointBody(dir, s, checkpointBodyKind(value[0]), value[1:], payload); err != nil {
			return err
		}
	}
	return nil
}

func matchCheckpointBody(dir string, s *raftpb.Snapshot, expectedKind checkpointBodyKind, digest []byte, payload *receivedPayload) error {
	actualKind := checkpointBodyType(s)
	if actualKind == expectedKind {
		actual := sha256.Sum256(s.GetData())
		if bytes.Equal(actual[:], digest) {
			return nil
		}
	}
	// A crash during inline normalization can leave the verified token
	// paired with the earlier inline marker for the same cut.
	if actualKind != tokenCheckpointBody || expectedKind != inlineCheckpointBody {
		return errors.New("descriptor body differs from WAL checkpoint")
	}
	if payload == nil {
		var err error
		payload, err = pinReceivedPayload(filepath.Join(filepath.Dir(dir), fsmSnapDirName), s)
		if err != nil {
			return err
		}
		if err := payload.close(); err != nil {
			return err
		}
	}
	if bytes.Equal(payload.digest[:], digest) {
		return nil
	}
	return errors.New("descriptor body differs from WAL checkpoint")
}

func (d checkpointDirectory) writeMarker(snapshot *raftpb.Snapshot, saveMarker func(*walpb.Snapshot) error) error {
	record := routedSnapshotMarker(snapshot)
	if err := d.verify(); err != nil {
		return err
	}
	if err := saveMarker(record); err != nil {
		return errors.WithStack(err)
	}
	// SaveSnapshot may have synced the marker after the name moved. Never
	// authorize retention on failure, even though the WAL may select this cut.
	return d.verify()
}

func (d checkpointDirectory) verify() error {
	current, err := os.Lstat(d.Name())
	if err != nil {
		return errors.WithStack(err)
	}
	owned, err := d.Stat(".")
	if err != nil {
		return errors.WithStack(err)
	}
	if !os.SameFile(current, owned) {
		return errors.Errorf("checkpoint directory changed at %s", d.Name())
	}
	return nil
}

func (d checkpointDirectory) save(snapshot *raftpb.Snapshot) error {
	if err := d.verify(); err != nil {
		return err
	}
	if etcdraft.IsEmptySnap(snapshot) {
		return nil
	}
	data, err := marshalCheckpointDescriptor(snapshot)
	if err != nil {
		return err
	}
	return d.publishDescriptor(snapshot, data)
}

func marshalCheckpointDescriptor(snapshot *raftpb.Snapshot) ([]byte, error) {
	data, err := proto.Marshal(snapshot)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	envelope := &snappb.Snapshot{Data: data, Crc: proto.Uint32(crc32.Checksum(data, crc32cTable))}
	data, err = proto.Marshal(envelope)
	return data, errors.WithStack(err)
}

func (d checkpointDirectory) publishDescriptor(snapshot *raftpb.Snapshot, data []byte) (result error) {
	tmp := snapshotStagePrefix + rand.Text()
	file, err := d.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, defaultFilePerm)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() {
		if err := d.Remove(tmp); err != nil && !errors.Is(err, os.ErrNotExist) {
			result = errors.Join(result, errors.Wrap(err, "remove staged checkpoint"))
		}
	}()
	if _, err = file.Write(data); err == nil {
		err = fileutil.Fsync(file)
	}
	if err = errors.Join(err, file.Close()); err != nil {
		return err
	}
	if err := d.verify(); err != nil {
		return err
	}
	return d.installStagedDescriptor(tmp, snapshot)
}

func (d checkpointDirectory) installStagedDescriptor(tmp string, snapshot *raftpb.Snapshot) error {
	name := raftSnapshotFileName(snapshot)
	// An existing name may still be selected by the previous WAL marker.
	// Normalization makes the name vacant with a durable backup first.
	err := renameCheckpointNoReplace(d.Root, tmp, name)
	if isRenameNoReplaceExists(err) {
		err = d.syncMatchingDescriptor(name, snapshot)
	}
	if err != nil {
		return errors.WithStack(&os.PathError{Op: "publish checkpoint", Path: filepath.Join(d.Name(), name), Err: err})
	}
	if err := syncRaftDirectoryRoot(d.Root); err != nil {
		return err
	}
	// snap and fsm-snap may both have been created during this boot.
	if err := syncDir(filepath.Dir(d.Name())); err != nil {
		return err
	}
	return d.verify()
}

func (d checkpointDirectory) syncMatchingDescriptor(name string, snapshot *raftpb.Snapshot) (result error) {
	file, info, err := openNormalizationDescriptor(d.Root, name)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, file.Close()) }()
	span, err := verifiedPipelineRaftFile(file)
	if err != nil {
		return err
	}
	identity := snapshotIdentity(snapshot)
	if identity == nil {
		return errors.New("invalid checkpoint snapshot identity")
	}
	record := walSnapshotFor(*snapshot)
	if err := hashReceivedDescriptor(sha256.New(), file, span, &record, identity); err != nil {
		return errors.Wrap(err, "existing checkpoint descriptor differs")
	}
	if err := fileutil.Fsync(file); err != nil {
		return errors.WithStack(err)
	}
	return verifyNormalizationDestination(d.Root, name, info)
}
