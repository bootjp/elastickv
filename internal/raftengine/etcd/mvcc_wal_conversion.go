package etcd

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

type WALJournalConversion uint8

const (
	WALJournalUpgrade WALJournalConversion = iota + 1
	WALJournalRollback
)

// ConvertWALJournal converts a stopped, initialized native data group using
// its independent activation provision. A retry verifies the selected receipt.
func ConvertWALJournal(ctx context.Context, dir, provisionDir string, group, replica uint64, direction WALJournalConversion, verifySnapshot func(io.Reader) error) error {
	if dir == "" || provisionDir == "" || group == 0 || replica == 0 {
		return errors.New("WAL conversion requires a data directory, provision directory, group and replica")
	}
	if verifySnapshot == nil {
		return errors.New("WAL conversion requires a snapshot verifier")
	}
	return convertOfflineWAL(ctx, OpenConfig{DataDir: dir, GroupID: group, NodeID: replica}, provisionDir, direction, verifySnapshot)
}

func convertOfflineWAL(ctx context.Context, cfg OpenConfig, provisionDir string, direction WALJournalConversion, verifySnapshot func(io.Reader) error) (err error) {
	target, err := walConversionTarget(direction, verifySnapshot != nil)
	if err != nil {
		return err
	}
	owner, err := AcquireRaftDirectoryOwnership(cfg.DataDir)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, owner.Close()) }()
	recovery, err := OpenMVCCRecovery(cfg.DataDir, provisionDir, cfg.GroupID, cfg.NodeID, owner)
	if err != nil {
		return err
	}
	if recovery == nil || recovery.journal.introduction.provision.Introduced == ([32]byte{}) {
		return errors.New("WAL conversion requires a completed independent provision")
	}
	j := recovery.journal
	if err := j.validateStartupBinding(cfg); err != nil {
		return err
	}
	j.certificate.encryption = MVCCRecoveryEncryption{Cipher: cfg.RaftCipher, RaftCutoverIndex: orInertCutover(cfg.RaftCutoverIndex)()}
	if verifySnapshot != nil {
		if err := j.verifyOfflineWALConversionScope(ctx, verifySnapshot); err != nil {
			return err
		}
	}
	return j.convertOwnedWAL(ctx, owner, cfg.NativeIdentity, target)
}

func walConversionTarget(direction WALJournalConversion, strict bool) (uint8, error) {
	if (strict || direction == WALJournalUpgrade) && !mvccWALV2Supported() {
		return 0, errors.New("native WAL observer unavailable")
	}
	switch direction {
	case WALJournalUpgrade:
		return mvccWALV2, nil
	case WALJournalRollback:
		return 0, nil
	default:
		return 0, errors.New("unknown WAL conversion direction")
	}
}

func (j *mvccWALJournal) convertOwnedWAL(ctx context.Context, owner *RaftDirectoryOwnership, identity *WALIdentity, target uint8) error {
	if target != 0 && target != mvccWALV2 {
		return errors.New("unsupported WAL conversion target")
	}
	if owner == nil {
		return errors.New("WAL conversion requires exclusive ownership")
	}
	if err := owner.verify(j.dir); err != nil {
		return err
	}
	if err := j.recoverConversionSource(ctx, identity); err != nil {
		return err
	}
	boundary, err := j.scanConversionBoundary(ctx, identity, target)
	if err != nil {
		return err
	}
	current := j.current
	if current.Version == target {
		if err := j.verifyConvertedWAL(ctx, current); err != nil {
			return err
		}
		return syncDir(j.dir)
	}
	return j.publishWALConversion(ctx, current, target, boundary)
}

func (j *mvccWALJournal) recoverConversionSource(ctx context.Context, identity *WALIdentity) error {
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	var current mvccWALRecoveryReceipt
	if err := readMVCCWALJournalRecord(j.dir, mvccWALCommitFile, &current); err != nil {
		return err
	}
	binding, err := j.conversionBinding(current)
	if err != nil {
		return err
	}
	if err := j.verifyConversionReceipt(current, binding, current.Boundary); err != nil {
		return err
	}
	if err := j.recover(ctx, identity); err != nil {
		return errors.Wrap(err, "settle WAL before conversion")
	}
	return nil
}

func (j *mvccWALJournal) scanConversionBoundary(ctx context.Context, identity *WALIdentity, target uint8) (mvccWALRecoveryBoundary, error) {
	current := j.current
	walDir := filepath.Join(j.dir, walDirName)
	v1, err := j.readNativeConversionSource(ctx, walDir, current.Boundary.FirstSegment, identity)
	if err != nil {
		return mvccWALRecoveryBoundary{}, err
	}
	cursor, err := scanMVCCWALV2(ctx, walDir, v1)
	if err != nil {
		return mvccWALRecoveryBoundary{}, err
	}
	v2 := v1
	v2.Physical, err = cursor.physical()
	if err != nil {
		return mvccWALRecoveryBoundary{}, err
	}
	source := v1
	if current.Version == mvccWALV2 {
		source = v2
	}
	if current.Boundary != source {
		return mvccWALRecoveryBoundary{}, errors.New("WAL changed between recovery and conversion scans")
	}
	if target == mvccWALV2 {
		return v2, nil
	}
	return v1, nil
}

func (j *mvccWALJournal) readNativeConversionSource(ctx context.Context, walDir, first string, identity *WALIdentity) (mvccWALRecoveryBoundary, error) {
	observed, entries, err := readMVCCWALWithHash(ctx, j.dir, walDir, first)
	if err != nil {
		return mvccWALRecoveryBoundary{}, err
	}
	image := observed.decoded.image
	if err := verifyWALIdentity(image.metadata, identity); err != nil {
		return mvccWALRecoveryBoundary{}, err
	}
	boundary := observed.boundary
	snap := &walpb.Snapshot{Index: proto.Uint64(boundary.SnapshotIndex), Term: proto.Uint64(boundary.SnapshotTerm)}
	if err := verifyNativeWALConversionReplay(walDir, snap, image, entries); err != nil {
		return mvccWALRecoveryBoundary{}, err
	}
	return boundary, nil
}

func verifyNativeWALConversionReplay(walDir string, snap *walpb.Snapshot, image *baselineWALImage, entries []*raftpb.Entry) (err error) {
	w, err := wal.OpenForRead(zap.NewNop(), walDir, snap)
	if err != nil {
		return errors.Wrap(err, "open WAL using native snapshot selection before conversion")
	}
	defer func() {
		// The pinned WAL closes a nil directory descriptor in read mode.
		if closeErr := w.Close(); !errors.Is(closeErr, os.ErrInvalid) {
			err = errors.Join(err, closeErr)
		}
	}()
	metadata, state, replayed, err := w.ReadAll()
	if err != nil {
		return errors.Wrap(err, "replay WAL using native reader before conversion")
	}
	if !bytes.Equal(metadata, image.metadata) || !proto.Equal(state, image.hardState) || len(replayed) != len(entries) {
		return errors.New("native WAL replay differs from decoded conversion source")
	}
	for i, entry := range entries {
		if !proto.Equal(replayed[i], entry) {
			return errors.New("native WAL replay entry differs from decoded conversion source")
		}
	}
	return nil
}

func (j *mvccWALJournal) publishWALConversion(ctx context.Context, current mvccWALRecoveryReceipt, target uint8, boundary mvccWALRecoveryBoundary) error {
	if current.Sequence == math.MaxUint64 || (target == mvccWALV2 && current.Sequence == math.MaxUint64-1) {
		return errors.New("WAL conversion sequence exhausted")
	}
	next := current
	next.Version = target
	next.Sequence++
	next.PreparedTag = [32]byte{}
	next.Previous = [32]byte{}
	next.Boundary = boundary
	if target == mvccWALV2 {
		next.Previous = current.Tag
	}
	tag, err := next.tag(j.certificate.key)
	if err != nil {
		return err
	}
	next.Tag = tag
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	if err := retainWALConversionSource(j.dir, current); err != nil {
		return err
	}
	if err := writeMVCCWALJournalRecord(j.dir, mvccWALCommitFile, next); err != nil {
		return err
	}
	return j.verifyConvertedWAL(ctx, next)
}

func (j *mvccWALJournal) conversionBinding(current mvccWALRecoveryReceipt) (mvccWALRecoveryBinding, error) {
	// Account for a selected but unfinished generation exchange before redo
	// can touch disk. Old binaries cannot decode nested v2 receipts.
	binding := j.certificate.binding
	var generation mvccSnapshotGeneration
	err := readMVCCWALJournalRecord(filepath.Join(j.dir, "fsm.db"), atomicdir.SnapshotGenerationFile, &generation)
	switch {
	case err == nil:
		if generation.Encryption != nil {
			return binding, errors.New("WAL conversion cannot settle a selected snapshot encryption sidecar")
		}
		if err := generation.authenticate(j.certificate); err != nil {
			return binding, err
		}
		if generation.Previous.Version != 0 || generation.Next.Version != 0 {
			return binding, errors.New("WAL conversion cannot preserve legacy compatibility of a v2 snapshot generation")
		}
		if current.Binding == generation.Next.Binding {
			binding = generation.Next.Binding
		} else if current != generation.Previous {
			return binding, errors.New("snapshot generation does not extend current WAL receipt")
		}
	case !errors.Is(err, os.ErrNotExist):
		return binding, err
	}
	return binding, nil
}

func (j *mvccWALJournal) verifyConversionReceipt(r mvccWALRecoveryReceipt, binding mvccWALRecoveryBinding, observed mvccWALRecoveryBoundary) error {
	c := j.certificate
	if !r.matchesEnrollment(c.receipt) {
		return errors.New("WAL conversion receipt changed independent admission")
	}
	return r.verify(c.keyID, c.key, binding, c.receipt.Activation, observed)
}

func (j *mvccWALJournal) verifyConvertedWAL(ctx context.Context, expected mvccWALRecoveryReceipt) error {
	var result mvccWALRecoveryReceipt
	if err := readMVCCWALJournalRecord(j.dir, mvccWALCommitFile, &result); err != nil {
		return err
	}
	if result != expected {
		return errors.New("WAL conversion readback differs from expected receipt")
	}
	observed, _, err := readJournalWAL(ctx, j.dir, filepath.Join(j.dir, walDirName), expected.Boundary.FirstSegment, expected.Version)
	if err != nil {
		return err
	}
	return j.verifyConversionReceipt(result, expected.Binding, observed.boundary)
}

func retainWALConversionSource(dir string, source mvccWALRecoveryReceipt) error {
	name := fmt.Sprintf("wal-conversion-source-%x.json", source.Tag)
	var prior mvccWALRecoveryReceipt
	err := readMVCCWALJournalRecord(dir, name, &prior)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return writeMVCCWALJournalRecord(dir, name, source)
	case err != nil:
		return err
	case prior != source:
		return errors.New("WAL conversion source archive differs from canonical receipt")
	default:
		return syncDir(dir)
	}
}
