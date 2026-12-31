package etcd

import (
	"context"
	"io"
	"os"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryption/fsmwire"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func (j *mvccWALJournal) verifyWALConversionLayout(current mvccWALRecoveryReceipt) error {
	if current.Protected != (WALIdentity{}) || current.Enrollment.Peer != 0 ||
		current.Binding != j.certificate.binding || !current.matchesEnrollment(j.certificate.receipt) {
		return errors.New("WAL journal v2 requires an unprotected original generation without learner enrollment")
	}
	if err := verifyWALConversionFiles(j.dir); err != nil {
		return err
	}
	origin, err := readExternalRestoreOrigin(j.dir)
	if err != nil {
		return err
	}
	if origin != nil {
		return errors.New("WAL journal v2 cannot operate on an external restore generation")
	}
	return nil
}

func verifyWALConversionFiles(dir string) error {
	if err := verifyPlainWALEngineMarker(dir); err != nil {
		return err
	}
	for _, name := range []string{
		filepath.Join("fsm.db", atomicdir.SnapshotGenerationFile),
		atomicdir.SnapshotGenerationSwapDir,
		mvccReceivedWALDir,
	} {
		if _, err := atomicdir.Lstat(filepath.Join(dir, name)); !errors.Is(err, os.ErrNotExist) {
			return errors.Join(errors.New("WAL journal v2 cannot operate with a snapshot generation exchange"), err)
		}
	}
	for _, name := range []string{encryption.SidecarFilename, encryption.SidecarTmpFilename} {
		if _, err := atomicdir.Lstat(filepath.Join(dir, "encryption", name)); !errors.Is(err, os.ErrNotExist) {
			return errors.Join(errors.New("WAL journal v2 does not support a local encryption sidecar"), err)
		}
	}
	return nil
}

func (j *mvccWALJournal) verifyOfflineWALConversionScope(ctx context.Context, verifySnapshot func(io.Reader) error) (err error) {
	var current mvccWALRecoveryReceipt
	if err := readMVCCWALJournalRecord(j.dir, mvccWALCommitFile, &current); err != nil {
		return err
	}
	if err := j.verifyWALConversionLayout(current); err != nil {
		return err
	}
	if err := j.verifyConversionReceipt(current, j.certificate.binding, current.Boundary); err != nil {
		return err
	}
	walDir := filepath.Join(j.dir, walDirName)
	var p mvccWALPreparation
	prepareErr := readMVCCWALJournalRecord(j.dir, mvccWALPrepareFile, &p)
	switch {
	case prepareErr == nil:
		if err := j.verifyPlainWALPreparation(ctx, p, current, verifySnapshot); err != nil {
			return err
		}
		// Read exactly the authenticated prefix, even if the preparation
		// left a torn suffix. Existing redo owns canonical WAL recovery.
		stage, err := os.MkdirTemp(j.dir, mvccWALRedoPrefix)
		if err != nil {
			return errors.WithStack(err)
		}
		defer func() { err = errors.Join(err, os.RemoveAll(stage)) }()
		if err := copyMVCCWALPrefix(walDir, stage, current.Boundary); err != nil {
			return err
		}
		walDir = stage
	case !errors.Is(prepareErr, os.ErrNotExist):
		return prepareErr
	}
	return j.verifyPlainWALConversionHistory(ctx, walDir, current, verifySnapshot)
}

func (j *mvccWALJournal) verifyPlainWALPreparation(ctx context.Context, p mvccWALPreparation, current mvccWALRecoveryReceipt, verifySnapshot func(io.Reader) error) error {
	j.current = current
	if err := j.authenticatePrepared(p); err != nil {
		return err
	}
	if len(p.Snapshot) != 0 {
		var snapshot raftpb.Snapshot
		if err := proto.Unmarshal(p.Snapshot, &snapshot); err != nil {
			return errors.WithStack(err)
		}
		if _, err := digestMVCCWALBaseWithProbe(ctx, j.dir, nil, &snapshot, verifySnapshot); err != nil {
			return err
		}
	}
	_, entries, err := p.decodeUpdate()
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if err := verifyPlainWALConversionEntry(entry); err != nil {
			return err
		}
	}
	return nil
}

func (j *mvccWALJournal) verifyPlainWALConversionHistory(ctx context.Context, walDir string, current mvccWALRecoveryReceipt, verifySnapshot func(io.Reader) error) error {
	// Inspect retained entries as well as the selected authenticated snapshot
	// base. Segments already purged by an ordinary checkpoint are covered by
	// that base and the operator's explicit unencrypted deployment setting.
	image, err := readActiveMVCCWAL(walDir, current.Boundary.FirstSegment)
	if err != nil {
		return err
	}
	if err := verifyWALIdentity(image.metadata, nil); err != nil {
		return err
	}
	if err := verifyPlainWALConversionEntries(ctx, image); err != nil {
		return err
	}
	snapshot, err := selectBaselineSnapshot(j.dir, image)
	if err != nil {
		return err
	}
	baseDigest, err := digestMVCCWALBaseWithProbe(ctx, j.dir, image.metadata, snapshot, verifySnapshot)
	if err != nil {
		return err
	}
	meta := snapshot.GetMetadata()
	observed, _, err := boundaryFromWALImage(ctx, image, meta.GetIndex(), meta.GetTerm(), baseDigest, mvccWALCommittedHash{}, nil)
	if err != nil {
		return err
	}
	if err := bindWALConversionPhysical(ctx, walDir, current.Version, &observed.boundary); err != nil {
		return err
	}
	if observed.boundary != current.Boundary {
		return errors.New("WAL conversion history differs from the authenticated commit")
	}
	return nil
}

func bindWALConversionPhysical(ctx context.Context, walDir string, version uint8, boundary *mvccWALRecoveryBoundary) error {
	if version != mvccWALV2 {
		return nil
	}
	cursor, err := scanMVCCWALV2(ctx, walDir, *boundary)
	if err != nil {
		return err
	}
	boundary.Physical, err = cursor.physical()
	return err
}

func verifyPlainWALConversionEntries(ctx context.Context, image *baselineWALImage) error {
	for _, index := range image.entryIndexes {
		if err := ctx.Err(); err != nil {
			return errors.WithStack(err)
		}
		if err := verifyPlainWALConversionEntry(image.entries[index]); err != nil {
			return err
		}
	}
	return nil
}

func verifyPlainWALConversionEntry(entry *raftpb.Entry) error {
	if entry.GetType() != raftpb.EntryNormal || len(entry.GetData()) == 0 {
		return nil
	}
	_, payload, ok := decodeProposalEnvelope(entry.GetData())
	if !ok || len(payload) == 0 {
		return errors.New("WAL conversion cannot classify an unrecognized Raft entry")
	}
	// Raft envelopes use v1 with a zero flag. Decoding the framing does not
	// require keys. Encryption control history also disqualifies the group.
	envelope, _ := encryption.DecodeEnvelope(payload)
	if (envelope != nil && envelope.KeyID != 0) ||
		payload[0] == fsmwire.OpRegistration || encryptionRelevantPayload(payload) {
		return errors.New("WAL journal v2 does not support encryption")
	}
	return nil
}

const maxWALEngineMarkerBytes = 4096

func verifyPlainWALEngineMarker(dir string) (err error) {
	file, err := atomicdir.OpenFile(filepath.Join(dir, raftbootstrap.MarkerFile), os.O_RDONLY, 0)
	if err != nil {
		return errors.Wrap(err, "WAL conversion requires an existing native Raft engine marker")
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	body, err := io.ReadAll(io.LimitReader(file, maxWALEngineMarkerBytes))
	if err != nil {
		return errors.WithStack(err)
	}
	marker, err := raftbootstrap.ParseMarker(body)
	if err != nil {
		return errors.WithStack(err)
	}
	if marker != raftbootstrap.MarkerLegacy {
		return errors.New("WAL conversion does not support protected Raft engine markers")
	}
	return nil
}
