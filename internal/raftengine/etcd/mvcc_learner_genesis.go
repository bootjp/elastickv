package etcd

import (
	"context"
	"os"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.uber.org/zap"
)

const (
	mvccLearnerInitialWAL   = ".mvcc-learner-wal"
	mvccLearnerStageBinding = ".mvcc-learner-genesis.json"
)

// The staged WAL keeps native baseline metadata. Its sibling binding is
// synced before the WAL is published, and records its exact empty boundary
// and enrollment. Native WAL directories contain only native segments.
func stageInitialLearnerWAL(ctx context.Context, dir string, receipt mvccWALRecoveryReceipt) (mvccWALRecoveryBoundary, error) {
	stage := filepath.Join(dir, mvccLearnerInitialWAL)
	binding, bound, err := readLearnerStageBinding(dir, receipt)
	if err != nil {
		return mvccWALRecoveryBoundary{}, err
	}
	info, err := atomicdir.Lstat(stage)
	if errors.Is(err, os.ErrNotExist) {
		return createBoundLearnerWAL(ctx, dir, stage, receipt, binding)
	}
	if err != nil || !info.IsDir() || !bound {
		return mvccWALRecoveryBoundary{}, errors.Join(errors.New("invalid or unbound staged learner WAL directory"), err)
	}
	boundary, err := readMVCCLearnerInitialWAL(ctx, dir, stage, receipt)
	if err != nil {
		return boundary, err
	}
	if !matchesLearnerStageBinding(binding, receipt, boundary) {
		return boundary, errors.New("staged learner WAL differs from its recorded genesis")
	}
	return boundary, syncDir(dir)
}

func readLearnerStageBinding(dir string, receipt mvccWALRecoveryReceipt) (mvccWALRecoveryReceipt, bool, error) {
	var binding mvccWALRecoveryReceipt
	err := readMVCCWALJournalRecord(dir, mvccLearnerStageBinding, &binding)
	if errors.Is(err, os.ErrNotExist) {
		return binding, false, nil
	}
	if err != nil {
		return binding, false, errors.Wrap(err, "read staged learner enrollment")
	}
	if !matchesLearnerStageBinding(binding, receipt, binding.Boundary) {
		return binding, false, errors.New("staged learner WAL is bound to a different enrollment")
	}
	return binding, true, nil
}

func matchesLearnerStageBinding(binding, receipt mvccWALRecoveryReceipt, boundary mvccWALRecoveryBoundary) bool {
	receipt.Boundary = boundary
	return binding == receipt
}

func createBoundLearnerWAL(ctx context.Context, dir, stage string, receipt, binding mvccWALRecoveryReceipt) (mvccWALRecoveryBoundary, error) {
	scratch, err := os.MkdirTemp(dir, ".mvcc-learner-stage-")
	if err != nil {
		return mvccWALRecoveryBoundary{}, errors.WithStack(err)
	}
	defer func() { _ = atomicdir.RemoveAll(scratch) }()
	// Native WAL creation installs its own directory. Exclusive ownership
	// prevents another ElasticKV process from using the generated name.
	if err := atomicdir.Remove(scratch); err != nil {
		return mvccWALRecoveryBoundary{}, errors.WithStack(err)
	}
	if err := createInitialLearnerWAL(dir, scratch, receipt.learnerWALIdentity()); err != nil {
		return mvccWALRecoveryBoundary{}, err
	}
	boundary, err := readMVCCLearnerInitialWAL(ctx, dir, scratch, receipt)
	if err != nil {
		return boundary, err
	}
	if err := persistLearnerStageBinding(dir, receipt, binding, boundary); err != nil {
		return boundary, err
	}
	if err := atomicdir.RenameSibling(scratch, stage); err != nil {
		return boundary, errors.WithStack(err)
	}
	return boundary, syncDir(dir)
}

func persistLearnerStageBinding(dir string, receipt, binding mvccWALRecoveryReceipt, boundary mvccWALRecoveryBoundary) error {
	if binding != (mvccWALRecoveryReceipt{}) {
		if !matchesLearnerStageBinding(binding, receipt, boundary) {
			return errors.New("recreated learner WAL differs from its recorded genesis")
		}
		return syncDir(dir)
	}
	receipt.Boundary = boundary
	return writeMVCCWALJournalRecord(dir, mvccLearnerStageBinding, receipt)
}

func createInitialLearnerWAL(dir, stage string, identity *WALIdentity) error {
	metadata, err := encodeWALIdentity(identity)
	if err != nil {
		return err
	}
	writer, err := wal.Create(zap.NewNop(), stage, metadata)
	if err != nil {
		return errors.WithStack(err)
	}
	return errors.Join(writer.Sync(), writer.Close(), syncDir(stage), syncDir(dir))
}

func readMVCCLearnerInitialWAL(ctx context.Context, dir, path string, receipt mvccWALRecoveryReceipt) (mvccWALRecoveryBoundary, error) {
	image, err := readActiveMVCCWAL(path, "")
	if err != nil {
		return mvccWALRecoveryBoundary{}, err
	}
	if err := verifyWALIdentity(image.metadata, receipt.learnerWALIdentity()); err != nil {
		return mvccWALRecoveryBoundary{}, err
	}
	boundary, _, err := readMVCCWALAt(ctx, dir, path)
	if err == nil && (boundary.Last != 0 || boundary.Commit != 0 || boundary.Term != 0 || boundary.Vote != 0) {
		err = errors.New("waiting learner genesis WAL must be empty")
	}
	return boundary, err
}

func (j *mvccWALJournal) publishInitialLearnerWAL(ctx context.Context) error {
	if j.introduction.provision.Introduced != [32]byte{} {
		return nil
	}
	live := filepath.Join(j.dir, walDirName)
	stage := filepath.Join(j.dir, mvccLearnerInitialWAL)
	path := stage
	if _, err := os.Lstat(live); err == nil {
		if _, err := os.Lstat(stage); !os.IsNotExist(err) {
			return errors.Join(errors.New("both staged and live learner genesis WAL paths exist"), err)
		}
		path = live
	} else if !os.IsNotExist(err) {
		return errors.WithStack(err)
	}
	observed, err := readMVCCLearnerInitialWAL(ctx, j.dir, path, j.certificate.receipt)
	if err != nil {
		return err
	}
	if observed != j.certificate.receipt.Boundary {
		return errors.New("staged learner WAL differs from its independently provisioned genesis")
	}
	if path == stage {
		if err := os.Rename(stage, live); err != nil {
			return errors.WithStack(err)
		}
	}
	return syncDir(j.dir)
}
