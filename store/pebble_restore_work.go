package store

import (
	"crypto/rand"
	"os"
	"path/filepath"
	"strings"

	"github.com/cockroachdb/errors"
)

// Native staging belongs to the predecessor. The first restore rename carries
// both together, so recovery never has to guess which sibling DB is scratch.
const restoreWorkName = ".elastickv-restore"
const restoreWorkPerms = 0o700

func restoreWorkDir(dir string) string {
	return filepath.Join(dir, restoreWorkName)
}

func prepareRestoreWork(dir string) (string, error) {
	work, err := openRestoreWork(dir)
	if err != nil {
		return "", err
	}
	return restoreWorkDir(dir), errors.WithStack(work.Close())
}

// Keep the authenticated workspace open through stage creation and cleanup.
func openRestoreWork(dir string) (*os.Root, error) {
	parent, err := os.OpenRoot(filepath.Dir(dir))
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer parent.Close()
	root, err := openPebbleChildRoot(parent, filepath.Base(dir))
	if err != nil {
		return nil, err
	}
	defer root.Close()
	err = root.Mkdir(restoreWorkName, restoreWorkPerms)
	if os.IsExist(err) {
		work, err := reuseRestoreWork(root)
		if work != nil || err != nil {
			return work, err
		}
	} else if err != nil {
		return nil, errors.WithStack(err)
	}
	work, err := openPebbleChildRoot(root, restoreWorkName)
	if err != nil {
		return nil, err
	}
	if err := work.Mkdir(pebbleOwnerMarker(restoreWorkName), restoreWorkPerms); err != nil {
		return nil, errors.Join(err, work.Close(), root.Remove(restoreWorkName))
	}
	return syncOpenedRestoreWork(work)
}

// A nil workspace means the empty, unmarked entry has been replaced.
func reuseRestoreWork(root *os.Root) (*os.Root, error) {
	work, err := openPebbleChildRoot(root, restoreWorkName)
	if err != nil {
		return nil, errors.Wrap(err, "invalid Pebble restore workspace")
	}
	owned, err := hasPebbleOwnerAt(work, ".", restoreWorkName)
	if err != nil {
		return nil, errors.Join(err, work.Close())
	}
	if owned {
		return syncOpenedRestoreWork(work)
	}
	if err := work.Close(); err != nil {
		return nil, errors.WithStack(err)
	}
	return nil, replaceEmptyRestoreWorkspace(root)
}

// Persist ownership before creating any children. A crash in the
// creation window can then leave at most an empty unmarked workspace.
func syncOpenedRestoreWork(work *os.Root) (*os.Root, error) {
	file, err := work.Open(".")
	if err != nil {
		return nil, errors.Join(err, work.Close())
	}
	if err := errors.Join(file.Sync(), file.Close()); err != nil {
		return nil, errors.Join(err, work.Close())
	}
	return work, nil
}

// Mkdir can survive a crash before the owner marker. Only the empty real
// directory at the reserved name may be reclaimed under the lifecycle lock.
func replaceEmptyRestoreWorkspace(root *os.Root) error {
	info, err := root.Lstat(restoreWorkName)
	if err != nil || !info.IsDir() {
		return errors.Join(err, errors.New("invalid Pebble restore workspace"))
	}
	if err := root.Remove(restoreWorkName); err != nil {
		return errors.Wrap(err, "invalid Pebble restore workspace")
	}
	return errors.WithStack(root.Mkdir(restoreWorkName, restoreWorkPerms))
}

// The predecessor already has its backup name. Persist this decision before
// installing the candidate, while a missing live name still selects the predecessor.
func markRestoreRollback(backup string) error {
	work, err := prepareRestoreWork(backup)
	if err != nil {
		return err
	}
	quarantine := filepath.Join(work, "rollback")
	root, err := os.OpenRoot(work)
	if err != nil {
		return errors.WithStack(err)
	}
	defer root.Close()
	if err := root.Mkdir("rollback", restoreWorkPerms); err != nil {
		return errors.WithStack(err)
	}
	if err := markPebbleOwner(quarantine, filepath.Base(backup)); err != nil {
		return err
	}
	if err := syncRestoreDirectory(quarantine); err != nil {
		return err
	}
	if err := syncRestoreDirectory(work); err != nil {
		return err
	}
	return syncRestoreDirectory(backup)
}

func restoreRollbackPending(backup string) (bool, error) {
	work := restoreWorkDir(backup)
	owned, err := hasPebbleOwner(work, restoreWorkName)
	if err != nil || !owned {
		return true, err
	}
	accepted, err := hasPebbleOwner(work, "accepted/"+filepath.Base(backup))
	if err != nil {
		return true, err
	}
	confirmed, err := hasPebbleOwner(work, "confirmed/"+filepath.Base(backup))
	if err != nil {
		return true, err
	}
	if accepted != confirmed {
		return true, errors.New("ambiguous Pebble restore acceptance; preserving candidate and predecessor")
	}
	return !accepted, nil
}

var errRestoreConfirmation = errors.New("persist Pebble restore confirmation")

// Keep the rollback marker and quarantine directory allocated throughout
// installation. Rejecting a candidate never requires another Mkdir.
func acceptRestore(backup string, syncDirectory func(string) error) error {
	work := restoreWorkDir(backup)
	id := "accepted/" + filepath.Base(backup)
	if err := markPebbleOwner(work, id); err != nil {
		return err
	}
	if err := syncDirectory(work); err != nil {
		return err
	}
	// The first marker is now durable. If writing or syncing its
	// confirmation fails, preserve both names for cold recovery.
	if err := markPebbleOwner(work, "confirmed/"+filepath.Base(backup)); err != nil {
		return errors.Join(errRestoreConfirmation, err)
	}
	if err := syncDirectory(work); err != nil {
		return errors.Join(errRestoreConfirmation, err)
	}
	return nil
}

func finishRestoreRollback(dir, backup string, rename func(string, string) error) error {
	work := restoreWorkDir(backup)
	owned, err := hasPebbleOwner(work, restoreWorkName)
	if err != nil || !owned {
		return errors.Join(err, errors.New("unowned rollback workspace"))
	}
	rollback := filepath.Join(work, "rollback")
	owned, err = hasPebbleOwner(rollback, filepath.Base(backup))
	if err != nil || !owned {
		return errors.Join(err, errors.New("unowned rollback quarantine"))
	}
	if err := quarantineRestoreCandidate(dir, backup, rollback, rename); err != nil {
		return err
	}
	if err := syncRestoreDirectory(rollback); err != nil {
		return err
	}
	return errors.WithStack(rename(backup, dir))
}

func quarantineRestoreCandidate(dir, backup, rollback string, rename func(string, string) error) error {
	// A missing live name means the install never happened or the rejected
	// DB is already inside the predecessor. Preserve both until recovery.
	if _, err := statRestoreEntry(dir); err == nil {
		owned, err := hasPebbleOwner(dir, "candidate/"+filepath.Base(backup))
		if err != nil || !owned {
			return errors.Join(err, errors.New("unexpected live Pebble database during restore rollback"))
		}
		if err := rename(dir, filepath.Join(rollback, "rejected")); err != nil {
			return errors.WithStack(err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func newRestoreStage(dir, prefix string) (string, error) {
	root, err := openRestoreWork(dir)
	if err != nil {
		return "", err
	}
	defer root.Close()
	name := prefix + rand.Text()
	if !filepath.IsLocal(name) || name != filepath.Base(name) {
		return "", errors.New("invalid Pebble restore stage prefix")
	}
	if err := root.Mkdir(name, restoreWorkPerms); err != nil {
		return "", errors.WithStack(err)
	}
	stage, err := openPebbleChildRoot(root, name)
	if err != nil {
		return "", err
	}
	if err := stage.Mkdir(pebbleOwnerMarker(restoreStageIdentity(name)), restoreWorkPerms); err != nil {
		return "", errors.Join(err, stage.Close(), root.Remove(name))
	}
	return filepath.Join(restoreWorkDir(dir), name), errors.WithStack(stage.Close())
}

func restoreStageIdentity(stage string) string {
	return "stage/" + filepath.Base(stage)
}

func removeRestoreStage(stage string) error {
	return removePebbleArtifact(stage, restoreStageIdentity(stage))
}

// Move the accepted backup out of the recovery namespace before removing
// files. A crash during recursive deletion then leaves only owned scratch.
func removeAcceptedRestoreBackup(dir, backup string) error {
	id := restoreBackupIdentity(dir, backup)
	owned, err := hasPebbleOwner(backup, id)
	if err != nil || !owned {
		return err
	}
	if err := syncAcceptedRestoreDecision(backup); err != nil {
		return err
	}
	work, err := prepareRestoreWork(dir)
	if err != nil {
		return err
	}
	retired := filepath.Join(work, filepath.Base(backup))
	if err := moveRestoreBackup(backup, filepath.Join(filepath.Base(dir), restoreWorkName, filepath.Base(backup))); err != nil {
		return err
	}
	if err := syncRestoreDirectory(filepath.Dir(dir)); err != nil {
		return err
	}
	if err := syncRestoreDirectory(work); err != nil {
		return err
	}
	return removePebbleArtifact(retired, id)
}

func syncAcceptedRestoreDecision(backup string) error {
	if err := checkRestoreBackupClaim(backup); err != nil {
		return err
	}
	pending, err := restoreRollbackPending(backup)
	if err != nil || pending {
		return errors.Join(err, errors.New("refusing to remove undecided restore backup"))
	}
	// During cold recovery both entries may be visible after a failed sync.
	return syncRestoreDirectory(restoreWorkDir(backup))
}

func restoreBackupIdentity(dir, backup string) string {
	return "restore-backup/" + filepath.Base(dir) + "/" + filepath.Base(backup)
}

func checkRestoreBackupClaim(backup string) error {
	claimed, err := independentPebbleClaim(backup)
	if claimed {
		return errors.New("conflicting Pebble restore backup ownership")
	}
	return err
}

const restoreBackupSuffix = "-restore-backup-"

func restorePrimaryForBackup(backup string) string {
	name := filepath.Base(backup)
	if i := strings.LastIndex(name, restoreBackupSuffix); i > 0 {
		return filepath.Join(filepath.Dir(backup), name[:i])
	}
	return ""
}

// A legacy predecessor can still carry the primary identity even though
// the operation-specific marker was never recorded.
func isRestorePredecessor(dir, backup string) (bool, error) {
	owned, err := hasPebbleOwner(backup, restoreBackupIdentity(dir, backup))
	if err != nil || owned {
		return owned, err
	}
	return hasPebbleOwner(backup, pebbleDBIdentity(dir))
}

// Recovery and retirement move a sibling backup within its pinned parent.
// Bind both names to the same directory handle across the rename.
func moveRestoreBackup(backup, destination string) error {
	parent, err := os.OpenRoot(filepath.Dir(backup))
	if err != nil {
		return errors.WithStack(err)
	}
	defer parent.Close()
	return errors.WithStack(parent.Rename(filepath.Base(backup), destination))
}

func statRestoreEntry(path string) (os.FileInfo, error) {
	parent, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer parent.Close()
	info, err := parent.Lstat(filepath.Base(path))
	return info, errors.WithStack(err)
}
