package encryptionwiring

import (
	"io"
	"os"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/cockroachdb/errors"
)

const (
	registryStageName                = ".received-registry-inspection"
	registryStageOwner               = registryStageName + ".owner"
	pendingInstallRecord             = "received-snapshot.pending"
	privateStageMode     os.FileMode = 0700
)

// PendingRegistryStage is used only under the group root lock. A hard link to
// the verified pending record identifies exactly which installation owns the
// staging directory, including across a process death during recursive removal.
type PendingRegistryStage struct {
	root   string
	anchor string
	record os.FileInfo
}

// PreparePendingRegistryStage reclaims a previous inspection even if this boot
// no longer needs write wiring. The caller has already selected pending under
// continuous native root ownership.
func PreparePendingRegistryStage(path string) (*PendingRegistryStage, error) {
	return prepareRegistryStage(path, pendingInstallRecord, nil)
}

// The independent scratch DB is disposable. Its owner link binds cleanup
// after a crash to the same ordinary startup descriptor under the group lock.
func prepareOrdinaryRegistryStage(path string, selected *etcd.ReceivedSnapshotOpen) (*PendingRegistryStage, io.Reader, error) {
	descriptor, pin, err := selected.Descriptor()
	if err != nil {
		return nil, nil, errors.WithStack(err)
	}
	anchor, err := filepath.Rel(path, descriptor)
	if err != nil || !filepath.IsLocal(anchor) {
		return nil, nil, errors.Join(err, errors.New("descriptor outside selected root"))
	}
	payload, present, err := selected.Payload()
	if err != nil || !present {
		return nil, nil, errors.Join(err, errors.New("missing selected registry body"))
	}
	stage, err := prepareRegistryStage(path, anchor, pin)
	return stage, payload, err
}

func prepareRegistryStage(path, anchor string, pin os.FileInfo) (*PendingRegistryStage, error) {
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer root.Close()
	record, err := root.Lstat(anchor)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if !record.Mode().IsRegular() || pin != nil && !os.SameFile(record, pin) {
		return nil, errors.New("irregular pending registry stage record")
	}
	s := &PendingRegistryStage{root: path, anchor: anchor, record: record}
	if err := s.reclaim(root); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *PendingRegistryStage) reclaim(root *os.Root) error {
	owner, err := root.Lstat(registryStageOwner)
	if os.IsNotExist(err) {
		if _, err := root.Lstat(registryStageName); !os.IsNotExist(err) {
			return errors.Join(errors.New("unowned registry stage"), err)
		}
		return nil
	}
	if err != nil {
		return errors.WithStack(err)
	}
	pending, err := root.Lstat(s.anchor)
	if err != nil {
		return errors.WithStack(err)
	}
	if !os.SameFile(s.record, owner) || !os.SameFile(owner, pending) {
		return errors.New("registry stage owner differs from pending installation")
	}
	return removeOwnedRegistryStage(root)
}

func removeOwnedRegistryStage(root *os.Root) error {
	dir, err := root.Lstat(registryStageName)
	if err != nil && !os.IsNotExist(err) {
		return errors.WithStack(err)
	}
	if dir != nil && !dir.IsDir() {
		return errors.New("registry stage directory replaced")
	}
	if err := root.RemoveAll(registryStageName); err != nil {
		return errors.WithStack(err)
	}
	if err := syncRegistryRoot(root); err != nil {
		return err
	}
	if err := root.Remove(registryStageOwner); err != nil {
		return errors.WithStack(err)
	}
	return syncRegistryRoot(root)
}

func (s *PendingRegistryStage) inspect(fn func(string) error) (retErr error) {
	if s == nil {
		return errors.New("missing group-owned registry staging area")
	}
	root, err := os.OpenRoot(s.root)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { retErr = errors.Join(retErr, root.Close()) }()
	if err := s.reclaim(root); err != nil {
		return err
	}
	if err := root.Link(s.anchor, registryStageOwner); err != nil {
		return errors.WithStack(err)
	}
	info, err := root.Lstat(registryStageOwner)
	if err != nil || !os.SameFile(s.record, info) {
		return errors.Join(errors.New("pending registry installation replaced"), err)
	}
	if err := syncRegistryRoot(root); err != nil {
		return err
	}
	if err := root.Mkdir(registryStageName, privateStageMode); err != nil {
		// A failed exclusive create confers no ownership over this name.
		return errors.Join(err, root.Remove(registryStageOwner), syncRegistryRoot(root))
	}
	defer func() { retErr = errors.Join(retErr, s.reclaim(root)) }()
	return fn(filepath.Join(root.Name(), registryStageName))
}

func syncRegistryRoot(root *os.Root) error {
	dir, err := root.Open(".")
	if err != nil {
		return errors.WithStack(err)
	}
	return errors.Join(dir.Sync(), dir.Close())
}
