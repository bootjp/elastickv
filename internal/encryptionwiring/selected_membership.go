package encryptionwiring

import (
	"io"
	"os"
	"path/filepath"
	"strconv"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

type SelectedGroup struct {
	Native        *etcd.ReceivedSnapshotOpen
	Legacy        *LegacySelection
	Store         *store.PebbleLifecycle
	Exists        bool
	RegistryStage *PendingRegistryStage
}

func checkSelectedMembership(in MembershipStartupGuardInput, sc *encryption.Sidecar) error {
	if err := checkSelectedRoster(in); err != nil {
		return err
	}
	for _, group := range in.Groups {
		if group.ID == noderuntime.DedicatedTSORaftGroupID {
			continue
		}
		g := in.Selected[group.ID]
		if group.ID != in.DefaultGroup && g.Native.SnapshotIndex() == 0 && g.Legacy == nil {
			continue
		}
		if err := checkSelectedRegistry(in, g, group.ID, sc); err != nil {
			return errors.Wrapf(err, "pre-bump writer registry for group %d", group.ID)
		}
	}
	return nil
}

func checkSelectedRegistry(in MembershipStartupGuardInput, group SelectedGroup, id uint64, sc *encryption.Sidecar) error {
	local := etcd.DeriveNodeID(in.RaftID)
	key, ok := sc.Keys[strconv.FormatUint(uint64(sc.Active.Storage), 10)]
	if !ok {
		return errors.WithStack(encryption.ErrSidecarActiveKeyMissing)
	}
	requireStorageRow := id == in.DefaultGroup && sc.StorageEnvelopeActive
	payload, present, err := group.registryPayload()
	if err != nil {
		return errors.WithStack(err)
	}
	if group.Native.Pending() && !present {
		return errors.New("missing pinned candidate payload")
	}
	dir := noderuntime.GroupDataDir(in.RaftDir, in.RaftID, id, in.Multi)
	full := present
	if err := group.inspectExistingRegistry(func(st store.MVCCStore) error {
		var err error
		full, err = group.requiresRegistryRestore(dir, payload, present, st)
		if err != nil {
			return err
		}
		return checkSelectedRegistryEpochs(st, local, sc, key.LocalEpoch, requireStorageRow && !full)
	}); err != nil {
		return err
	}
	return checkCandidateRegistry(in, group, id, sc, dir, payload, full)
}

func checkCandidateRegistry(in MembershipStartupGuardInput, group SelectedGroup, id uint64, sc *encryption.Sidecar, dir string, payload io.Reader, full bool) error {
	local := etcd.DeriveNodeID(in.RaftID)
	if !full && group.Legacy == nil {
		return nil
	}
	if err := encryption.HydrateKeystoreFromSidecar(in.Keystore, in.Unwrapper, sc); err != nil {
		return errors.WithStack(err)
	}
	cipher, err := encryption.NewCipher(in.Keystore)
	if err != nil {
		return errors.WithStack(err)
	}
	if group.Legacy != nil {
		if err := group.Legacy.checkRegistryTail(sc, local, cipher); err != nil {
			return err
		}
	}
	if !full {
		return nil
	}
	stage, payload, err := group.registrySource(dir, payload)
	if err != nil {
		return err
	}
	return inspectCandidateRegistry(stage, id, payload, cipher, func(st store.MVCCStore) error {
		return checkSelectedRegistryEpochs(st, local, sc, sc.Keys[strconv.FormatUint(uint64(sc.Active.Storage), 10)].LocalEpoch, id == in.DefaultGroup && sc.StorageEnvelopeActive)
	})
}

func (group SelectedGroup) registrySource(dir string, payload io.Reader) (*PendingRegistryStage, io.Reader, error) {
	var err error
	stage := group.RegistryStage
	if group.Legacy != nil {
		stage, err = prepareRegistryStage(dir, group.Legacy.anchor, group.Legacy.file)
		if err != nil || !os.SameFile(stage.record, group.Legacy.file) {
			return nil, nil, errors.Join(err, errors.New("legacy registry stage owner changed"))
		}
	} else if !group.Native.Pending() {
		stage, payload, err = prepareOrdinaryRegistryStage(dir, group.Native)
		if err != nil {
			return nil, nil, err
		}
	}
	return stage, payload, nil
}

func (group SelectedGroup) requiresRegistryRestore(dir string, payload io.Reader, present bool, st store.MVCCStore) (bool, error) {
	if _, file := payload.(*io.SectionReader); !file || group.Legacy != nil || group.Native.Pending() || st == nil {
		return present, nil
	}
	external, err := etcd.HasExternalRestoreOrigin(dir)
	if err != nil {
		return false, errors.WithStack(err)
	}
	reader, ok := st.(raftengine.AppliedIndexReader)
	if !ok || external {
		return present, nil
	}
	marker, known, err := reader.LastAppliedIndex()
	return !known || marker < group.Native.SnapshotIndex(), errors.WithStack(err)
}
func (group SelectedGroup) inspectExistingRegistry(inspect func(store.MVCCStore) error) error {
	if !group.Exists {
		return inspect(nil)
	}
	return errors.Wrap(group.Store.InspectRecovery(inspect), "inspect existing writer registry")
}

func checkSelectedRegistryEpochs(st store.MVCCStore, local uint64, sc *encryption.Sidecar, storageEpoch uint16, requireStorageRow bool) error {
	var rows encryption.WriterRegistryStore = missingWriterRegistry{}
	if st != nil {
		var err error
		rows, err = store.WriterRegistryFor(st)
		if err != nil {
			return errors.WithStack(err)
		}
	}
	if err := checkLocalEpochRollbackBeforeBump(rows, local, sc.Active.Storage, storageEpoch, requireStorageRow); err != nil {
		return err
	}
	if sc.RaftEnvelopeCutoverIndex == 0 {
		return nil
	}
	raftKey, ok := sc.Keys[strconv.FormatUint(uint64(sc.Active.Raft), 10)]
	if !ok {
		return errors.WithStack(encryption.ErrSidecarActiveKeyMissing)
	}
	// A new raft DEK can await its first registration at startup.
	return checkLocalEpochRollbackBeforeBump(rows, local, sc.Active.Raft, raftKey.LocalEpoch, false)
}

// The candidate is decoded into a private directory. The temporary FSM has
// read keys and no nonce factory. Its HLC, capabilities and pins are private.
func inspectCandidateRegistry(stage *PendingRegistryStage, group uint64, payload io.Reader, cipher *encryption.Cipher, inspect func(store.MVCCStore) error) error {
	return stage.inspect(func(dir string) error {
		return decodeCandidateRegistry(dir, group, payload, cipher, inspect)
	})
}

func decodeCandidateRegistry(dir string, group uint64, payload io.Reader, cipher *encryption.Cipher, inspect func(store.MVCCStore) error) (retErr error) {
	st, err := store.NewPebbleStore(filepath.Join(dir, "fsm.db"), store.WithRecoveryDecryption(cipher))
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { retErr = errors.Join(retErr, st.Close()) }()
	tracker := kv.NewActiveTimestampTracker()
	defer tracker.Close()
	sm := kv.NewKvFSMWithHLCAndTracker(st, nil, tracker, kv.WithRouteHistory(nil, group))
	if err := sm.Restore(payload); err != nil {
		return errors.WithStack(err)
	}
	return inspect(st)
}

func checkSelectedRoster(in MembershipStartupGuardInput) error {
	ids := []uint64{etcd.DeriveNodeID(in.RaftID)}
	for _, group := range in.Groups {
		g := in.Selected[group.ID]
		if g.Native == nil {
			return errors.Errorf("missing selected roster for group %d", group.ID)
		}
		for _, p := range g.Native.Peers() {
			ids = append(ids, fullNodeIDForPersistedPeer(p))
		}
	}
	if err := encryption.CheckNodeIDCollision(ids); err != nil {
		return errors.Wrap(err, "selected Raft member IDs")
	}
	return nil
}

func (g SelectedGroup) registryPayload() (io.Reader, bool, error) {
	if g.Legacy != nil {
		r, present := g.Legacy.payload()
		return r, present, nil
	}
	r, present, err := g.Native.Payload()
	return r, present, errors.WithStack(err)
}
