package etcd

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
)

func (r *receivedRecord) checkPayload(p *receivedPayload) error {
	if p.size != r.Size || p.digest != r.PayloadSHA || (p.file != nil) != r.Token {
		return errors.New("received payload binding mismatch")
	}
	return p.verifyPath()
}

func (r *receivedRecord) checkCandidate(dir string, p *receivedPayload) error {
	if err := r.checkPayload(p); err != nil {
		return err
	}
	path := filepath.Join(dir, snapDirName, r.Descriptor)
	if err := baselineRegularFile(path); err != nil {
		return err
	}
	s, err := snap.Read(zap.NewNop(), path)
	if err != nil {
		return errors.WithStack(err)
	}
	c, err := cutOf(s)
	if err != nil {
		return err
	}
	if c != r.After {
		return errors.New("received descriptor digest mismatch")
	}
	return nil
}
func (r *receivedRecord) bind(cfg OpenConfig, metadata []byte) error {
	if r.Node != cfg.NodeID || r.Group != cfg.GroupID || r.Member != cfg.LocalID || r.Address != cfg.LocalAddress || !bytes.Equal(metadata, r.Metadata) {
		return errors.Wrap(ErrWALIdentity, "pending local identity mismatch")
	}
	return verifyWALIdentity(metadata, cfg.NativeIdentity)
}

// Both names were durably absent before publication. Exactly one name may
// exist after an interrupted rename. Stabilize both parents on every retry.
func quarantineReceived(src, dst string, required bool, verify func(string) error) error {
	if err := moveReceivedToQuarantine(src, dst, required, verify); err != nil {
		return err
	}
	if err := baselineSyncDirectory(filepath.Dir(dst)); err != nil {
		return err
	}
	return baselineSyncDirectory(filepath.Dir(src))
}

func moveReceivedToQuarantine(src, dst string, required bool, verify func(string) error) error {
	absent, err := pathAbsent(src)
	if err != nil {
		return err
	}
	retired, err := pathAbsent(dst)
	if err != nil {
		return err
	}
	if !absent && !retired {
		return errors.New("ambiguous received quarantine names")
	}
	if absent && retired {
		if required {
			return errors.Wrap(os.ErrNotExist, src)
		}
		return nil
	}
	if absent {
		return verifyQuarantinedName(dst, verify)
	}
	if err := verifyQuarantinedName(src, verify); err != nil {
		return err
	}
	return renameDirNoReplace(src, dst)
}

func verifyQuarantinedName(path string, verify func(string) error) error {
	if verify == nil {
		return nil
	}
	return verify(path)
}
func (r *receivedRecord) retireSibling(dir string, selected bool) error {
	src := filepath.Join(dir, r.Sibling)
	if !r.Replace {
		return requireReceivedPathsAbsent(src, src+".retained")
	}
	verify := func(path string) error {
		if err := baselineRegularDirectory(path); err != nil {
			return err
		}
		// The exchange has two distinct parents. Stabilize the inactive
		// side too, including a process restart between exchange and fsync.
		if err := baselineSyncDirectory(path); err != nil {
			return err
		}
		if !selected {
			return nil
		}
		image, err := inspectReceivedWAL(dir, filepath.Join(path, walDirName), r.After.Index, false)
		if err != nil {
			return err
		}
		defer image.spool.close()
		if err = r.verifyBefore(&image.header); err != nil {
			return err
		}
		return r.checkStreamedDescriptor(dir, image.cut, "inactive WAL predecessor differs")
	}
	return quarantineReceived(src, src+".retained", selected, verify)
}
func (r *receivedRecord) quarantineCandidate(dir string) error {
	src := filepath.Join(dir, snapDirName, r.Descriptor)
	dst := filepath.Join(dir, r.Sibling+".descriptor")
	if err := quarantineReceived(src, dst, false, baselineRegularFile); err != nil {
		return err
	}
	if err := r.retireSibling(dir, false); err != nil {
		return err
	}
	return r.retainQuarantinedPayload(dir, dst)
}

func (r *receivedRecord) retainQuarantinedPayload(dir, dst string) error {
	// Preserve the candidate payload with a quarantined (possibly partial)
	// descriptor even after the normal index-based retention sweep.
	absent, err := pathAbsent(dst)
	if err != nil {
		return err
	}
	if absent || !r.Token {
		if missing, err := pathAbsent(filepath.Join(dir, r.Sibling+".payload")); err != nil {
			return err
		} else if !missing {
			return errors.New("unexpected received quarantine payload")
		}
		return nil
	}
	path := fsmSnapPath(filepath.Join(dir, fsmSnapDirName), r.After.Index)
	retained := filepath.Join(dir, r.Sibling+".payload")
	return retainReceivedPayloadLink(dir, path, retained)
}

func retainReceivedPayloadLink(dir, path, retained string) error {
	source, err := os.Lstat(path)
	if err != nil {
		return errors.WithStack(err)
	}
	target, err := os.Lstat(retained)
	switch {
	case os.IsNotExist(err):
		if err = os.Link(path, retained); err != nil {
			return errors.WithStack(err)
		}
	case err != nil:
		return errors.WithStack(err)
	case !os.SameFile(source, target):
		return errors.New("quarantined received payload differs")
	}
	return baselineSyncDirectory(dir)
}

func (r *receivedRecord) checkPredecessorDescriptor(dir string, image *baselineWALImage, mismatch string) error {
	return r.checkStreamedDescriptor(dir, latestCommittedSnapshot(image.snapshots, image.hardState.GetCommit()), mismatch)
}
func (r *receivedRecord) reconcileRoster(cfg OpenConfig, s *raftpb.Snapshot) ([]Peer, error) {
	inv, ok, err := loadPersistedPeersState(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	if !ok || inv.Index > r.After.Index {
		return nil, errors.New("missing or ahead received peer inventory")
	}
	if err = validateBootstrapSeed(inv, ok, cfg.BootstrapSeed); err != nil {
		return nil, err
	}
	peers, err := r.selectedRoster(s)
	if err != nil {
		return nil, err
	}
	if inv.Index == r.After.Index && !slices.Equal(inv.Peers, peers) {
		return nil, errors.New("equal-index received peer inventory differs")
	}
	if err := checkReceivedPeerConflicts(inv.Peers, peers); err != nil {
		return nil, err
	}
	return peers, nil
}

func (r *receivedRecord) selectedRoster(s *raftpb.Snapshot) ([]Peer, error) {
	inventory := map[uint64]Peer{}
	for _, p := range r.Peers {
		inventory[p.NodeID] = p
	}
	peers, err := receivedRoster(inventory, s.GetMetadata().GetConfState(), Peer{NodeID: r.Node, ID: r.Member, Address: r.Address})
	if err != nil {
		return nil, err
	}
	if !slices.Equal(peers, r.Peers) {
		return nil, errors.New("received roster differs from selected ConfState")
	}
	return peers, nil
}

func checkReceivedPeerConflicts(previous, peers []Peer) error {
	for _, a := range previous {
		for _, b := range peers {
			if localMatchesPeer(a, b) && !sameReceivedPeerIdentity(a, b) {
				return errors.New("received peer identity conflict")
			}
		}
	}
	return nil
}

func (e *Engine) completeReceivedInstall(r *receivedRecord, s *raftpb.Snapshot) error {
	if e.currentConfigIndex() < r.Floor {
		return errors.New("received configuration index regressed")
	}
	if err := guardReceivedMarker(e.fsm, r.After.Index); err != nil {
		return err
	}
	if err := e.persistReceivedSnapshotAppliedIndex(s); err != nil {
		return err
	}
	if err := e.verifyReceivedMarker(r.After.Index); err != nil {
		return err
	}
	if err := e.validateReceivedState(); err != nil {
		return err
	}
	if err := r.retireSibling(e.dataDir, true); err != nil {
		return err
	}
	if !r.Replace {
		return r.retire(e.dataDir)
	}
	return r.retireReplacement(e.dataDir)
}

func (r *receivedRecord) retireReplacement(dir string) error {
	return r.finishReclaim(dir, r.publishReclaim(dir))
}

func (r *receivedRecord) finishReclaim(dir string, err error) error {
	if err != nil {
		if errors.Is(err, errRetainedReference) {
			slog.Warn("preserving received WAL", "sibling", r.Sibling, "reason", err.Error())
			return r.retire(dir)
		}
		return err
	}
	if err := r.retire(dir); err != nil {
		return err
	}
	return tryReceivedReclaim(dir, r.Sibling, false)
}

const receivedReclaimSuffix = ".reclaim"

// Capture the verified, displaced tree under the stable root lock. Directory
// timestamps change as children are unlinked, so bind only their identities.
type reclaimIdentity struct {
	Device         string
	Inode          uint64
	Size, Modified int64
}

func reclaimID(info os.FileInfo) (reclaimIdentity, error) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return reclaimIdentity{}, errRetainedReference
	}
	id := reclaimIdentity{Device: fmt.Sprint(st.Dev), Inode: st.Ino}
	if !info.IsDir() {
		id.Size, id.Modified = info.Size(), info.ModTime().UnixNano()
	}
	return id, nil
}

type receivedReclaim struct {
	Record     *receivedRecord
	Selected   reclaimIdentity
	Payload    reclaimIdentity
	Tree       map[string]reclaimIdentity
	CompactSHA []byte `json:",omitempty"`
}

var errRetainedReference = errors.New("ambiguous or referenced retained WAL")

// Walk only the wrapper, wal/ and ordinary native segments.
// Repair backups and extra names keep the whole tree intact. A file may be
// linked while recorded, but reclamation requires exclusive ownership.
func retainedInventory(path string) (map[string]reclaimIdentity, error) {
	return inspectRetainedTree(path, false)
}

func inspectRetainedTree(path string, compact bool) (map[string]reclaimIdentity, error) {
	root, err := openOwnedRaftDirectory(path)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	tree := make(map[string]reclaimIdentity)
	err = fs.WalkDir(root.FS(), ".", func(rel string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		info, err := entry.Info()
		if err != nil {
			return errors.WithStack(err)
		}
		if !validReclaimEntry(rel, info, compact) {
			return errRetainedReference
		}
		tree[rel], err = reclaimID(info)
		return err
	})
	return tree, errors.WithStack(err)
}

func validReclaimEntry(rel string, info os.FileInfo, compact bool) bool {
	if compact && rel == receivedPendingName {
		return info.Mode().IsRegular()
	}
	if rel == "." || rel == walDirName {
		return info.IsDir()
	}
	if filepath.Dir(rel) != walDirName || !info.Mode().IsRegular() {
		return false
	}
	if compact && isWALAllocatorFile(info.Name()) {
		return true
	}
	_, err := namespaceWALSequence(info.Name())
	return err == nil
}

// Bind the original directory and segment inodes before exchange. A copy of
// the predecessor with identical logical bytes is still a different tree.
// Native Close removes the live allocator file before the exchange.
func predecessorFileDigest(path string) ([sha256.Size]byte, error) {
	inv, err := inspectNamespaceWAL(path)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	files := make(map[string]reclaimIdentity, len(inv.segments)+1)
	files["."], err = reclaimID(inv.directory)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	for _, file := range inv.files {
		if filepath.Ext(file.name) != walFileExt {
			continue
		}
		files[file.name], err = reclaimID(file.info)
		if err != nil {
			return [sha256.Size]byte{}, err
		}
	}
	b, err := json.Marshal(files)
	return sha256.Sum256(b), errors.WithStack(err)
}

func (r *receivedRecord) publishReclaim(dir string) error {
	base := filepath.Join(dir, r.Sibling+".retained")
	tree, err := retainedInventory(base)
	if err != nil {
		return err
	}
	digest, err := predecessorFileDigest(filepath.Join(base, walDirName))
	if err != nil || r.PredecessorFiles == nil || digest != *r.PredecessorFiles {
		return errors.Join(errRetainedReference, err)
	}
	active, err := baselineLstat(filepath.Join(dir, walDirName))
	if err != nil {
		return errors.WithStack(err)
	}
	selected, err := reclaimID(active)
	if err != nil {
		return err
	}
	payload, err := r.reclaimPayloadID(dir)
	if err != nil {
		return err
	}
	proof := receivedReclaim{Record: r, Selected: selected, Payload: payload, Tree: tree}
	return proof.publish(dir)
}

// Publish the file identities while the original WAL is still a required
// pending witness. Only durable retirement permits removing that witness.
func (plan *pendingPredecessorReplay) retire(dir string, r *receivedRecord, payload *receivedPayload) error {
	return r.finishReclaim(dir, plan.publishReclaim(dir, r, payload))
}

func (plan *pendingPredecessorReplay) publishReclaim(dir string, r *receivedRecord, payload *receivedPayload) error {
	spare, err := r.ownedCompactWAL(dir)
	if err != nil {
		return err
	}
	if err := checkReceivedInventory(spare, plan.inventory); err != nil {
		return err
	}
	tree, err := inspectRetainedTree(filepath.Dir(spare), true)
	if err != nil {
		return err
	}
	active, err := baselineLstat(filepath.Join(dir, walDirName))
	if err != nil {
		return err
	}
	proof := receivedReclaim{Record: r, CompactSHA: plan.compactSHA, Tree: tree}
	proof.Selected, err = reclaimID(active)
	if err != nil {
		return err
	}
	if payload.file != nil {
		proof.Payload, err = reclaimFileID(payload.path)
		if err != nil {
			return err
		}
	}
	return proof.publish(dir)
}

func (proof *receivedReclaim) publish(dir string) error {
	body, err := json.Marshal(proof)
	if err != nil {
		return errors.WithStack(err)
	}
	sum := sha256.Sum256(body)
	data := slices.Concat(body, sum[:])
	path := filepath.Join(dir, proof.Record.Sibling+receivedReclaimSuffix)
	prior, err := openBaselineEntry(path, 0)
	switch {
	case err == nil:
		defer prior.Close()
		existing, err := io.ReadAll(io.LimitReader(prior, int64(len(data))+1))
		if err != nil {
			return errors.WithStack(err)
		}
		if !bytes.Equal(existing, data) {
			return errors.New("received WAL reclaim evidence changed")
		}
		return baselineSyncDirectory(dir)
	case !errors.Is(err, os.ErrNotExist):
		return err
	}
	return publishReceivedFile(dir, filepath.Base(path), ".received-reclaim-*", data)
}

// Receipts include one identity per segment in addition to the bounded
// pending record. Authenticate their full extent before allocating for JSON.
func readReclaimProof(path string) (*receivedReclaim, error) {
	f, err := openBaselineEntry(path, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, errors.WithStack(err)
	}
	size := info.Size() - sha256.Size
	if size <= 0 {
		return nil, errRetainedReference
	}
	var sum [sha256.Size]byte
	if _, err := f.ReadAt(sum[:], size); err != nil {
		return nil, errors.WithStack(err)
	}
	hash := sha256.New()
	if _, err := io.CopyN(hash, f, size); err != nil {
		return nil, errors.WithStack(err)
	}
	if !bytes.Equal(hash.Sum(nil), sum[:]) {
		return nil, errRetainedReference
	}
	body, err := io.ReadAll(io.NewSectionReader(f, 0, size))
	if err != nil {
		return nil, errors.WithStack(err)
	}
	var proof receivedReclaim
	if sha256.Sum256(body) != sum || json.Unmarshal(body, &proof) != nil {
		return nil, errRetainedReference
	}
	return &proof, nil
}

// Called only after pending absence is durable. Unknown retained directories
// have no receipt and are never visited.
func resumeReceivedReclaims(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return errors.WithStack(err)
	}
	for _, entry := range entries {
		sibling, ok := strings.CutSuffix(entry.Name(), receivedReclaimSuffix)
		if !ok || !strings.HasPrefix(sibling, "received-wal-") || !entry.Type().IsRegular() {
			continue
		}
		if err := tryReceivedReclaim(dir, sibling, true); err != nil {
			return err
		}
	}
	return nil
}

func tryReceivedReclaim(dir, sibling string, reopened bool) error {
	err := reclaimReceivedTree(dir, sibling, reopened)
	if errors.Is(err, errRetainedReference) {
		slog.Warn("preserving ambiguous received WAL reclamation", "sibling", sibling, "reason", err.Error())
		return nil
	}
	return err
}

func reclaimReceivedTree(dir, sibling string, reopened bool) error {
	path := filepath.Join(dir, sibling+receivedReclaimSuffix)
	proof, err := readReclaimProof(path)
	if err != nil {
		return err
	}
	if !proof.validFor(sibling) {
		return errRetainedReference
	}
	return proof.reclaim(dir, path, reopened)
}

func (p *receivedReclaim) validFor(sibling string) bool {
	r := p.Record
	if r == nil || r.validate() != nil || r.Sibling != sibling {
		return false
	}
	if p.CompactSHA != nil {
		return len(p.CompactSHA) == sha256.Size
	}
	return r.Replace
}

func (p *receivedReclaim) reclaim(dir, path string, reopened bool) error {
	if err := p.verifySelection(dir); err != nil {
		return err
	}
	if reopened {
		if err := p.verifyCompletedCut(dir); err != nil {
			return err
		}
	}
	base := filepath.Join(dir, p.Record.Sibling+".retained")
	if p.CompactSHA != nil {
		base = p.Record.rollbackStage(dir) + ".compact"
	}
	if err := p.removeRetained(base); err != nil {
		return err
	}
	if err := baselineSyncDirectory(dir); err != nil {
		return err
	}
	if err := unlinkReclaimEntry(path); err != nil {
		return errors.WithStack(err)
	}
	return baselineSyncDirectory(dir)
}

// Native Open can rewrite the active segment's zero padding. Verify the
// logical WAL cut on reopen and bind the immutable descriptor and payload.
func (p *receivedReclaim) verifyCompletedCut(dir string) error {
	r := p.Record
	want := r.After
	token := r.Token
	if p.CompactSHA != nil {
		want = r.Before
		token = p.Payload != (reclaimIdentity{})
	}
	if token {
		payload, err := reclaimFileID(fsmSnapPath(filepath.Join(dir, fsmSnapDirName), want.Index))
		if err != nil || payload != p.Payload {
			return errors.Join(errRetainedReference, err)
		}
	}
	w, err := inspectReceivedWAL(os.TempDir(), filepath.Join(dir, walDirName), r.After.Index, false)
	if err != nil {
		return errors.Join(errRetainedReference, err)
	}
	defer w.spool.close()
	cut, err := receivedDescriptorCut(dir, w.cut, nil)
	if err != nil || cut != want || !p.matchesHeader(&w.header) {
		return errors.Join(errRetainedReference, err)
	}
	return nil
}

func (p *receivedReclaim) matchesHeader(h *baselineWALImage) bool {
	r := p.Record
	if !bytes.Equal(h.metadata, r.Metadata) {
		return false
	}
	if p.CompactSHA == nil {
		return true
	}
	return bytes.Equal(h.entrySequence.Sum(nil), p.CompactSHA) && h.hardState.GetCommit() == r.BeforeCommit &&
		h.hardState.GetTerm() == r.BeforeTerm && h.hardState.GetVote() == r.BeforeVote
}

func (r *receivedRecord) reclaimPayloadID(dir string) (reclaimIdentity, error) {
	if !r.Token {
		return reclaimIdentity{}, nil
	}
	return reclaimFileID(fsmSnapPath(filepath.Join(dir, fsmSnapDirName), r.After.Index))
}

func reclaimFileID(path string) (reclaimIdentity, error) {
	info, err := baselineLstat(path)
	if err != nil || !info.Mode().IsRegular() {
		return reclaimIdentity{}, errors.Join(errRetainedReference, err)
	}
	return reclaimID(info)
}

func (p *receivedReclaim) verifySelection(dir string) error {
	active, err := baselineLstat(filepath.Join(dir, walDirName))
	if err != nil || !active.IsDir() {
		return errRetainedReference
	}
	selected, err := reclaimID(active)
	if err != nil || selected != p.Selected {
		return errRetainedReference
	}
	if _, err := baselineLstat(filepath.Join(dir, p.Record.Sibling)); !errors.Is(err, os.ErrNotExist) {
		return errRetainedReference
	}
	snaps, err := os.ReadDir(filepath.Join(dir, snapDirName))
	if err != nil {
		return errors.WithStack(err)
	}
	for _, s := range snaps {
		if strings.HasSuffix(s.Name(), pipelineSnapshotBackupSuffix) {
			return errRetainedReference
		}
	}
	return nil
}

func (p *receivedReclaim) removeRetained(base string) error {
	if _, err := baselineLstat(base); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	current, err := inspectRetainedTree(base, p.CompactSHA != nil)
	if errors.Is(err, ErrOfflineBaseline) {
		return errors.Join(errRetainedReference, err)
	}
	if err != nil {
		return err
	}
	// Verify and lock every remaining file before unlinking the first one.
	for name, id := range current {
		if expected, ok := p.Tree[name]; !ok || expected != id {
			return errRetainedReference
		}
		if name == "." || name == walDirName {
			continue
		}
		lock, err := lockRetainedFile(filepath.Join(base, name), id)
		if err != nil {
			return err
		}
		defer lock.Close()
	}
	return unlinkRetained(base, current)
}

func lockRetainedFile(path string, expected reclaimIdentity) (*fileutil.LockedFile, error) {
	lock, err := fileutil.TryLockFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, errors.Join(errRetainedReference, err)
	}
	info, err := lock.Stat()
	if err != nil {
		return nil, errors.Join(err, lock.Close())
	}
	id, err := reclaimID(info)
	if err != nil || expected != id || namespacePreallocationUnlinked(info) != nil {
		return nil, errors.Join(errRetainedReference, err, lock.Close())
	}
	return lock, nil
}

func unlinkRetained(base string, current map[string]reclaimIdentity) error {
	for name := range current {
		if name != "." && name != walDirName {
			if err := unlinkReclaimEntry(filepath.Join(base, name)); err != nil {
				return errors.WithStack(err)
			}
		}
	}
	if _, ok := current[walDirName]; ok {
		if err := removeSyncedDirectory(filepath.Join(base, walDirName)); err != nil {
			return err
		}
	}
	return removeSyncedDirectory(base)
}

func unlinkReclaimEntry(path string) error {
	root, name, err := baselineEntryParent(path)
	if err != nil {
		return err
	}
	defer root.Close()
	return errors.WithStack(root.Remove(name))
}

func removeSyncedDirectory(path string) error {
	if err := baselineSyncDirectory(path); err != nil {
		return err
	}
	return errors.WithStack(syscall.Rmdir(path))
}

func (e *Engine) verifyReceivedMarker(index uint64) error {
	_, wroteMarker := e.fsm.(raftengine.AppliedIndexWriter)
	if read := receivedMarkerRead(e.fsm); wroteMarker && read != nil {
		have, present, err := read()
		if err != nil {
			return errors.WithStack(err)
		}
		if !present || have != index {
			return errors.Errorf("durable received marker %d (present %t), expected %d", have, present, index)
		}
	}
	return nil
}
