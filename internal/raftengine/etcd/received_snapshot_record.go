package etcd

import (
	"bytes"
	"cmp"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const receivedPendingName = "received-snapshot.pending"
const receivedRecordLimit = 1 << 20

type receivedCut struct {
	Index, Term uint64
	Digest      [sha256.Size]byte
}

func cutOf(s *raftpb.Snapshot) (receivedCut, error) {
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(s)
	return receivedCut{snapshotIndex(s), s.GetMetadata().GetTerm(), sha256.Sum256(b)}, errors.WithStack(err)
}
func (c receivedCut) name() string { return fmt.Sprintf("%016x-%016x.snap", c.Term, c.Index) }

type receivedRecord struct {
	Version                              uint32
	Group, Node                          uint64
	Member, Address                      string
	Metadata                             []byte
	Before, After                        receivedCut
	BeforeCommit, BeforeTerm, BeforeVote uint64
	Term, Vote                           uint64
	Floor                                uint64
	PayloadSHA, BeforeEntriesSHA         [sha256.Size]byte
	Size                                 int64
	Token                                bool
	Peers                                []Peer
	Nonce, Descriptor, Sibling           string
	Replace                              bool
	// Optional so existing pending records retain their canonical encoding.
	PredecessorFiles *[sha256.Size]byte `json:",omitempty"`
}

func receivedNonce() (string, error) {
	var n [16]byte
	_, err := rand.Read(n[:])
	return hex.EncodeToString(n[:]), errors.WithStack(err)
}
func (r *receivedRecord) validate() error {
	if !r.validPaths() {
		return errors.New("invalid received operation paths")
	}
	if !r.validPayloadIdentity() || !r.validInstallBoundary() {
		return errors.New("invalid received installation boundary")
	}
	return validateReceivedRoster(r.Peers, Peer{NodeID: r.Node, ID: r.Member, Address: r.Address})
}

func (r *receivedRecord) validPaths() bool {
	n, err := hex.DecodeString(r.Nonce)
	return err == nil && len(n) == 16 && hex.EncodeToString(n) == r.Nonce &&
		r.Sibling == "received-wal-"+r.Nonce && r.Descriptor == r.After.name()
}

func (r *receivedRecord) validPayloadIdentity() bool {
	return r.Version == 1 && r.Node != 0 && r.Member != "" && r.Address != "" &&
		r.Size >= 0 && (r.Size != 0 || r.Token)
}

func (r *receivedRecord) validInstallBoundary() bool {
	return r.After.Term != 0 && r.Before.Index <= r.BeforeCommit && r.BeforeCommit < r.After.Index &&
		r.Floor <= r.BeforeCommit && r.Term >= r.After.Term && r.Term >= r.BeforeTerm
}

func validateReceivedRoster(peers []Peer, local Peer) error {
	ids := map[string]bool{}
	addresses := map[string]bool{}
	var previous uint64
	found := false
	for _, p := range peers {
		if err := validateReceivedPeer(p, previous, ids, addresses); err != nil {
			return err
		}
		if localMatchesPeer(local, p) {
			if !sameReceivedPeerIdentity(p, local) {
				return errors.New("received roster local identity mismatch")
			}
			found = true
		}
		previous = p.NodeID
		ids[p.ID] = true
		addresses[p.Address] = true
	}
	if !found {
		return errors.New("received roster omits local identity")
	}
	return nil
}

func validateReceivedPeer(p Peer, previous uint64, ids, addresses map[string]bool) error {
	if p.NodeID <= previous || strings.TrimSpace(p.ID) == "" || strings.TrimSpace(p.Address) == "" || ids[p.ID] || addresses[p.Address] {
		return errors.New("incomplete or duplicate received roster")
	}
	if p.Suffrage != SuffrageVoter && p.Suffrage != SuffrageLearner {
		return errors.New("invalid received peer suffrage")
	}
	return nil
}

func sameReceivedPeerIdentity(a, b Peer) bool {
	return a.NodeID == b.NodeID && a.ID == b.ID && a.Address == b.Address
}

func validateReceivedInstallConfiguration(state *raftpb.ConfState) error {
	if len(state.GetVoters()) == 0 || len(state.GetVotersOutgoing()) != 0 || len(state.GetLearnersNext()) != 0 || state.GetAutoLeave() {
		return errors.New("unsupported received configuration")
	}
	return nil
}

func receivedRoster(inventory map[uint64]Peer, state *raftpb.ConfState, local Peer) ([]Peer, error) {
	if err := validateReceivedInstallConfiguration(state); err != nil {
		return nil, err
	}
	peers, err := peerListForConfState(inventory, confStateValue(state))
	if err != nil {
		return nil, err
	}
	if err := checkReceivedInventoryIDs(inventory, state); err != nil {
		return nil, err
	}
	slices.SortFunc(peers, func(a, b Peer) int { return cmp.Compare(a.NodeID, b.NodeID) })
	if err = validateReceivedRoster(peers, local); err != nil {
		return nil, err
	}
	return peers, nil
}

func checkReceivedInventoryIDs(inventory map[uint64]Peer, state *raftpb.ConfState) error {
	for _, ids := range [][]uint64{state.GetVoters(), state.GetLearners()} {
		for _, id := range ids {
			if id == 0 || inventory[id].NodeID != id {
				return errors.New("received configuration ID differs from peer inventory")
			}
		}
	}
	return nil
}

func (r *receivedRecord) encode() ([]byte, error) {
	if err := r.validate(); err != nil {
		return nil, err
	}
	body, err := json.Marshal(r)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if len(body)+sha256.Size > receivedRecordLimit {
		return nil, errors.New("received record exceeds limit")
	}
	digest := sha256.Sum256(body)
	return append(body, digest[:]...), nil
}
func readReceivedRecord(dir string) (*receivedRecord, error) {
	current, err := pendingReceivedRecord(dir)
	if err == nil && current == nil {
		// Startup holds the stable root lock and has synced the namespace.
		err = resumeReceivedReclaims(dir)
	}
	return current, err
}

func pendingReceivedRecord(dir string) (*receivedRecord, error) {
	root, err := openOwnedRaftDirectory(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer root.Close()
	info, err := root.Lstat(receivedPendingName)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if !info.Mode().IsRegular() || info.Size() > receivedRecordLimit {
		return nil, errors.New("irregular received record")
	}
	f, err := openVerifiedBaselineEntry(root, receivedPendingName, os.O_RDONLY, info)
	if err != nil {
		return nil, err
	}
	data, err := io.ReadAll(io.LimitReader(f, receivedRecordLimit+1))
	if err = errors.Join(err, f.Close()); err != nil {
		return nil, err
	}
	if len(data) > receivedRecordLimit {
		return nil, errors.New("irregular received record")
	}
	return decodeReceivedRecord(data)
}

func decodeReceivedRecord(data []byte) (*receivedRecord, error) {
	if len(data) <= sha256.Size {
		return nil, errors.New("short received record")
	}
	body := data[:len(data)-sha256.Size]
	h := sha256.Sum256(body)
	if !bytes.Equal(h[:], data[len(body):]) {
		return nil, errors.New("received record checksum mismatch")
	}
	var r receivedRecord
	if err := json.Unmarshal(body, &r); err != nil {
		return nil, errors.WithStack(err)
	}
	canonical, err := r.encode()
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(data, canonical) {
		return nil, errors.New("noncanonical received record")
	}
	return &r, nil
}
func pathAbsent(path string) (bool, error) {
	_, err := baselineLstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return true, nil
	}
	return false, errors.WithStack(err)
}

// An abandoned descriptor can become eligible when the commit later crosses S.
// A normalization backup can recreate such a name even after quarantine.
func (r *receivedRecord) checkDescriptorNames(dir, allowedBackup string) error {
	entries, err := os.ReadDir(filepath.Join(dir, snapDirName))
	if err != nil {
		return errors.WithStack(err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if filepath.Ext(name) == pipelineSnapshotBackupSuffix && name != allowedBackup {
			return errors.Errorf("unexpected snapshot normalization backup %q", name)
		}
		if filepath.Ext(name) != snapFileExt || name == r.Descriptor {
			continue
		}
		if !entry.Type().IsRegular() {
			return errors.Errorf("irregular retained snapshot %q", name)
		}
		index, err := retainedSnapshotIndex(filepath.Join(dir, snapDirName), name)
		if err != nil {
			return err
		}
		if index == r.After.Index {
			return errors.Wrapf(os.ErrExist, "conflicting received descriptor %q", name)
		}
	}
	return nil
}

func (r *receivedRecord) publish(dir string) error {
	if err := r.checkDescriptorNames(dir, ""); err != nil {
		return err
	}
	if r.Replace && r.PredecessorFiles == nil {
		digest, err := predecessorFileDigest(filepath.Join(dir, walDirName))
		if err != nil {
			return err
		}
		r.PredecessorFiles = &digest
	}
	data, err := r.encode()
	if err != nil {
		return err
	}
	sibling := filepath.Join(dir, r.Sibling)
	stage := r.rollbackStage(dir)
	if err := requireReceivedPathsAbsent(filepath.Join(dir, receivedPendingName), filepath.Join(dir, snapDirName, r.Descriptor),
		sibling, sibling+".retained", sibling+receivedReclaimSuffix, sibling+".descriptor", sibling+".payload", stage, stage+".tmp", stage+".building"); err != nil {
		return err
	}
	if err := baselineSyncDirectory(filepath.Join(dir, snapDirName)); err != nil {
		return err
	}
	if err := baselineSyncDirectory(dir); err != nil {
		return err
	}
	return publishReceivedFile(dir, receivedPendingName, ".received-pending-*", data)
}

func publishReceivedFile(dir, name, tempPattern string, data []byte) error {
	f, err := os.CreateTemp(dir, tempPattern)
	if err != nil {
		return errors.WithStack(err)
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err = renameDirNoReplace(f.Name(), filepath.Join(dir, name)); err != nil {
		return err
	}
	return baselineSyncDirectory(dir)
}

func requireReceivedPathsAbsent(paths ...string) error {
	for _, path := range paths {
		absent, err := pathAbsent(path)
		if err != nil {
			return err
		}
		if !absent {
			return errors.Wrap(os.ErrExist, path)
		}
	}
	return nil
}

func (r *receivedRecord) retire(dir string) error {
	return r.retireWith(dir, os.Remove, baselineSyncDirectory)
}

func (r *receivedRecord) retireWith(dir string, unlink, syncParent func(string) error) error {
	current, err := pendingReceivedRecord(dir)
	if err != nil {
		return err
	}
	if current == nil {
		return errors.New("received record disappeared before completion")
	}
	a, err := r.encode()
	if err != nil {
		return err
	}
	b, err := current.encode()
	if err != nil {
		return err
	}
	if !slices.Equal(a, b) {
		return errors.New("received record changed before completion")
	}
	if err := unlink(filepath.Join(dir, receivedPendingName)); err != nil {
		return errors.WithStack(err)
	}
	return syncParent(dir)
}
