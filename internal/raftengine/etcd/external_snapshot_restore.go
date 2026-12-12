package etcd

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/cockroachdb/errors"
	etcdraft "go.etcd.io/raft/v3"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

var (
	ErrExternalSnapshotRestoreInvalid = errors.New("etcd external snapshot restore: invalid options")
	ErrExternalSnapshotRestoreExists  = errors.New("etcd external snapshot restore: destination already exists")
	ErrExternalSnapshotRestoreSHA256  = errors.New("etcd external snapshot restore: payload SHA-256 mismatch")
)

type ExternalSnapshotRestoreOptions struct {
	Context                      context.Context
	InputFSMPath                 string
	DataDir                      string
	Index                        uint64
	Term                         uint64
	Peers                        []Peer
	SnapshotCeilingMs            uint64
	ExpectedPayloadSHA256        string
	ApprovedCatalogPayloadSHA256 string
}

type ExternalSnapshotRestoreResult struct {
	DataDir       string
	FSMPath       string
	SnapPath      string
	CRC32C        uint32
	PayloadBytes  int64
	PayloadSHA256 string
	Peers         int
}

// PhysicalSnapshotRestoreOptions describes a complete FSM payload previously
// emitted by the Raft state machine. Unlike ExternalSnapshotRestoreOptions, the
// input already contains the KV snapshot header and must not be wrapped again.
type PhysicalSnapshotRestoreOptions struct {
	Context                      context.Context
	InputFSMPath                 string
	DataDir                      string
	Index                        uint64
	Term                         uint64
	Peers                        []Peer
	ExpectedPayloadSHA256        string
	ApprovedCatalogPayloadSHA256 string
}

// PrepareExternalSnapshotRestore seeds a fresh etcd-raft data directory from
// an externally produced EKVPBBL1 FSM payload. The input file is the raw payload
// emitted by elastickv-snapshot-encode; this helper writes the runtime
// fsm-snap/<index>.fsm form by appending the CRC32C footer and persists the
// matching EKVT token snapshot under snap/.
func PrepareExternalSnapshotRestore(opts ExternalSnapshotRestoreOptions) (*ExternalSnapshotRestoreResult, error) {
	normalized, err := normalizeExternalSnapshotRestoreOptions(opts)
	if err != nil {
		return nil, err
	}
	return prepareExternalSnapshotRestore(normalized, writeExternalFSMSnapshotFile)
}

// PreparePhysicalSnapshotRestore seeds a fresh etcd-raft data directory from
// a complete, opaque FSM payload. Store format dispatch remains in
// StateMachine.Restore, so legacy, SST-ingest, and future receiver-compatible
// payloads all use the same path without this package parsing their internals.
func PreparePhysicalSnapshotRestore(opts PhysicalSnapshotRestoreOptions) (*ExternalSnapshotRestoreResult, error) {
	externalOpts := ExternalSnapshotRestoreOptions{
		Context:                      opts.Context,
		InputFSMPath:                 opts.InputFSMPath,
		DataDir:                      opts.DataDir,
		Index:                        opts.Index,
		Term:                         opts.Term,
		Peers:                        opts.Peers,
		ExpectedPayloadSHA256:        opts.ExpectedPayloadSHA256,
		ApprovedCatalogPayloadSHA256: opts.ApprovedCatalogPayloadSHA256,
	}
	normalized, err := normalizeExternalSnapshotRestoreOptions(externalOpts)
	if err != nil {
		return nil, err
	}
	return prepareExternalSnapshotRestore(normalized, writePhysicalFSMSnapshotFile)
}

type externalSnapshotFileWriter func(
	ctx context.Context,
	inputPath string,
	fsmSnapDir string,
	index uint64,
	ceilingMs uint64,
) (uint32, int64, string, error)

func prepareExternalSnapshotRestore(
	opts ExternalSnapshotRestoreOptions,
	writeSnapshot externalSnapshotFileWriter,
) (*ExternalSnapshotRestoreResult, error) {
	ctx := externalSnapshotRestoreContext(opts.Context)
	if err := ctx.Err(); err != nil {
		return nil, errors.WithStack(err)
	}
	dirs, err := prepareExternalSnapshotRestoreDest(opts.DataDir)
	if err != nil {
		return nil, err
	}
	defer dirs.close()

	tempDir := filepath.Join(dirs.parent.Name(), dirs.stage)
	destDataDir := filepath.Join(dirs.parent.Name(), dirs.destination)
	fsmSnapDir := filepath.Join(tempDir, fsmSnapDirName)
	crc, payloadBytes, payloadSHA, err := writeSnapshot(ctx, opts.InputFSMPath, fsmSnapDir, opts.Index, opts.SnapshotCeilingMs)
	if err != nil {
		return nil, err
	}
	if err := validateExternalSnapshotPayloadDigests(opts, payloadSHA); err != nil {
		return nil, err
	}
	token := encodeSnapshotToken(opts.Index, crc)
	if err := ctx.Err(); err != nil {
		return nil, errors.WithStack(err)
	}
	if err := seedExternalSnapshotRestoreWithOrigin(ctx, tempDir, opts, token, crc); err != nil {
		return nil, err
	}
	if err := finalizeExternalSnapshotRestoreDir(ctx, dirs); err != nil {
		return nil, err
	}

	return &ExternalSnapshotRestoreResult{
		DataDir:       destDataDir,
		FSMPath:       fsmSnapPath(filepath.Join(destDataDir, fsmSnapDirName), opts.Index),
		SnapPath:      snapPath(filepath.Join(destDataDir, snapDirName), opts.Term, opts.Index),
		CRC32C:        crc,
		PayloadBytes:  payloadBytes,
		PayloadSHA256: payloadSHA,
		Peers:         len(opts.Peers),
	}, nil
}

func validateExternalSnapshotPayloadDigests(opts ExternalSnapshotRestoreOptions, payloadSHA string) error {
	if opts.ExpectedPayloadSHA256 != "" && !strings.EqualFold(payloadSHA, opts.ExpectedPayloadSHA256) {
		return errors.Wrapf(ErrExternalSnapshotRestoreSHA256,
			"copied payload has %s, expected %s", payloadSHA, opts.ExpectedPayloadSHA256)
	}
	if opts.ApprovedCatalogPayloadSHA256 != "" && !strings.EqualFold(payloadSHA, opts.ApprovedCatalogPayloadSHA256) {
		return errors.Wrapf(ErrExternalSnapshotRestoreSHA256,
			"catalog plaintext approval has %s, payload has %s", opts.ApprovedCatalogPayloadSHA256, payloadSHA)
	}
	return nil
}

func seedExternalSnapshotRestoreWithOrigin(ctx context.Context, tempDir string, opts ExternalSnapshotRestoreOptions, token []byte, crc uint32) error {
	if err := writeExternalRestoreOrigin(tempDir, opts, crc); err != nil {
		return err
	}
	return seedExternalSnapshotRestoreDir(ctx, tempDir, opts, token)
}

func finalizeExternalSnapshotRestoreDir(ctx context.Context, dirs *externalRestoreDirectory) error {
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	if err := dirs.publish(); err != nil {
		if errors.Is(err, errMigrationDestinationExists) {
			return errors.Wrapf(ErrExternalSnapshotRestoreExists, "destination exists: %s", filepath.Join(dirs.parent.Name(), dirs.destination))
		}
		return err
	}
	return nil
}

func externalSnapshotRestoreContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

func validateExternalSnapshotRestoreOptions(opts ExternalSnapshotRestoreOptions) error {
	switch {
	case opts.InputFSMPath == "":
		return errors.Wrap(ErrExternalSnapshotRestoreInvalid, "input FSM path is required")
	case opts.DataDir == "":
		return errors.Wrap(ErrExternalSnapshotRestoreInvalid, "data dir is required")
	case opts.Index == 0:
		return errors.Wrap(ErrExternalSnapshotRestoreInvalid, "snapshot index must be > 0")
	case opts.Term == 0:
		return errors.Wrap(ErrExternalSnapshotRestoreInvalid, "snapshot term must be > 0")
	case len(opts.Peers) == 0:
		return errors.Wrap(ErrExternalSnapshotRestoreInvalid, "at least one peer is required")
	}
	return validateExternalSnapshotRestorePeers(opts.Peers)
}

func validateExternalSnapshotRestorePeers(peers []Peer) error {
	seenNodeIDs := make(map[uint64]struct{}, len(peers))
	seenIDs := make(map[string]struct{}, len(peers))
	voters := 0
	for i, peer := range peers {
		if peer.NodeID == 0 {
			return errors.Wrapf(ErrExternalSnapshotRestoreInvalid, "peer[%d] has zero node id", i)
		}
		if strings.TrimSpace(peer.Address) == "" {
			return errors.Wrapf(ErrExternalSnapshotRestoreInvalid, "peer[%d] has empty address", i)
		}
		if peer.Suffrage != "" && peer.Suffrage != SuffrageVoter && peer.Suffrage != SuffrageLearner {
			return errors.Wrapf(ErrExternalSnapshotRestoreInvalid, "peer[%d] has invalid suffrage %q", i, peer.Suffrage)
		}
		if err := validateExternalSnapshotRestorePeerIdentity(i, peer, seenNodeIDs, seenIDs); err != nil {
			return err
		}
		if peer.Suffrage != SuffrageLearner {
			voters++
		}
	}
	if voters == 0 {
		return errors.Wrap(ErrExternalSnapshotRestoreInvalid, "at least one voter is required")
	}
	return nil
}

func validateExternalSnapshotRestorePeerIdentity(
	index int,
	peer Peer,
	seenNodeIDs map[uint64]struct{},
	seenIDs map[string]struct{},
) error {
	if _, ok := seenNodeIDs[peer.NodeID]; ok {
		return errors.Wrapf(ErrExternalSnapshotRestoreInvalid, "peer[%d] has duplicate node id %d", index, peer.NodeID)
	}
	normalizedPeer, err := normalizePersistedPeer(peer)
	if err != nil {
		return errors.Wrap(ErrExternalSnapshotRestoreInvalid, err.Error())
	}
	if _, ok := seenIDs[normalizedPeer.ID]; ok {
		return errors.Wrapf(ErrExternalSnapshotRestoreInvalid, "peer[%d] has duplicate peer id %q", index, normalizedPeer.ID)
	}
	seenNodeIDs[peer.NodeID] = struct{}{}
	seenIDs[normalizedPeer.ID] = struct{}{}
	return nil
}

func normalizeExternalSnapshotRestoreOptions(opts ExternalSnapshotRestoreOptions) (ExternalSnapshotRestoreOptions, error) {
	if err := validateExternalSnapshotRestoreOptions(opts); err != nil {
		return ExternalSnapshotRestoreOptions{}, err
	}
	peers, err := normalizePersistedPeers(opts.Peers)
	if err != nil {
		return ExternalSnapshotRestoreOptions{}, errors.Wrap(ErrExternalSnapshotRestoreInvalid, err.Error())
	}
	opts.Peers = peers
	return opts, nil
}

type externalRestoreDirectory struct {
	parent             *os.Root
	stage, destination string
	staged             *os.Root
}

func (d *externalRestoreDirectory) close() {
	d.removeStage(d.stage)
	_ = d.staged.Close()
	_ = d.parent.Close()
}

func prepareExternalSnapshotRestoreDest(destDataDir string) (*externalRestoreDirectory, error) {
	destDataDir = filepath.Clean(destDataDir)
	parent, err := openOwnedRaftDirectory(filepath.Dir(destDataDir))
	if err != nil {
		return nil, err
	}
	dirs, err := createExternalRestoreStage(parent, filepath.Base(destDataDir))
	if err != nil {
		return nil, errors.Join(err, parent.Close())
	}
	return dirs, nil
}

func createExternalRestoreStage(parent *os.Root, name string) (*externalRestoreDirectory, error) {
	destDataDir := filepath.Join(parent.Name(), name)
	if _, err := parent.Lstat(name); err == nil {
		return nil, errors.Wrapf(ErrExternalSnapshotRestoreExists, "destination exists: %s", destDataDir)
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, errors.WithStack(err)
	}
	stage := name + ".restore-prep"
	if err := parent.Mkdir(stage, defaultDirPerm); err != nil {
		if errors.Is(err, os.ErrExist) {
			return nil, errors.Wrapf(ErrExternalSnapshotRestoreExists, "temporary destination exists: %s", filepath.Join(parent.Name(), stage))
		}
		return nil, errors.WithStack(err)
	}
	staged, err := openOwnedRaftChild(parent, stage)
	if err != nil {
		return nil, err
	}
	return &externalRestoreDirectory{parent: parent, stage: stage, destination: name, staged: staged}, nil
}

func writeExternalFSMSnapshotFile(
	ctx context.Context,
	inputPath string,
	fsmSnapDir string,
	index uint64,
	ceilingMs uint64,
) (uint32, int64, string, error) {
	header := encodeExternalRestoreSnapshotHeader(ceilingMs)
	return writePreparedFSMSnapshotFile(ctx, inputPath, fsmSnapDir, index, header[:])
}

func writePhysicalFSMSnapshotFile(
	ctx context.Context,
	inputPath string,
	fsmSnapDir string,
	index uint64,
	_ uint64,
) (uint32, int64, string, error) {
	return writePreparedFSMSnapshotFile(ctx, inputPath, fsmSnapDir, index, nil)
}

func writePreparedFSMSnapshotFile(
	ctx context.Context,
	inputPath string,
	fsmSnapDir string,
	index uint64,
	prefix []byte,
) (uint32, int64, string, error) {
	if err := ctx.Err(); err != nil {
		return 0, 0, "", errors.WithStack(err)
	}
	if err := os.MkdirAll(fsmSnapDir, defaultDirPerm); err != nil {
		return 0, 0, "", errors.WithStack(err)
	}
	in, err := openRegularExternalFSMInput(inputPath)
	if err != nil {
		return 0, 0, "", err
	}
	defer func() { _ = in.Close() }()

	tmpFile, err := os.CreateTemp(fsmSnapDir, "*.fsm.tmp")
	if err != nil {
		return 0, 0, "", errors.WithStack(err)
	}
	tmpPath := tmpFile.Name()
	finalPath := fsmSnapPath(fsmSnapDir, index)
	closed := false
	defer func() {
		if !closed {
			_ = tmpFile.Close()
		}
		_ = os.Remove(tmpPath)
	}()

	crc, bytesWritten, payloadSHA, err := copySnapshotPayloadWithPrefixAndFooter(ctx, in, tmpFile, prefix)
	if err != nil {
		return 0, 0, "", err
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, "", errors.WithStack(err)
	}
	if err := closeAndInstallPreparedFSMSnapshot(ctx, tmpFile, finalPath, fsmSnapDir); err != nil {
		return 0, 0, "", err
	}
	closed = true
	return crc, bytesWritten, payloadSHA, nil
}

func closeAndInstallPreparedFSMSnapshot(ctx context.Context, file *os.File, finalPath string, fsmSnapDir string) error {
	if err := file.Close(); err != nil {
		return errors.WithStack(err)
	}
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	if err := os.Rename(file.Name(), finalPath); err != nil {
		return errors.WithStack(err)
	}
	if err := syncDir(fsmSnapDir); err != nil {
		return errors.WithStack(err)
	}
	return nil
}

func openRegularExternalFSMInput(inputPath string) (*os.File, error) {
	in, err := openExternalSnapshotInput(inputPath)
	if err != nil {
		if isExternalSnapshotInputSymlink(err) {
			return nil, errors.Wrapf(ErrExternalSnapshotRestoreInvalid, "%s is a symlink", inputPath)
		}
		return nil, errors.WithStack(err)
	}
	if err := requireRegularFile(in, inputPath); err != nil {
		_ = in.Close()
		return nil, err
	}
	return in, nil
}

func requireRegularFile(f *os.File, path string) error {
	info, err := f.Stat()
	if err != nil {
		return errors.WithStack(err)
	}
	if !info.Mode().IsRegular() {
		return errors.Wrapf(ErrExternalSnapshotRestoreInvalid, "%s is not a regular file", path)
	}
	return nil
}

func copySnapshotPayloadWithPrefixAndFooter(ctx context.Context, in io.Reader, out *os.File, prefix []byte) (uint32, int64, string, error) {
	bw := bufio.NewWriterSize(out, fsmWriteBufSize)
	crcHash := crc32.New(crc32cTable)
	payloadHash := sha256.New()
	if len(prefix) != 0 {
		if err := ctx.Err(); err != nil {
			return 0, 0, "", errors.WithStack(err)
		}
		if _, err := bw.Write(prefix); err != nil {
			return 0, 0, "", errors.WithStack(err)
		}
		if _, err := crcHash.Write(prefix); err != nil {
			return 0, 0, "", errors.WithStack(err)
		}
	}
	n, err := io.Copy(io.MultiWriter(bw, crcHash, payloadHash), externalSnapshotRestoreContextReader{
		ctx:    ctx,
		reader: in,
	})
	if err != nil {
		return 0, n, "", errors.WithStack(err)
	}
	if err := ctx.Err(); err != nil {
		return 0, n, "", errors.WithStack(err)
	}
	crc := crcHash.Sum32()
	if err := binary.Write(bw, binary.BigEndian, crc); err != nil {
		return 0, n, "", errors.WithStack(err)
	}
	if err := bw.Flush(); err != nil {
		return 0, n, "", errors.WithStack(err)
	}
	if err := out.Sync(); err != nil {
		return 0, n, "", errors.WithStack(err)
	}
	return crc, n, hex.EncodeToString(payloadHash.Sum(nil)), nil
}

type externalSnapshotRestoreContextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r externalSnapshotRestoreContextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, errors.WithStack(err)
	}
	n, err := r.reader.Read(p)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return n, err //nolint:wrapcheck // io.Reader must return io.EOF unwrapped so io.Copy treats it as normal completion.
		}
		return n, errors.WithStack(err)
	}
	return n, nil
}

func encodeExternalRestoreSnapshotHeader(ceilingMs uint64) [externalRestoreSnapshotHeaderLen]byte {
	var header [externalRestoreSnapshotHeaderLen]byte
	copy(header[:externalRestoreSnapshotMagicLen], externalRestoreSnapshotMagic[:])
	binary.BigEndian.PutUint64(header[externalRestoreSnapshotMagicLen:], ceilingMs)
	return header
}

var externalRestoreSnapshotMagic = [externalRestoreSnapshotMagicLen]byte{'E', 'K', 'V', 'T', 'H', 'L', 'C', '1'}

const (
	externalRestoreSnapshotMagicLen  = 8
	externalRestoreSnapshotHeaderLen = 16
)

func seedExternalSnapshotRestoreDir(ctx context.Context, tempDir string, opts ExternalSnapshotRestoreOptions, token []byte) error {
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	confState := confStateForSnapshotRestorePeers(opts.Peers)
	state := persistedState{
		HardState: raftpb.HardState{
			Term:   proto.Uint64(opts.Term),
			Commit: proto.Uint64(opts.Index),
		},
		Snapshot: raftpb.Snapshot{
			Data: token,
			Metadata: &raftpb.SnapshotMetadata{
				ConfState: &confState,
				Index:     proto.Uint64(opts.Index),
				Term:      proto.Uint64(opts.Term),
			},
		},
	}
	if etcdraft.IsEmptySnap(&state.Snapshot) {
		return errors.Wrap(ErrExternalSnapshotRestoreInvalid, "empty snapshot metadata")
	}
	disk, err := persistBootState(zap.NewNop(),
		filepath.Join(tempDir, walDirName),
		filepath.Join(tempDir, snapDirName),
		filepath.Join(tempDir, fsmSnapDirName),
		nil,
		state)
	if err != nil {
		return err
	}
	if err := closePersist(disk.Persist); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	return savePersistedPeers(tempDir, opts.Index, opts.Peers)
}

func confStateForSnapshotRestorePeers(peers []Peer) raftpb.ConfState {
	voters, learnerSet := splitPeersBySuffrage(peers)
	learners := make([]uint64, 0, len(learnerSet))
	for nodeID := range learnerSet {
		learners = append(learners, nodeID)
	}
	slices.Sort(learners)
	return raftpb.ConfState{Voters: voters, Learners: learners}
}

func snapPath(snapDir string, term, index uint64) string {
	return filepath.Join(snapDir, formatSnapName(term, index))
}

func formatSnapName(term, index uint64) string {
	return fmt.Sprintf("%016x-%016x%s", term, index, snapFileExt)
}

// errMigrationDestinationExists reports that a restore's destination data
// directory already exists; the restore never replaces one.
var errMigrationDestinationExists = errors.New("etcd migration: destination already exists")

// publish installs the staged directory and syncs its parent before returning.
func (d *externalRestoreDirectory) publish() error {
	if err := (checkpointDirectory{d.parent}).verify(); err != nil {
		return err
	}
	if err := d.verifyStage(d.stage); err != nil {
		return err
	}
	if err := renameOwnedEntryNoReplace(d.parent, d.stage, d.destination); err != nil {
		if isRenameNoReplaceExists(err) {
			return errors.Wrap(errMigrationDestinationExists, d.destination)
		}
		return errors.WithStack(err)
	}
	if err := errors.Join(syncRaftDirectoryRoot(d.parent), (checkpointDirectory{d.parent}).verify(), d.verifyStage(d.destination)); err != nil {
		d.removeStage(d.destination)
		return err
	}
	return nil
}

func (d *externalRestoreDirectory) verifyStage(name string) error {
	info, err := d.parent.Lstat(name)
	if err != nil {
		return errors.WithStack(err)
	}
	owned, err := d.staged.Stat(".")
	if err != nil {
		return errors.WithStack(err)
	}
	if !info.IsDir() || !os.SameFile(info, owned) {
		return errors.Wrap(ErrExternalSnapshotRestoreInvalid, "staging directory changed")
	}
	return nil
}

func (d *externalRestoreDirectory) removeStage(name string) {
	if d.verifyStage(name) == nil {
		_ = d.parent.RemoveAll(name)
	}
}
