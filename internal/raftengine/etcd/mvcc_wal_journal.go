package etcd

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"io"
	"math"
	"os"
	"path/filepath"
	"time"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/cockroachdb/errors"
	etcdstorage "go.etcd.io/etcd/server/v3/storage"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const (
	mvccWALCommitFile      = "mvcc-wal.commit"
	mvccWALPrepareFile     = "mvcc-wal.prepare"
	maxMVCCWALJournalBytes = 160 << 20
)

type mvccWALPreparation struct {
	Version  uint8 `json:",omitempty"`
	KeyID    string
	Binding  mvccWALRecoveryBinding
	Sequence uint64
	Previous [32]byte
	After    mvccWALRecoveryBoundary
	// Preserve the exact messages passed to WAL.Save even if the current
	// protobuf library upgrades or fills in default fields on decode.
	State    []byte
	Entries  [][]byte
	Snapshot []byte
	Tag      [32]byte
}

type mvccWALJournal struct {
	// experimentalV2 requests automatic conversion in laboratory fixtures.
	// allowV2 accepts only an explicitly converted journal at startup.
	experimentalV2  bool
	allowV2         bool
	verifyEverySave bool
	observeReadback func(float64)
	inspection      *walV2Scrubber
	dir             string
	certificate     mvccStartupCertificate
	current         mvccWALRecoveryReceipt
	log             []*raftpb.Entry
	committed       mvccWALCommittedHash
	pending         bool
	introduction    *mvccWALIntroduction
	received        *mvccSnapshotGeneration
}

func (j *mvccWALJournal) tagPreparation(p mvccWALPreparation) ([32]byte, error) {
	domain := "elastickv/mvcc/wal-prepare/v1\x00"
	switch p.Version {
	case 0:
	case mvccWALV2:
		domain = "elastickv/mvcc/wal-prepare/v2\x00"
	default:
		return [32]byte{}, errors.New("unsupported WAL preparation version")
	}
	p.Tag = [32]byte{}
	body, err := json.Marshal(p)
	if err != nil {
		return [32]byte{}, errors.WithStack(err)
	}
	mac := hmac.New(sha256.New, j.certificate.key[:])
	_, _ = mac.Write([]byte(domain))
	_, _ = mac.Write(body)
	return [32]byte(mac.Sum(nil)), nil
}

func (j *mvccWALJournal) authenticatePrepared(p mvccWALPreparation) error {
	tag, err := j.tagPreparation(p)
	if err != nil {
		return err
	}
	if p.Version != j.current.Version || !hmac.Equal(tag[:], p.Tag[:]) || p.KeyID != j.current.KeyID || p.Binding != j.current.Binding {
		return errors.New("WAL preparation authentication failed")
	}
	return j.checkPreparedSequence(p)
}

func (j *mvccWALJournal) checkPreparedSequence(p mvccWALPreparation) error {
	if p.Sequence == j.current.Sequence && p.Tag == j.current.PreparedTag {
		if p.Version == mvccWALV2 && j.current.Previous != p.Previous {
			return errors.New("stale preparation has a different predecessor")
		}
		return nil // The commit replacement was durable before preparation removal.
	}
	if j.current.Sequence == math.MaxUint64 || p.Sequence != j.current.Sequence+1 || p.Previous != j.current.Tag {
		return errors.New("WAL preparation does not extend the authenticated commit")
	}
	return nil
}

func (j *mvccWALJournal) prepare(ctx context.Context, state *raftpb.HardState, entries []*raftpb.Entry) (mvccWALPreparation, error) {
	p, err := j.nextPreparation()
	if err != nil {
		return p, err
	}
	if j.committed.digest == nil || j.committed.boundary != j.current.Boundary {
		return p, errors.New("missing SHA-256 continuation for the authenticated WAL boundary")
	}
	p.After, err = projectMVCCWALUpdate(ctx, j.committed, j.log, state, entries)
	if err != nil {
		return p, err
	}
	marshal := proto.MarshalOptions{Deterministic: true}
	if !raftHardStateEmpty(state) {
		p.State, err = marshal.Marshal(state)
		if err != nil {
			return p, errors.WithStack(err)
		}
	}
	p.Entries = make([][]byte, 0, len(entries))
	for _, entry := range entries {
		body, err := marshal.Marshal(entry)
		if err != nil {
			return p, errors.WithStack(err)
		}
		p.Entries = append(p.Entries, body)
	}
	p.Tag, err = j.tagPreparation(p)
	return p, err
}

func (j *mvccWALJournal) nextPreparation() (mvccWALPreparation, error) {
	if j.current.Sequence == math.MaxUint64 {
		return mvccWALPreparation{}, errors.New("WAL journal sequence exhausted")
	}
	return mvccWALPreparation{
		Version: j.current.Version, KeyID: j.current.KeyID, Binding: j.current.Binding,
		Sequence: j.current.Sequence + 1, Previous: j.current.Tag,
	}, nil
}

func projectMVCCWALUpdate(ctx context.Context, previous mvccWALCommittedHash, existing []*raftpb.Entry,
	state *raftpb.HardState, entries []*raftpb.Entry,
) (mvccWALRecoveryBoundary, error) {
	before := previous.boundary
	after := before.logical()
	tail, err := overlayUncommittedWALEntries(before.Commit, existing[before.Commit-before.SnapshotIndex:], entries)
	if err != nil {
		return after, err
	}
	if err := after.projectHardState(state); err != nil {
		return after, err
	}
	_, err = after.hashEntrySuffix(ctx, previous, tail)
	return after, err
}

func (after *mvccWALRecoveryBoundary) projectHardState(state *raftpb.HardState) error {
	if raftHardStateEmpty(state) {
		return nil
	}
	if state.GetTerm() < after.Term || state.GetCommit() < after.Commit ||
		(state.GetTerm() == after.Term && after.Vote != 0 && state.GetVote() != after.Vote) {
		return errors.New("WAL update regresses HardState")
	}
	digest, err := digestMVCCWALHardState(state)
	if err != nil {
		return err
	}
	after.Term, after.Vote, after.Commit = state.GetTerm(), state.GetVote(), state.GetCommit()
	after.HardStateDigest = digest
	return nil
}

func overlayUncommittedWALEntries(commit uint64, existing, updates []*raftpb.Entry) ([]*raftpb.Entry, error) {
	if len(updates) == 0 {
		return existing, nil
	}
	index := updates[0].GetIndex()
	if index <= commit || index-commit-1 > uint64(len(existing)) {
		return nil, errors.New("WAL append replaces the committed prefix or introduces a gap")
	}
	return append(append([]*raftpb.Entry(nil), existing[:index-commit-1]...), updates...), nil
}

func (b mvccWALRecoveryBoundary) logical() mvccWALRecoveryBoundary {
	b.FirstSegment, b.LastSegment = "", ""
	b.LastRecordEnd, b.Physical = 0, [32]byte{}
	return b
}

func raftHardStateEmpty(state *raftpb.HardState) bool {
	return state.GetTerm() == 0 && state.GetVote() == 0 && state.GetCommit() == 0
}

func (p mvccWALPreparation) decodeUpdate() (*raftpb.HardState, []*raftpb.Entry, error) {
	state := new(raftpb.HardState)
	if err := proto.Unmarshal(p.State, state); err != nil {
		return nil, nil, errors.WithStack(err)
	}
	entries := make([]*raftpb.Entry, 0, len(p.Entries))
	for _, raw := range p.Entries {
		entry := new(raftpb.Entry)
		if err := proto.Unmarshal(raw, entry); err != nil {
			return nil, nil, errors.WithStack(err)
		}
		entries = append(entries, entry)
	}
	return state, entries, nil
}

// save is called under the native storage lock on the serialized Ready path.
func (j *mvccWALJournal) save(state *raftpb.HardState, entries []*raftpb.Entry,
	write func(*raftpb.HardState, []*raftpb.Entry) error, sync func() error,
) error {
	if j.pending {
		return errors.New("WAL journal has an unresolved preparation")
	}
	if j.current.Version != 0 {
		return errors.New("legacy WAL save requires a legacy receipt")
	}
	if raftHardStateEmpty(state) && len(entries) == 0 {
		return nil
	}
	ctx := context.Background()
	p, err := j.prepare(ctx, state, entries)
	if err != nil {
		return err
	}
	return j.applyPreparation(ctx, p, func() error { return write(state, entries) }, sync)
}

func (j *mvccWALJournal) applyPreparation(ctx context.Context, p mvccWALPreparation, write, sync func() error) error {
	if j.pending {
		return errors.New("WAL journal has an unresolved preparation")
	}
	j.pending = true
	if err := writeMVCCWALJournalRecord(j.dir, mvccWALPrepareFile, p); err != nil {
		return err
	}
	if err := write(); err != nil {
		return errors.WithStack(err)
	}
	if err := sync(); err != nil {
		return errors.WithStack(err)
	}
	walDir := filepath.Join(j.dir, walDirName)
	if err := syncDir(walDir); err != nil {
		return err
	}
	started := time.Now()
	observed, retained, err := j.readSynchronizedPreparation(ctx, walDir, p)
	if j.observeReadback != nil {
		j.observeReadback(time.Since(started).Seconds())
	}
	if err != nil {
		return err
	}
	if err := j.confirm(p, observed, retained); err != nil {
		return err
	}
	j.pending = false
	return nil
}

func (j *mvccWALJournal) readSynchronizedPreparation(ctx context.Context, walDir string, p mvccWALPreparation) (mvccWALCommittedHash, []*raftpb.Entry, error) {
	if len(p.Snapshot) == 0 {
		return readMVCCWALSave(ctx, walDir, j.committed, j.log, p)
	}
	return j.readPreparedResult(ctx, walDir, p)
}

func (j *mvccWALJournal) readPreparedResult(ctx context.Context, walDir string, p mvccWALPreparation) (mvccWALCommittedHash, []*raftpb.Entry, error) {
	first := j.current.Boundary.FirstSegment
	if len(p.Snapshot) != 0 {
		var err error
		first, err = checkpointFirstSegment(walDir, first, p.After.SnapshotIndex)
		if err != nil {
			return mvccWALCommittedHash{}, nil, err
		}
	}
	return readJournalWAL(ctx, j.dir, walDir, first, j.current.Version)
}

func (j *mvccWALJournal) confirm(p mvccWALPreparation, committed mvccWALCommittedHash, entries []*raftpb.Entry) error {
	if err := j.publishReceipt(p, committed.boundary); err != nil {
		return err
	}
	j.log, j.committed = entries, committed
	return nil
}

// The owner holds the native storage lock through installation of the
// matching logical view. A cleanup error leaves the journal fenced.
func (j *mvccWALJournal) publishReceipt(p mvccWALPreparation, observed mvccWALRecoveryBoundary) error {
	if p.After != observed.logical() {
		return errors.New("synchronized WAL differs from the authenticated preparation")
	}
	next := j.current
	next.Sequence, next.PreparedTag, next.Boundary = p.Sequence, p.Tag, observed
	if next.Version == mvccWALV2 {
		next.Previous = j.current.Tag
	}
	var err error
	next.Tag, err = next.tag(j.certificate.key)
	if err != nil {
		return err
	}
	if err := j.inspection.writeRecord(j.dir, mvccWALCommitFile, next); err != nil {
		return err
	}
	if err := j.inspection.removePreparation(j.dir); err != nil {
		return err
	}
	if err := j.inspection.failure(); err != nil {
		return err
	}
	j.current = next
	return nil
}

func hasMVCCWALJournal(persist etcdstorage.Storage) bool {
	native, ok := nativeStorageFor(persist)
	return ok && native.mvccJournal != nil
}

type walV2ApplyEvidence struct {
	binding mvccWALRecoveryBinding
	term    uint64
}

func authorizeMVCCApply(persist etcdstorage.Storage, applied uint64, entries []*raftpb.Entry) error {
	_, err := authorizeMVCCApplyWithEvidence(persist, applied, entries)
	return err
}

func authorizeMVCCApplyWithEvidence(persist etcdstorage.Storage, applied uint64, entries []*raftpb.Entry) (walV2ApplyEvidence, error) {
	native, ok := nativeStorageFor(persist)
	if !ok || native.mvccJournal == nil || len(entries) == 0 {
		return walV2ApplyEvidence{}, nil
	}
	native.mu.Lock()
	defer native.mu.Unlock()
	j := native.mvccJournal
	if err := j.authorizeApplyBatch(applied, entries); err != nil {
		return walV2ApplyEvidence{}, err
	}
	if j.current.Version == mvccWALV2 {
		return walV2ApplyEvidence{binding: j.current.Binding, term: j.current.Boundary.Term}, nil
	}
	return walV2ApplyEvidence{}, nil
}

// authorizeApplyBatch compares the complete batch under the storage lock.
// A checkpoint may change the base, but cannot replace committed bytes.
func (j *mvccWALJournal) authorizeApplyBatch(applied uint64, entries []*raftpb.Entry) error {
	boundary := j.current.Boundary
	if j.pending || applied < boundary.SnapshotIndex || applied > boundary.Commit ||
		uint64(len(entries)) > boundary.Commit-applied {
		return errors.New("Raft apply is outside the authenticated WAL commit")
	}
	offset := applied - boundary.SnapshotIndex
	for i, requested := range entries {
		if !proto.Equal(requested, j.log[offset+uint64(i)]) {
			return errors.New("Raft apply differs from the next authenticated WAL entry")
		}
	}
	return j.inspection.failure()
}

func removeMVCCWALPreparation(dir string) error {
	return (*walV2Scrubber)(nil).removePreparation(dir)
}

func (w *walV2Scrubber) removePreparation(dir string) error {
	if err := w.mutateDirectory(func() error {
		err := atomicdir.Remove(filepath.Join(dir, mvccWALPrepareFile))
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return errors.WithStack(err)
	}); err != nil {
		return errors.WithStack(err)
	}
	return syncDir(dir)
}

func writeMVCCWALJournalRecord(dir, name string, record any) error {
	return (*walV2Scrubber)(nil).writeRecord(dir, name, record)
}

func (w *walV2Scrubber) writeRecord(dir, name string, record any) error {
	raw, err := json.Marshal(record)
	if err != nil {
		return errors.WithStack(err)
	}
	if len(raw) > maxMVCCWALJournalBytes {
		return errors.New("WAL recovery record exceeds size limit")
	}
	return replaceGuardedFile(filepath.Join(dir, name), func(dst io.Writer) error {
		_, err := dst.Write(raw)
		return errors.WithStack(err)
	}, w.mutateDirectory)
}

func readMVCCWALJournalRecord(dir, name string, record any) (err error) {
	path := filepath.Join(dir, name)
	info, err := atomicdir.Lstat(path)
	if err != nil {
		return errors.WithStack(err)
	}
	if !info.Mode().IsRegular() || info.Size() > maxMVCCWALJournalBytes {
		return errors.New("invalid WAL recovery record file")
	}
	file, err := atomicdir.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	raw, err := io.ReadAll(io.LimitReader(file, maxMVCCWALJournalBytes+1))
	if err != nil {
		return errors.WithStack(err)
	}
	if len(raw) > maxMVCCWALJournalBytes {
		return errors.New("WAL recovery record exceeds size limit")
	}
	if err := json.Unmarshal(raw, record); err != nil {
		return errors.WithStack(err)
	}
	canonical, err := json.Marshal(record)
	if err != nil {
		return errors.WithStack(err)
	}
	if !bytes.Equal(raw, canonical) {
		return errors.New("noncanonical WAL recovery record")
	}
	return nil
}
