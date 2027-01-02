package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// A protected retirement authenticates one version against a replicated
// certificate. The legacy physical scanner cannot recognize this payload.
const protectedRedisFenceTombstonePrefix = "\x00elastickv:redis-occ-protected-retired:v1:"

func protectedRedisFenceTombstone(certificate [sha256.Size]byte) []byte {
	return append([]byte(protectedRedisFenceTombstonePrefix), certificate[:]...)
}

// stageProtectedRedisFenceDelete stages only the certified physical point.
// The caller holds the maintenance and apply locks and checks ownership,
// retention, backup pins and the replicated certificate in that same view.
func (s *pebbleStore) stageProtectedRedisFenceDelete(batch *pebble.Batch,
	version RedisFenceRetirement, certificate [sha256.Size]byte,
) (bool, error) {
	if certificate == ([sha256.Size]byte{}) || !IsRedisFenceKey(version.Key) || version.CommitTS == 0 {
		return false, errors.WithStack(ErrInvalidRedisFenceGCBatch)
	}
	key, err := s.keys.encodeVersion(version.Key, version.CommitTS)
	if err != nil {
		return false, errors.WithStack(err)
	}
	raw, closer, err := s.db.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, errors.WithStack(err)
	}
	observed, err := protectedRedisFenceCertificate(raw)
	matches := observed == certificate
	if err = errors.Join(err, closer.Close()); err != nil {
		return false, errors.WithStack(err)
	}
	if !matches {
		return false, nil
	}
	if err := batch.Delete(key, nil); err != nil {
		return false, errors.WithStack(err)
	}
	return true, nil
}

const protectedRedisFenceGCProgressPrefix = "protected-redis-fence-gc/v1/progress/"
const protectedRedisFenceGCReceiptPrefix = "protected-redis-fence-gc/v1/receipt/"
const protectedRedisFenceHeadPrefix = "protected-redis-fence-gc/v1/head/"

// The sole producer is a term-fenced worker. Each new sequence acknowledges
// that the previous result is durably visible. Keep a bounded window for
// delayed in-flight replies without tying physical reclamation to that window.
const protectedRedisFenceReceiptWindow = 64

// ProtectedRedisFenceGCBatch is the store effect of one Raft retirement.
// Scope commits to the verified catalog cut, owner generation and incarnation.
type ProtectedRedisFenceGCBatch struct {
	Operation        [sha256.Size]byte
	Scope            [sha256.Size]byte
	WriteFloor       uint64
	ExpectedSequence uint64
	NextCursor       []byte
	Candidates       []RedisFenceRetirement
}

type ProtectedRedisFenceGCReceipt struct {
	Operation [sha256.Size]byte
	Digest    [sha256.Size]byte
	Scope     [sha256.Size]byte
	Progress  RedisFenceGCProgress
	Retired   [][sha256.Size]byte
}

func protectedRedisFenceVersionDigest(version RedisFenceRetirement) [sha256.Size]byte {
	return sha256.Sum256(append(binary.BigEndian.AppendUint64(nil, version.CommitTS), version.Key...))
}

func protectedRedisFenceCertificateDigest(cut [sha256.Size]byte, version RedisFenceRetirement) [sha256.Size]byte {
	digest := protectedRedisFenceVersionDigest(version)
	return sha256.Sum256(append(cut[:], digest[:]...))
}

func (s *pebbleStore) ProtectedRedisFenceGCProgress(ctx context.Context, scope [sha256.Size]byte) (RedisFenceGCProgress, error) {
	raw, err := s.ReadRaftControlMetadata(ctx, append([]byte(protectedRedisFenceGCProgressPrefix), scope[:]...))
	if errors.Is(err, ErrKeyNotFound) {
		return RedisFenceGCProgress{}, nil
	}
	if err != nil {
		return RedisFenceGCProgress{}, errors.WithStack(err)
	}
	return decodeRedisFenceGCProgress(raw)
}

func protectedRedisFenceReceiptKey(cut [sha256.Size]byte, sequence uint64) []byte {
	return binary.BigEndian.AppendUint64(append([]byte(protectedRedisFenceGCReceiptPrefix), cut[:]...), sequence)
}

func (s *pebbleStore) ProtectedRedisFenceGCReceipt(ctx context.Context, cut [sha256.Size]byte, sequence uint64) (ProtectedRedisFenceGCReceipt, error) {
	var receipt ProtectedRedisFenceGCReceipt
	raw, err := s.ReadRaftControlMetadata(ctx, protectedRedisFenceReceiptKey(cut, sequence))
	if err != nil {
		return receipt, errors.WithStack(err)
	}
	err = json.Unmarshal(raw, &receipt)
	return receipt, errors.WithStack(err)
}

// StageProtectedRedisFenceGC commits version-specific retirement, cursor,
// retry receipt and the existing OCC floor in the same indexed Raft batch.
// The caller validates protected admission and the exact ownership scope.
func (s *pebbleStore) StageProtectedRedisFenceGC(ctx context.Context, cmd ProtectedRedisFenceGCBatch) (ProtectedRedisFenceGCReceipt, error) {
	scope, err := s.beginFenceGC(ctx)
	if err != nil {
		return ProtectedRedisFenceGCReceipt{}, err
	}
	digest, err := protectedRedisFenceBatchDigest(cmd)
	if err != nil {
		return ProtectedRedisFenceGCReceipt{}, err
	}
	receipt, err := s.ProtectedRedisFenceGCReceipt(ctx, cmd.Scope, cmd.ExpectedSequence)
	if err == nil {
		if receipt.Digest != digest || receipt.Operation != cmd.Operation {
			return ProtectedRedisFenceGCReceipt{}, errors.WithStack(ErrInvalidRedisFenceGCBatch)
		}
		return receipt, nil
	}
	if !errors.Is(err, ErrKeyNotFound) {
		return ProtectedRedisFenceGCReceipt{}, err
	}
	return s.stageNewProtectedRedisFenceGC(ctx, scope, cmd, digest)
}

func protectedRedisFenceBatchDigest(cmd ProtectedRedisFenceGCBatch) ([sha256.Size]byte, error) {
	if cmd.Operation == ([sha256.Size]byte{}) || cmd.Scope == ([sha256.Size]byte{}) || cmd.WriteFloor == 0 {
		return [sha256.Size]byte{}, errors.WithStack(ErrInvalidRedisFenceGCBatch)
	}
	if err := validateRedisFenceGCBatch(RedisFenceGCBatch{
		ExpectedSequence: cmd.ExpectedSequence, NextCursor: cmd.NextCursor, Candidates: cmd.Candidates,
	}); err != nil {
		return [sha256.Size]byte{}, err
	}
	encoded, err := json.Marshal(cmd)
	if err != nil {
		return [sha256.Size]byte{}, errors.WithStack(err)
	}
	return sha256.Sum256(encoded), nil
}

func (s *pebbleStore) stageNewProtectedRedisFenceGC(ctx context.Context, scope *raftEntryScope,
	cmd ProtectedRedisFenceGCBatch, digest [sha256.Size]byte,
) (ProtectedRedisFenceGCReceipt, error) {
	if err := s.checkMVCCHistoryUnheld(); err != nil {
		return ProtectedRedisFenceGCReceipt{}, err
	}
	progress, err := s.ProtectedRedisFenceGCProgress(ctx, cmd.Scope)
	if err != nil {
		return ProtectedRedisFenceGCReceipt{}, err
	}
	if progress.Sequence != cmd.ExpectedSequence {
		return ProtectedRedisFenceGCReceipt{}, errors.WithStack(ErrInvalidRedisFenceGCBatch)
	}
	receipt := ProtectedRedisFenceGCReceipt{Operation: cmd.Operation, Digest: digest, Scope: cmd.Scope, Progress: progress}
	if err := s.stageProtectedRedisFenceGCEffect(ctx, scope, cmd, &receipt); err != nil {
		return ProtectedRedisFenceGCReceipt{}, scope.fail(err)
	}
	return receipt, nil
}

func (s *pebbleStore) stageProtectedRedisFenceGCEffect(ctx context.Context, scope *raftEntryScope,
	cmd ProtectedRedisFenceGCBatch, receipt *ProtectedRedisFenceGCReceipt,
) error {
	shared, err := s.RedisFenceGCProgress(ctx)
	if err != nil {
		return err
	}
	if err := s.stageProtectedRedisFenceCandidates(ctx, scope, cmd, receipt, &shared); err != nil {
		return err
	}
	if len(receipt.Retired) > 0 {
		if err := s.StageRaftControlMetadata(ctx, []byte(redisFenceGCMetadataSuffix), encodeRedisFenceGCProgress(shared)); err != nil {
			return err
		}
	}
	progress := &receipt.Progress
	progress.Sequence++
	progress.Cursor = bytes.Clone(cmd.NextCursor)
	progress.Retired += uint64(len(receipt.Retired))
	progress.ReadFloor = shared.ReadFloor
	if err := s.StageRaftControlMetadata(ctx, append([]byte(protectedRedisFenceGCProgressPrefix), cmd.Scope[:]...), encodeRedisFenceGCProgress(*progress)); err != nil {
		return err
	}
	body, err := json.Marshal(receipt)
	if err != nil {
		return errors.WithStack(err)
	}
	if cmd.ExpectedSequence >= protectedRedisFenceReceiptWindow {
		acknowledged := cmd.ExpectedSequence - protectedRedisFenceReceiptWindow
		if err := s.DeleteRaftControlMetadata(ctx, protectedRedisFenceReceiptKey(cmd.Scope, acknowledged)); err != nil {
			return errors.WithStack(err)
		}
	}
	if err := s.StageRaftControlMetadata(ctx, protectedRedisFenceReceiptKey(cmd.Scope, cmd.ExpectedSequence), body); err != nil {
		return errors.WithStack(err)
	}
	s.rememberRedisFenceLargeAttempt(ctx, RedisFenceGCBatch{NextCursor: cmd.NextCursor, Candidates: cmd.Candidates})
	return nil
}

func (s *pebbleStore) stageProtectedRedisFenceCandidates(ctx context.Context, scope *raftEntryScope,
	cmd ProtectedRedisFenceGCBatch, receipt *ProtectedRedisFenceGCReceipt, shared *RedisFenceGCProgress,
) error {
	for _, candidate := range cmd.Candidates {
		if candidate.CommitTS <= cmd.WriteFloor || candidate.CommitTS > s.LastCommitTS() {
			continue
		}
		key := protectedRedisFenceHeadKey(candidate.Key)
		head, err := s.protectedRedisFenceHead(ctx, scope.batch, key)
		if err != nil {
			return err
		}
		// A locally collected head must still mask older marked history
		// during replicated admission.
		if candidate.CommitTS <= head {
			continue
		}
		marker := protectedRedisFenceTombstone(protectedRedisFenceCertificateDigest(cmd.Scope, candidate))
		retired, err := s.stageRetiredRedisFence(ctx, scope, candidate, marker)
		if err != nil {
			return err
		}
		if retired {
			if err := s.StageRaftControlMetadata(ctx, key, binary.BigEndian.AppendUint64(nil, candidate.CommitTS)); err != nil {
				return errors.WithStack(err)
			}
			shared.ReadFloor = max(shared.ReadFloor, candidate.CommitTS)
			receipt.Retired = append(receipt.Retired, protectedRedisFenceVersionDigest(candidate))
		}
	}
	return nil
}

func protectedRedisFenceHeadKey(key []byte) []byte {
	digest := sha256.Sum256(key)
	return append([]byte(protectedRedisFenceHeadPrefix), digest[:]...)
}

func (s *pebbleStore) protectedRedisFenceHead(ctx context.Context, reader pebble.Reader, key []byte) (uint64, error) {
	physical, err := raftControlKey(key)
	if err != nil {
		return 0, err
	}
	raw, err := s.readControlFrom(ctx, reader, physical)
	if errors.Is(err, ErrKeyNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, errors.WithStack(err)
	}
	if len(raw) != timestampSize {
		return 0, errors.New("invalid protected Redis fence head")
	}
	return binary.BigEndian.Uint64(raw), nil
}

func protectedRedisFenceCertificate(raw []byte) ([sha256.Size]byte, error) {
	var certificate [sha256.Size]byte
	value, err := decodeValueView(raw)
	if err != nil {
		return certificate, err
	}
	if !value.Tombstone || value.EncState != encStateCleartext || value.ExpireAt != 0 {
		return certificate, nil
	}
	body, tagged := bytes.CutPrefix(value.Value, []byte(protectedRedisFenceTombstonePrefix))
	if !tagged {
		return certificate, nil
	}
	if len(body) != len(certificate) {
		return certificate, errors.WithStack(ErrInvalidRedisFenceGCBatch)
	}
	copy(certificate[:], body)
	return certificate, nil
}

// PlanProtectedRedisFenceGC shares the bounded MVCC scan with legacy GC.
// A protected scan uses the promoted route's write floor as its lower bound.
func (s *pebbleStore) PlanProtectedRedisFenceGC(ctx context.Context, cursor []byte, writeFloor uint64,
	physical bool, owns func([]byte) bool,
) (RedisFenceGCPage, error) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return RedisFenceGCPage{}, err
	}
	if writeFloor == 0 || owns == nil {
		return RedisFenceGCPage{}, errors.WithStack(ErrInvalidRedisFenceGCBatch)
	}
	_, retained := s.compactionWatermarks()
	through := retained
	if physical {
		if retained == 0 {
			return RedisFenceGCPage{}, nil
		}
		through = retained - 1
	}
	if through <= writeFloor {
		return RedisFenceGCPage{}, nil
	}
	selectCandidate := s.protectedRedisFenceSelector(ctx, writeFloor, through, physical, owns)
	return s.scanRedisFenceGCPage(ctx, cursor, physical, time.Now(), selectCandidate)
}

func (s *pebbleStore) protectedRedisFenceSelector(ctx context.Context, after, through uint64, physical bool,
	owns func([]byte) bool,
) func(*pebble.Iterator) (RedisFenceRetirement, error) {
	return func(iter *pebble.Iterator) (RedisFenceRetirement, error) {
		key, _ := s.keys.decode(iter.Key())
		if !owns(key) {
			return RedisFenceRetirement{}, nil
		}
		if !physical {
			return s.planProtectedRedisFenceRetirement(ctx, iter, after, through)
		}
		return s.planProtectedRedisFenceCollection(iter, after, through)
	}
}

func (s *pebbleStore) planProtectedRedisFenceRetirement(ctx context.Context, iter *pebble.Iterator,
	after, through uint64,
) (RedisFenceRetirement, error) {
	candidate, err := s.redisFenceCandidate(iter, after, through, false)
	if err != nil || candidate.Key == nil {
		return candidate, err
	}
	head, err := s.protectedRedisFenceHead(ctx, s.db, protectedRedisFenceHeadKey(candidate.Key))
	if err != nil || head >= candidate.CommitTS {
		return RedisFenceRetirement{}, err
	}
	seek, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: s.keys.versionStart(candidate.Key), UpperBound: s.keys.versionEnd(candidate.Key),
	})
	if err != nil {
		return RedisFenceRetirement{}, errors.WithStack(err)
	}
	seek.First()
	stamp, found, err := s.keys.seekInternalRecordVersion(ctx, seek, candidate.Key)
	if err = errors.Join(err, seek.Close()); err != nil || !found || stamp != candidate.CommitTS {
		return RedisFenceRetirement{}, err
	}
	return candidate, nil
}

func (s *pebbleStore) planProtectedRedisFenceCollection(iter *pebble.Iterator, after, through uint64) (RedisFenceRetirement, error) {
	key, timestamp := s.keys.decode(iter.Key())
	if !IsRedisFenceKey(key) || timestamp <= after || timestamp > through {
		return RedisFenceRetirement{}, nil
	}
	raw, err := iter.ValueAndErr()
	if err != nil {
		return RedisFenceRetirement{}, errors.WithStack(err)
	}
	certificate, err := protectedRedisFenceCertificate(raw)
	if err != nil || certificate == ([sha256.Size]byte{}) {
		return RedisFenceRetirement{}, err
	}
	return RedisFenceRetirement{Key: bytes.Clone(key), CommitTS: timestamp}, nil
}

// ReclaimProtectedRedisFenceGC removes replica-local points using applied
// retirement evidence. authorize rechecks the current applied route, pins
// and replica authority while the store excludes concurrent Raft apply.
func (s *pebbleStore) ReclaimProtectedRedisFenceGC(ctx context.Context, candidates []RedisFenceRetirement,
	cut [sha256.Size]byte, authorize func(context.Context) (release func(), err error),
) error {
	if err := validateRedisFenceGCBatch(RedisFenceGCBatch{Candidates: candidates}); err != nil {
		return err
	}
	if cut == ([sha256.Size]byte{}) || authorize == nil || s.raftEntryScopeFrom(ctx) != nil {
		return errors.WithStack(ErrInvalidRedisFenceGCBatch)
	}
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	release, err := authorize(ctx)
	if err != nil {
		return err
	}
	if release == nil {
		return errors.WithStack(ErrInvalidRedisFenceGCBatch)
	}
	defer release()
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return err
	}
	return s.reclaimProtectedRedisFencePage(ctx, candidates, cut)
}

func (s *pebbleStore) reclaimProtectedRedisFencePage(ctx context.Context, candidates []RedisFenceRetirement,
	cut [sha256.Size]byte,
) (err error) {
	if err := s.checkMVCCHistoryUnheldLocked(); err != nil {
		return err
	}
	progress, err := s.redisFenceGCProgressWith(s.db)
	if err != nil {
		return err
	}
	_, retained := s.compactionWatermarks()
	batch := s.db.NewBatch()
	defer func() { err = errors.Join(err, batch.Close()) }()
	for _, candidate := range candidates {
		if err := ctx.Err(); err != nil {
			return errors.WithStack(err)
		}
		if candidate.CommitTS >= retained || candidate.CommitTS > progress.ReadFloor {
			continue
		}
		if err := s.stageCertifiedProtectedRedisFenceDelete(ctx, batch, candidate, cut); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil || batch.Empty() {
		return errors.WithStack(err)
	}
	return errors.WithStack(batch.Commit(pebble.Sync))
}

func (s *pebbleStore) stageCertifiedProtectedRedisFenceDelete(ctx context.Context, batch *pebble.Batch,
	candidate RedisFenceRetirement, cut [sha256.Size]byte,
) error {
	head, err := s.protectedRedisFenceHead(ctx, s.db, protectedRedisFenceHeadKey(candidate.Key))
	if err != nil || head < candidate.CommitTS {
		return err
	}
	_, err = s.stageProtectedRedisFenceDelete(batch, candidate, protectedRedisFenceCertificateDigest(cut, candidate))
	return err
}
