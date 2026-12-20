package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"math"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
)

const v4AbortReservePrefix = "migration-v4/abort-reserve/"

func v4AbortReserveKey(job uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte(v4AbortReservePrefix), job)
}

// ReserveV4ParticipantAbort earmarks one bounded terminal receipt before a
// participant takes a hold. Full PREPARE exchanges it for the job quota.
func ReserveV4ParticipantAbort(ctx context.Context, st RaftControlMetadataStore, job uint64, maxReceipt int) error {
	if maxReceipt <= 0 || maxReceipt > maxSnapshotValueSize || !validV4AbortJob(ctx, st, job) {
		return ErrInvalidExportBudget
	}
	key := v4AbortReserveKey(job)
	raw := binary.BigEndian.AppendUint64(nil, uint64(maxReceipt))
	if prior, err := readV4Metadata(ctx, st, key); !errors.Is(err, ErrKeyNotFound) {
		if err == nil && !bytes.Equal(prior, raw) {
			return ErrMigrationOwnership
		}
		return err
	}
	global, err := readOrInitializeV4AbortLedger(ctx, st)
	if err != nil {
		return err
	}
	global.add(len(key), len(raw))
	global.add(len(v4ParticipantAbortKey(job)), maxReceipt)
	if err := global.stage(ctx, st); err != nil {
		return err
	}
	return stageV4Metadata(ctx, st, key, raw)
}

func validV4AbortJob(ctx context.Context, st RaftControlMetadataStore, job uint64) bool {
	return validV4JobID(job) && v4IndexedScope(ctx, st) != nil
}

func readOrInitializeV4AbortLedger(ctx context.Context, st RaftControlMetadataStore) (v4ControlBudget, error) {
	global, found, err := readV4IsolatedBudget(ctx, st)
	if err != nil || found {
		return global, err
	}
	scope, ok := v4IndexedScope(ctx, st).(*raftEntryScope)
	if !ok {
		return global, ErrRaftControlScopeRequired
	}
	err = initializeV4IsolatedBudget(ctx, scope, &global)
	return global, err
}

func v4AbortReserveSize(raw []byte) (int64, error) {
	if len(raw) != v4SequenceBytes {
		return 0, ErrInvalidExportBudget
	}
	n := binary.BigEndian.Uint64(raw)
	if n == 0 || n > math.MaxInt64 {
		return 0, ErrInvalidExportBudget
	}
	size := int64(n)
	if size > int64(maxSnapshotValueSize) {
		return 0, ErrInvalidExportBudget
	}
	return size, nil
}

// ReleaseV4AbortReserve exchanges an earmark for full PREPARE credit or
// a durable ABORT receipt without an intermediate capacity charge.
func ReleaseV4AbortReserve(ctx context.Context, st RaftControlMetadataStore, job uint64, receiptSize int) error {
	key := v4AbortReserveKey(job)
	raw, err := readV4Metadata(ctx, st, key)
	if errors.Is(err, ErrKeyNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	size, err := v4AbortReserveSize(raw)
	if err != nil || int64(receiptSize) > size || v4IndexedScope(ctx, st) == nil {
		return errors.Join(ErrInvalidExportBudget, err)
	}
	global, found, err := readV4IsolatedBudget(ctx, st)
	if err != nil || !found {
		return errors.Join(ErrInvalidExportBudget, err)
	}
	global.records += 2
	global.remainingBytes += size + int64(2*v4ControlFieldPairBytes+len(key)+len(raw)+len(v4ParticipantAbortKey(job)))
	if err := global.stage(ctx, st); err != nil {
		return err
	}
	return deleteAbortedV4Metadata(ctx, st, key)
}

func ReadV4ParticipantAbort(ctx context.Context, st RaftControlMetadataStore, job uint64) ([]byte, error) {
	return readV4Metadata(ctx, st, v4ParticipantAbortKey(job))
}

// StageV4AbortHistoryRelease clears a verified hold after its terminal
// record has been staged in the same indexed entry.
func StageV4AbortHistoryRelease(ctx context.Context, st RaftControlMetadataStore, hold MVCCHistoryHold) error {
	if _, err := ReadV4ParticipantAbort(ctx, st, hold.Source.JobID); err != nil {
		return err
	}
	return stageV4TerminalHistoryRelease(ctx, st, hold)
}

// StageV4CommitHistoryRelease releases only the exact hold protected by a
// durable participant COMMIT. The serving generation owns its history.
func StageV4CommitHistoryRelease(ctx context.Context, st RaftControlMetadataStore, hold MVCCHistoryHold) error {
	if _, err := ParticipantDecision(ctx, st, hold.Source.JobID); err != nil {
		return err
	}
	return stageV4TerminalHistoryRelease(ctx, st, hold)
}

func stageV4TerminalHistoryRelease(ctx context.Context, st RaftControlMetadataStore, hold MVCCHistoryHold) error {
	if v4IndexedScope(ctx, st) == nil {
		return ErrRaftControlScopeRequired
	}
	retainer, ok := st.(MVCCHistoryRetainer)
	if !ok {
		return ErrNotSupported
	}
	current, _, exists, err := retainer.ReadMVCCHistoryHold(ctx)
	if err != nil {
		return errors.WithStack(err)
	}
	if !exists || !current.samePreparation(hold) || current.Floor != hold.Floor {
		return ErrStaleMVCCHistoryHold
	}
	return errors.WithStack(st.DeleteRaftControlMetadata(ctx, mvccHistoryHoldKey))
}

// StageV4AbortReadinessRetirement removes one guard and its per-job floor.
// The store-wide applied timestamp stays monotonic.
func StageV4AbortReadinessRetirement(ctx context.Context, st RaftControlMetadataStore, job uint64) error {
	scope, ok := v4IndexedScope(ctx, st).(*raftEntryScope)
	if !ok || scope.v4AbortedReadinessJob != 0 || len(scope.readiness) != 0 {
		return ErrRaftControlScopeRequired
	}
	if _, err := ReadV4ParticipantAbort(ctx, st, job); err != nil {
		return err
	}
	s := scope.store
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if s.db != scope.db {
		return scope.fail(ErrRaftEntryStoreSwapped)
	}
	floors, err := s.keys.readEntryMigrationFloors(scope.batch)
	if err != nil {
		return scope.fail(err)
	}
	delete(floors, job)
	if err := scope.batch.Set(s.keys.meta(migrationHLCFloorMetaKeyBytes), encodeMigrationHLCFloors(floors), nil); err != nil {
		return scope.fail(errors.WithStack(err))
	}
	if err := scope.batch.Delete(s.keys.meta(migrationReadyKey(job)), nil); err != nil {
		return scope.fail(errors.WithStack(err))
	}
	scope.v4AbortedReadinessJob, scope.touched, scope.forceSync = job, true, true
	return nil
}

// StageV4ParticipantAbort records an applied catalog ABORT and retires its
// staging and allowances. The caller verifies the catalog decision and stages
// the local fence rollback in this same Raft entry.
func StageV4ParticipantAbort(ctx context.Context, st RaftControlMetadataStore, job uint64, raw []byte, codec v4.Codec) error {
	if !validV4AbortJob(ctx, st, job) || len(raw) == 0 {
		return ErrMigrationOwnership
	}
	key := v4ParticipantAbortKey(job)
	if prior, err := readV4Metadata(ctx, st, key); !errors.Is(err, ErrKeyNotFound) {
		if err == nil && !bytes.Equal(prior, raw) {
			return ErrMigrationOwnership
		}
		return err
	}
	if _, err := ParticipantDecision(ctx, st, job); !errors.Is(err, ErrKeyNotFound) {
		return errors.Join(ErrMigrationOwnership, err)
	}
	allowances, err := readV4Metadata(ctx, st, v4JobAllowanceKey(job))
	if errors.Is(err, ErrKeyNotFound) {
		return stageV4UnreservedAbort(ctx, st, job, key, raw)
	}
	if err != nil {
		return err
	}
	return stageV4ReservedAbort(ctx, st, job, key, raw, allowances, codec)
}

func stageV4UnreservedAbort(ctx context.Context, st RaftControlMetadataStore, job uint64, key, raw []byte) error {
	if _, err := readV4JobCapacity(ctx, st, job, 0); err == nil {
		// The legacy balance has no original allowance to refund. Its
		// pre-release job must be resolved before adopting ABORT recovery.
		return errors.Wrap(ErrMigrationOwnership, "legacy V4 preparation must be resolved before ABORT recovery")
	} else if !errors.Is(err, ErrKeyNotFound) {
		return errors.WithStack(err)
	}
	if err := rejectV4OrphanPreparation(ctx, st, job); err != nil {
		return err
	}
	if err := ReleaseV4AbortReserve(ctx, st, job, len(raw)); err != nil {
		return err
	}
	global, err := readOrInitializeV4AbortLedger(ctx, st)
	if err != nil {
		return err
	}
	global.add(len(key), len(raw))
	if err := global.stage(ctx, st); err != nil {
		return err
	}
	return stageV4Metadata(ctx, st, key, raw)
}

func stageV4ReservedAbort(ctx context.Context, st RaftControlMetadataStore, job uint64, key, raw, allowances []byte, codec v4.Codec) error {
	terminal, brackets, err := decodeV4JobAllowances(allowances)
	if err != nil {
		return err
	}
	global, found, err := readV4IsolatedBudget(ctx, st)
	if err != nil || !found {
		return errors.Join(ErrInvalidExportBudget, err)
	}
	if err := releaseAbortedV4Generations(ctx, st, job, brackets, codec); err != nil {
		return err
	}
	if err := retireV4AbortControls(ctx, st, job, terminal, brackets, allowances, &global); err != nil {
		return err
	}
	global.add(len(key), len(raw))
	if err := global.stage(ctx, st); err != nil {
		return err
	}
	return stageV4Metadata(ctx, st, key, raw)
}

func retireV4AbortControls(ctx context.Context, st RaftControlMetadataStore, job uint64, terminal V4ControlCapacity,
	brackets []V4BracketCapacity, allowances []byte, global *v4ControlBudget,
) error {
	scope, ok := v4IndexedScope(ctx, st).(*raftEntryScope)
	if !ok {
		return ErrRaftControlScopeRequired
	}
	digest := sha256.Sum256(allowances)
	if err := retireV4AbortCredit(ctx, st, job, V4BracketCapacity{Control: terminal}, digest, global); err != nil {
		return err
	}
	for _, bracket := range brackets {
		if err := retireV4AbortCredit(ctx, st, job, bracket, digest, global); err != nil {
			return err
		}
		if err := deleteAbortedV4Range(scope, v4JobKey(&v4.JobHeader{JobID: job, BracketID: bracket.Bracket})); err != nil {
			return err
		}
	}
	if err := deleteAbortedV4Range(scope, binary.BigEndian.AppendUint64([]byte(v4SourceExportPrefix), job)); err != nil {
		return err
	}
	for _, key := range [][]byte{v4JobAllowanceKey(job), v4SourcePreparationReceiptKey(job), v4TargetPreparationKey(job)} {
		if err := deleteAbortedV4Metadata(ctx, st, key); err != nil {
			return err
		}
	}
	global.records++
	global.remainingBytes += int64(v4ControlFieldPairBytes + len(v4JobAllowanceKey(job)) + len(allowances))
	return nil
}

func retireV4AbortCredit(ctx context.Context, st RaftControlMetadataStore, job uint64,
	want V4BracketCapacity, digest [32]byte, global *v4ControlBudget,
) error {
	budget, err := readV4JobCapacity(ctx, st, job, want.Bracket)
	if err != nil {
		return err
	}
	if !budget.v2 || budget.plan != digest || budget.maxPages != want.MaxPages ||
		budget.balance.Records > want.Control.Records || budget.balance.Bytes > want.Control.Bytes {
		return ErrInvalidExportBudget
	}
	key := v4JobBudgetKey(job, want.Bracket)
	if err := deleteAbortedV4Metadata(ctx, st, key); err != nil {
		return err
	}
	global.records += 1 + want.Control.Records
	global.remainingBytes += int64(v4ControlFieldPairBytes+len(key)+v4JobBudgetSize) + want.Control.Bytes
	return nil
}

func deleteAbortedV4Metadata(ctx context.Context, st RaftControlMetadataStore, key []byte) error {
	return errors.WithStack(st.DeleteRaftControlMetadata(context.WithValue(ctx, v4MetadataScope{}, true), key))
}

// A target never publishes an ABORTed generation. Remove only the private
// prefixes named by its own prepared brackets, with one range tombstone per
// row family. Source history and a committed owner's generation are retained.
func releaseAbortedV4Generations(ctx context.Context, st RaftControlMetadataStore, job uint64, brackets []V4BracketCapacity, codec v4.Codec) error {
	if _, err := ReadV4TargetPreparation(ctx, st, job); err != nil {
		if errors.Is(err, ErrKeyNotFound) {
			return nil
		}
		return err
	}
	scope, ok := v4IndexedScope(ctx, st).(*raftEntryScope)
	if !ok || codec == nil {
		return ErrRaftControlScopeRequired
	}
	return retireV4AbortedGenerations(ctx, st, scope, job, brackets, codec)
}

func retireV4AbortedGenerations(ctx context.Context, st RaftControlMetadataStore, scope *raftEntryScope, job uint64,
	brackets []V4BracketCapacity, codec v4.Codec,
) error {
	key := []byte(generationPrefix + "usage")
	raw, err := readV4Metadata(ctx, st, key)
	if err != nil {
		return err
	}
	usage, err := decodeCapacity(raw)
	if err != nil {
		return err
	}
	for _, bracket := range brackets {
		charge, err := releaseAbortedV4Generation(ctx, st, scope, job, bracket.Bracket, codec)
		if err != nil {
			return err
		}
		if usage.Rows < charge.Rows || usage.Bytes < charge.Bytes {
			return ErrInvalidExportBudget
		}
		usage.Rows -= charge.Rows
		usage.Bytes -= charge.Bytes
	}
	return stageV4Metadata(ctx, st, key, usage.encode())
}

func releaseAbortedV4Generation(ctx context.Context, st RaftControlMetadataStore, scope *raftEntryScope, job, bracket uint64, codec v4.Codec,
) (GenerationCapacity, error) {
	var empty GenerationCapacity
	header, err := readAbortedV4HeaderDigest(ctx, st, job, bracket, codec)
	if err != nil {
		return empty, err
	}
	reservation := v4GenerationKey('r', header)
	raw, err := readV4Metadata(ctx, st, reservation)
	if err != nil {
		return empty, err
	}
	capacity, err := decodeCapacity(raw)
	if err != nil {
		return empty, err
	}
	for _, prefix := range [][]byte{v4GenerationKey('d', header), v4GenerationKey('o', header), append([]byte(v4PageIndexPrefix), header[:]...)} {
		if err := deleteAbortedV4Range(scope, prefix); err != nil {
			return empty, err
		}
	}
	for _, key := range [][]byte{reservation, v4GenerationKey('p', header)} {
		if err := deleteAbortedV4Metadata(ctx, st, key); err != nil {
			return empty, err
		}
	}
	return generationQuotaCharge(capacity), nil
}

func readAbortedV4HeaderDigest(ctx context.Context, st RaftControlMetadataStore, job, bracket uint64, codec v4.Codec,
) ([32]byte, error) {
	var empty [32]byte
	slot := v4JobKey(&v4.JobHeader{JobID: job, BracketID: bracket})
	raw, err := readV4Metadata(ctx, st, v4MetadataKey(slot, 'h', 0))
	if err != nil {
		return empty, err
	}
	var opening v4.AuthenticatedHeader
	if err := codec.DecodeAuthenticatedHeader(raw, &opening); err != nil {
		return empty, errors.WithStack(err)
	}
	if opening.Header == nil || opening.Header.JobID != job || opening.Header.BracketID != bracket {
		return empty, ErrMigrationOwnership
	}
	canonical, err := codec.EncodeJobHeader(opening.Header)
	if err != nil {
		return empty, errors.WithStack(err)
	}
	digest := sha256.Sum256(canonical)
	profile, err := readV4Metadata(ctx, st, v4MetadataKey(slot, 'l', 0))
	if err != nil || len(profile) != v4ProfileBytes || !bytes.Equal(profile[:sha256.Size], digest[:]) {
		return empty, errors.Join(ErrMigrationOwnership, err)
	}
	return digest, nil
}

func deleteAbortedV4Range(scope *raftEntryScope, key []byte) error {
	scope.store.dbMu.RLock()
	defer scope.store.dbMu.RUnlock()
	if scope.store.db != scope.db {
		return scope.fail(ErrRaftEntryStoreSwapped)
	}
	prefix := scope.store.keys.meta(append([]byte(RaftControlMetadataPrefix), key...))
	if err := scope.batch.DeleteRange(prefix, PrefixScanEnd(prefix), nil); err != nil {
		return scope.fail(errors.WithStack(err))
	}
	scope.invalidateGenerationForControlKey(key)
	scope.touched, scope.forceSync = true, true
	return nil
}
