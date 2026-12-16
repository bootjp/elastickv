package kv

import (
	"bytes"
	"context"
	"encoding/json"
	"math"
	"slices"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const raftEncodeTxnDecisionGC byte = 0x56

// MaxTxnDecisionGCGroups bounds the roster recorded in each GC command.
const MaxTxnDecisionGCGroups = 64
const maxTxnDecisionGCWire = 256 << 10
const txnDecisionGCDrainPage = 128

var errTxnDecisionGCPending = errors.New("transaction decision GC is waiting for a safe boundary")
var errTxnDecisionGCArgument = errors.New("invalid transaction decision GC command")
var errTxnDecisionGCRead = errors.New("cannot read transaction decision GC boundary")

type txnDecisionGCPhase uint8

const (
	txnDecisionGCClose txnDecisionGCPhase = iota + 1
	txnDecisionGCDrain
	txnDecisionGCRetire
	txnDecisionGCSweep
)

type txnDecisionGCEvidence struct {
	Group uint64
	Index uint64
}

type txnDecisionGCCommand struct {
	Phase                txnDecisionGCPhase
	Floor                uint64
	Groups               []uint64
	ConfigurationIndex   uint64
	RequireMigrationIdle bool `json:",omitempty"`
	ExpectedCursor       []byte
	NextCursor           []byte
	Evidence             []txnDecisionGCEvidence
	Candidates           []store.InternalRecordTombstone
}

type txnDecisionGCFSMStore interface {
	store.TxnDecisionGCReader
	store.RaftEntryApplier
	StageTxnDecisionGCState(context.Context, store.TxnDecisionGCState) error
	StageTxnDecisionGCTombstones(context.Context, []store.InternalRecordTombstone) error
}

func isInternalRecordGCOpcode(op byte) bool {
	return op == raftEncodeRedisFenceGC || op == raftEncodeLegacyRedisFenceGC || op == raftEncodeTxnDecisionGC || op == raftEncodeRedisTxnCleanup
}

func (f *kvFSM) applyInternalRecordGC(ctx context.Context, data []byte) any {
	switch data[0] {
	case raftEncodeRedisFenceGC:
		return f.applyRedisFenceGC(ctx, data[1:], false)
	case raftEncodeLegacyRedisFenceGC:
		return f.applyLegacyRedisFenceGCWire(ctx, data[1:])
	case raftEncodeRedisTxnCleanup:
		return f.applyRedisTxnCleanup(ctx, data[1:])
	}
	return f.applyTxnDecisionGC(ctx, data[1:])
}

func readTxnDecisionGC(ctx context.Context, st store.MVCCStore) (store.TxnDecisionGCState, error) {
	reader, ok := st.(store.TxnDecisionGCReader)
	if !ok {
		return store.TxnDecisionGCState{}, nil
	}
	state, err := reader.TxnDecisionGCState(ctx)
	return state, errors.Wrap(errors.Mark(err, errTxnDecisionGCRead), "read transaction decision retirement")
}

func (f *kvFSM) verifyTxnDecisionAdmission(ctx context.Context, r *pb.Request) error {
	if !r.GetIsTxn() {
		return nil
	}
	state, err := readTxnDecisionGC(ctx, f.store)
	if err != nil {
		return err
	}
	floor := state.RetiredThrough()
	if r.GetPhase() == pb.Phase_PREPARE {
		floor = state.Floor
	}
	if floor != 0 && r.GetTs() <= floor {
		return errors.Join(store.ErrTxnDecisionRetired, ErrTransactionOutcomeUnknown)
	}
	return nil
}

func validTxnDecisionGCRoster(ids []uint64, local uint64) bool {
	if len(ids) == 0 || len(ids) > MaxTxnDecisionGCGroups || ids[0] == 0 || !slices.Contains(ids, local) {
		return false
	}
	for i := 1; i < len(ids); i++ {
		if ids[i-1] >= ids[i] {
			return false
		}
	}
	return true
}

func validateTxnDecisionGCCommand(cmd txnDecisionGCCommand, local, configuration uint64) error {
	if cmd.Floor == 0 || cmd.Floor == math.MaxUint64 || cmd.ConfigurationIndex == 0 ||
		cmd.ConfigurationIndex != configuration || !validTxnDecisionGCRoster(cmd.Groups, local) {
		return errors.WithStack(errTxnDecisionGCArgument)
	}
	if cmd.Phase == txnDecisionGCSweep {
		return validateTxnDecisionGCSweep(cmd)
	}
	if len(cmd.Candidates) != 0 || len(cmd.NextCursor) != 0 || len(cmd.ExpectedCursor) != 0 {
		return errors.WithStack(errTxnDecisionGCArgument)
	}
	return nil
}

func validateTxnDecisionGCSweep(cmd txnDecisionGCCommand) error {
	size := len(cmd.NextCursor) + len(cmd.ExpectedCursor)
	if len(cmd.Candidates) > store.MaxTxnDecisionGCKeys || size > 2*store.MaxTxnDecisionGCBytes ||
		(len(cmd.NextCursor) != 0 && bytes.Compare(cmd.NextCursor, cmd.ExpectedCursor) <= 0) {
		return errors.WithStack(errTxnDecisionGCArgument)
	}
	for _, candidate := range cmd.Candidates {
		size += len(candidate.Key)
		if size > 3*store.MaxTxnDecisionGCBytes || !store.IsTxnDecisionGCCandidate(candidate, cmd.Floor) {
			return errors.WithStack(errTxnDecisionGCArgument)
		}
	}
	return nil
}

func (f *kvFSM) applyTxnDecisionGC(ctx context.Context, payload []byte) any {
	var cmd txnDecisionGCCommand
	if len(payload) > maxTxnDecisionGCWire || json.Unmarshal(payload, &cmd) != nil ||
		f.NativeGroupIdentity() != (raftbootstrap.Identity{}) {
		return errors.WithStack(errTxnDecisionGCArgument)
	}
	if err := validateTxnDecisionGCCommand(cmd, f.shardGroupID, f.AppliedConfigurationIndex()); err != nil {
		return err
	}
	st, ok := f.store.(txnDecisionGCFSMStore)
	if !ok || f.pendingApplyIdx == 0 {
		return errors.WithStack(store.ErrNotSupported)
	}
	err := st.ApplyRaftEntry(ctx, f.pendingApplyIdx, func(tx context.Context) error {
		return f.stageTxnDecisionGC(tx, st, cmd)
	})
	if err == nil || errors.IsAny(err, errTxnDecisionGCPending, errTxnDecisionGCArgument, ErrRedisFenceGCUnsafe) {
		return errors.WithStack(err)
	}
	return haltErr(errors.Mark(err, ErrRaftEntryApply))
}

func (f *kvFSM) stageTxnDecisionGC(ctx context.Context, st txnDecisionGCFSMStore, cmd txnDecisionGCCommand) error {
	state, err := st.TxnDecisionGCState(ctx)
	if err != nil {
		return errors.WithStack(err)
	}
	if len(state.Groups) != 0 && !slices.Equal(state.Groups, cmd.Groups) {
		return errors.WithStack(errTxnDecisionGCArgument)
	}
	if cmd.Phase != txnDecisionGCClose && cmd.Floor != state.Floor {
		return errors.WithStack(errTxnDecisionGCPending)
	}
	switch cmd.Phase {
	case txnDecisionGCClose:
		return f.closeTxnDecisionGC(ctx, st, state, cmd)
	case txnDecisionGCDrain:
		return f.drainTxnDecisionGC(ctx, st, state)
	case txnDecisionGCRetire:
		return f.retireTxnDecisionGC(ctx, st, state, cmd)
	case txnDecisionGCSweep:
		return f.sweepTxnDecisionGC(ctx, st, state, cmd)
	}
	return errors.WithStack(errTxnDecisionGCArgument)
}

func (f *kvFSM) closeTxnDecisionGC(ctx context.Context, st txnDecisionGCFSMStore, state store.TxnDecisionGCState, cmd txnDecisionGCCommand) error {
	if cmd.Floor <= state.Floor {
		return nil
	}
	if (state.Floor != 0 && !state.Done) || cmd.Floor > f.store.LastCommitTS() {
		return errors.WithStack(errTxnDecisionGCPending)
	}
	if f.shardGroupID == cmd.Groups[0] {
		if err := f.verifyTxnDecisionGCKnownGroups(ctx, cmd.Groups); err != nil {
			return err
		}
		if cmd.RequireMigrationIdle {
			if err := f.verifyInternalRecordGCMigrationIdle(ctx); err != nil {
				return err
			}
		}
	}
	next := store.TxnDecisionGCState{Groups: cmd.Groups, Floor: cmd.Floor, Previous: state.RetiredThrough()}
	return errors.WithStack(st.StageTxnDecisionGCState(ctx, next))
}

// Check persisted route and job evidence as well as the configured roster.
func (f *kvFSM) verifyTxnDecisionGCKnownGroups(ctx context.Context, groups []uint64) error {
	catalog := distribution.NewCatalogStore(f.store)
	snapshot, err := catalog.Snapshot(ctx)
	if err != nil {
		return errors.WithStack(err)
	}
	if len(snapshot.Routes) == 0 {
		return errors.WithStack(errTxnDecisionGCPending)
	}
	for _, route := range snapshot.Routes {
		if !slices.Contains(groups, route.GroupID) {
			return errors.WithStack(errTxnDecisionGCArgument)
		}
	}
	jobs, err := catalog.ListSplitJobs(ctx)
	if err != nil {
		return errors.WithStack(err)
	}
	for _, job := range jobs {
		if !slices.Contains(groups, job.SourceGroupID) || !slices.Contains(groups, job.TargetGroupID) {
			return errors.WithStack(errTxnDecisionGCArgument)
		}
	}
	return nil
}

const (
	txnDecisionGCDrainStaging uint8 = iota
	txnDecisionGCDrainLocks
	txnDecisionGCDrainIntents
)

func (f *kvFSM) drainTxnDecisionGC(ctx context.Context, st txnDecisionGCFSMStore, state store.TxnDecisionGCState) error {
	if state.DrainedIndex != 0 {
		return nil
	}
	// Check staging first. Promotion can move a lock from staging to the
	// live namespace, but closed PREPARE and fenced import cannot create
	// another old lock after its cursor has passed.
	prefixes := [...][]byte{distribution.MigrationStagedDataScanPrefix(), txnLockPrefixBytes, txnIntentPrefixBytes}
	if int(state.DrainStage) >= len(prefixes) {
		return errors.WithStack(errTxnDecisionGCArgument)
	}
	prefix := prefixes[state.DrainStage]
	start := prefix
	if len(state.DrainCursor) != 0 {
		start = state.DrainCursor
	}
	rows, err := f.store.ScanAt(ctx, start, prefixScanEnd(prefix), txnDecisionGCDrainPage, math.MaxUint64)
	if err != nil {
		return errors.WithStack(err)
	}
	if err := checkTxnDecisionGCDrainRows(rows, state); err != nil {
		return err
	}
	switch {
	case len(rows) == txnDecisionGCDrainPage:
		state.DrainCursor = nextScanCursor(rows[len(rows)-1].Key)
	case state.DrainStage != txnDecisionGCDrainIntents:
		state.DrainStage++
		state.DrainCursor = nil
	default:
		if err := f.verifyInternalRecordGCMigrationIdle(ctx); err != nil {
			return err
		}
		state.DrainedIndex = f.pendingApplyIdx
		state.DrainCursor = nil
	}
	return errors.WithStack(st.StageTxnDecisionGCState(ctx, state))
}

func checkTxnDecisionGCDrainRows(rows []*store.KVPair, state store.TxnDecisionGCState) error {
	for _, row := range rows {
		key := row.Key
		if state.DrainStage == txnDecisionGCDrainStaging {
			_, key, _ = distribution.MigrationStagedDataKeyParts(key)
		}
		if err := checkTxnDecisionGCPendingKey(key, row.Value, state.Floor); err != nil {
			// GC never removes a lock or an intent, including an orphan intent.
			return err
		}
	}
	return nil
}

func checkTxnDecisionGCPendingKey(key, value []byte, floor uint64) error {
	intent := bytes.HasPrefix(key, txnIntentPrefixBytes)
	if !intent && !bytes.HasPrefix(key, txnLockPrefixBytes) {
		return nil
	}
	start, err := pendingTxnStart(value, intent)
	if err != nil || start == 0 || start <= floor {
		return errors.WithStack(errTxnDecisionGCPending)
	}
	return nil
}

func pendingTxnStart(value []byte, intent bool) (uint64, error) {
	if intent {
		record, err := decodeTxnIntent(value)
		return record.StartTS, errors.WithStack(err)
	}
	record, err := decodeTxnLock(value)
	return record.StartTS, errors.WithStack(err)
}

func (f *kvFSM) retireTxnDecisionGC(ctx context.Context, st txnDecisionGCFSMStore, state store.TxnDecisionGCState, cmd txnDecisionGCCommand) error {
	if state.RetiredIndex != 0 {
		return nil
	}
	if !validTxnDecisionGCEvidence(cmd, f.shardGroupID, state.DrainedIndex) || f.txnDecisionGCBackupPinned() {
		return errors.WithStack(errTxnDecisionGCPending)
	}
	if cmd.RequireMigrationIdle {
		if err := f.verifyInternalRecordGCMigrationIdle(ctx); err != nil {
			return err
		}
	}
	state.RetiredIndex = f.pendingApplyIdx
	return errors.WithStack(st.StageTxnDecisionGCState(ctx, state))
}

func (f *kvFSM) sweepTxnDecisionGC(ctx context.Context, st txnDecisionGCFSMStore, state store.TxnDecisionGCState, cmd txnDecisionGCCommand) error {
	if state.Done || !bytes.Equal(state.Cursor, cmd.ExpectedCursor) {
		return nil
	}
	if !validTxnDecisionGCEvidence(cmd, f.shardGroupID, state.RetiredIndex) || f.txnDecisionGCBackupPinned() {
		return errors.WithStack(errTxnDecisionGCPending)
	}
	if err := f.verifyInternalRecordGCMigrationIdle(ctx); err != nil {
		return err
	}
	if err := st.StageTxnDecisionGCTombstones(ctx, cmd.Candidates); err != nil {
		if errors.Is(err, store.ErrMVCCHistoryHeld) {
			return errors.WithStack(errors.Mark(err, errTxnDecisionGCPending))
		}
		return errors.WithStack(err)
	}
	state.Cursor, state.Done = cmd.NextCursor, len(cmd.NextCursor) == 0
	return errors.WithStack(st.StageTxnDecisionGCState(ctx, state))
}

func (f *kvFSM) txnDecisionGCBackupPinned() bool {
	return f.replicatedPins != nil && f.replicatedPins.snapshot().Pins.oldest() != 0
}

func validTxnDecisionGCEvidence(cmd txnDecisionGCCommand, local, localIndex uint64) bool {
	if localIndex == 0 || len(cmd.Evidence) != len(cmd.Groups) {
		return false
	}
	for i, evidence := range cmd.Evidence {
		if evidence.Group != cmd.Groups[i] || evidence.Index == 0 || (evidence.Group == local && evidence.Index != localIndex) {
			return false
		}
	}
	return true
}

// A drain cursor can pass a key only once. The apply-time PREPARE fence
// prevents any old lock from appearing behind it. Typed migration import
// needs the same rule for keys written under staging aliases.
func (f *kvFSM) verifyTxnDecisionGCImport(ctx context.Context, versions []store.MVCCVersion) error {
	state, err := readTxnDecisionGC(ctx, f.store)
	if err != nil || state.Floor == 0 {
		return err
	}
	latest := latestImportedTxnDependencies(versions)
	for idx, row := range versions {
		if latest[string(row.Key)] != idx+1 || row.Tombstone {
			continue
		}
		_, key, _ := distribution.MigrationStagedDataKeyParts(row.Key)
		if err := checkTxnDecisionGCPendingKey(key, row.Value, state.Floor); err != nil {
			if err := f.verifyHistoricalTxnDependency(ctx, row); err != nil {
				return err
			}
		}
	}
	return nil
}

func latestImportedTxnDependencies(versions []store.MVCCVersion) map[string]int {
	latest := make(map[string]int)
	for idx, row := range versions {
		_, key, ok := distribution.MigrationStagedDataKeyParts(row.Key)
		if !ok || (!bytes.HasPrefix(key, txnIntentPrefixBytes) && !bytes.HasPrefix(key, txnLockPrefixBytes)) {
			continue
		}
		// The import applies versions in order. At an equal timestamp its
		// final write wins, including a live row replacing a tombstone.
		if prior := latest[string(row.Key)]; prior == 0 || versions[prior-1].CommitTS <= row.CommitTS {
			latest[string(row.Key)] = idx + 1
		}
	}
	return latest
}

func (f *kvFSM) verifyHistoricalTxnDependency(ctx context.Context, row store.MVCCVersion) error {
	reader, ok := f.store.(interface {
		LatestExactCommitTS(context.Context, []byte) (uint64, bool, error)
	})
	if !ok {
		return errors.WithStack(store.ErrTxnDecisionRetired)
	}
	// A newer version already in this job's staging remains latest after
	// the import. Ordinary MVCC compaction retains it, including a tombstone.
	ts, exists, err := reader.LatestExactCommitTS(ctx, row.Key)
	if err != nil {
		return errors.Wrap(errors.Mark(err, errTxnDecisionGCRead), "read staged transaction dependency")
	}
	if !exists || ts <= row.CommitTS {
		return errors.WithStack(store.ErrTxnDecisionRetired)
	}
	return nil
}
