package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/bootjp/elastickv/kv/migrationwire"
	pb "github.com/bootjp/elastickv/proto"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// This resolver is absent from production builds. A fixture pins the exact
// references and the derived local record by content hash at an earlier index.
type retirementFixture struct {
	References []byte
	Record     VersionRetirement
}

func TestV4RecoveryRejectsUnsupportedAndCorruptRecords(t *testing.T) {
	record := retirementTestRecord()
	digest := bytes.Repeat([]byte{1}, sha256.Size)
	request := &pb.MigrationV4RetireSourceBracketRequest{
		JobId: record.JobID, SourceGroupId: record.GroupID, BracketId: 3, SourceLineage: digest,
		HeaderDigest: digest, ManifestDigest: digest, ActivationDigest: digest, ReceiptDigest: digest,
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(request)
	require.NoError(t, err)
	ref, err := migrationwire.DecodeRetirementReference(raw)
	require.NoError(t, err)
	record.ID, record.V4Request, record.Epoch = ref.SlotID(), raw, 2
	recoverRecord := func() error {
		data, err := json.Marshal([]VersionRetirement{record})
		require.NoError(t, err)
		_, err = recoverVersionRetirements(nil, data, nil)
		return err
	}
	err = recoverRecord()
	require.ErrorIs(t, err, ErrMigrationCleanupCutover)
	require.ErrorIs(t, err, ErrMigrationOwnership)
	record.V4Request = raw[:len(raw)-1]
	require.ErrorIs(t, recoverRecord(), ErrVersionRetirementConflict)
}

func resolveRetirementFixture(ctx context.Context, st RaftControlMetadataReader, reference *v4.RetirementReference) (VersionRetirement, error) {
	var req pb.MigrationV4RetireSourceBracketRequest
	if err := pb.UnmarshalMigrationV4(reference.Canonical, &req); err != nil {
		return VersionRetirement{}, err
	}
	raw, err := st.ReadRaftControlMetadata(ctx, []byte("test/retire/"+reference.SlotID()))
	if err != nil {
		return VersionRetirement{}, errors.WithStack(err)
	}
	digest := sha256.Sum256(raw)
	var fixture retirementFixture
	if !bytes.Equal(digest[:], req.ReceiptDigest) {
		return VersionRetirement{}, ErrMigrationCleanupCutover
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		return VersionRetirement{}, errors.WithStack(err)
	}
	ref := proto.CloneOf(&req)
	ref.ReceiptDigest = nil
	wire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(ref)
	if err != nil || !bytes.Equal(wire, fixture.References) {
		return VersionRetirement{}, ErrMigrationCleanupCutover
	}
	return fixture.Record, nil
}

func (s *mvccStore) resolveSourceRetirement(ctx context.Context, req *v4.RetirementReference) (VersionRetirement, error) {
	return resolveRetirementFixture(ctx, s, req)
}

func (s *pebbleStore) resolveSourceRetirement(ctx context.Context, req *v4.RetirementReference) (VersionRetirement, error) {
	return resolveRetirementFixture(ctx, s, req)
}

func InstallSourceCutoverForTest(t *testing.T, st MVCCStore) {
	t.Helper()
	state := ownershipFixture(t, st)
	state.Generation = "0123456789abcdef0123456789abcdef"
	state.RouteID, state.DescriptorHash = 3, bytes.Repeat([]byte{1}, sha256.Size)
	state.WriteFloorKnown = true
	require.NoError(t, ownershipStore(t, st).ClearMigrationStateWithOwnership(t.Context(), state, 9))
	require.NoError(t, st.PutAt(t.Context(), MigrationConfigurationIndexKey(), binary.BigEndian.AppendUint64(nil, 3), 31, 0))
}

func PinRetirementForTest(t *testing.T, st MVCCStore, req *pb.MigrationV4RetireSourceBracketRequest, header *pb.MigrationV4JobHeader, index uint64) {
	t.Helper()
	key, raw := RetirementReceiptForTest(t, req, header)
	require.NoError(t, raftEntryApplier(t, st).ApplyRaftEntry(t.Context(), index, func(ctx context.Context) error {
		if _, err := StageRaftEntryProgress(ctx, index); err != nil {
			return err
		}
		return raftMetadata(t, st).StageRaftControlMetadata(ctx, key, raw)
	}))
}

func RetirementReceiptForTest(t *testing.T, req *pb.MigrationV4RetireSourceBracketRequest, header *pb.MigrationV4JobHeader) ([]byte, []byte) {
	t.Helper()
	rawSelector, err := (proto.MarshalOptions{Deterministic: true}).Marshal(header)
	require.NoError(t, err)
	hash := sha256.Sum256(rawSelector)
	req.HeaderDigest = hash[:]
	req.ReceiptDigest = nil
	ref, err := (proto.MarshalOptions{Deterministic: true}).Marshal(req)
	require.NoError(t, err)
	const identity = "0123456789abcdef0123456789abcdef/job/7"
	generation := sha256.Sum256(fmt.Appendf(nil, "%d:%s", len(identity), identity))
	raw, err := json.Marshal(retirementFixture{References: ref, Record: VersionRetirement{
		JobID: req.JobId, GroupID: req.SourceGroupId, ConfigurationIndex: 3, Generation: fmt.Sprintf("%x", generation),
		StartKey: header.PhysicalStart, EndKey: header.PhysicalEnd, CommitCeiling: header.FencedCut,
		Selector: append(append([]byte{3}, req.ManifestDigest...), rawSelector...),
	}})
	require.NoError(t, err)
	receipt := sha256.Sum256(raw)
	req.ReceiptDigest = receipt[:]
	wire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(req)
	require.NoError(t, err)
	refID, err := migrationwire.DecodeRetirementReference(wire)
	require.NoError(t, err)
	return []byte("test/retire/" + refID.SlotID()), raw
}

func InitializeRetirementEpochForTest(t *testing.T, st MVCCStore) {
	t.Helper()
	activateVersionAdoptionForTest(t, st)
}

func PhysicalRetirementRowsForTest(t *testing.T, st MVCCStore, start, end []byte) []MVCCVersion {
	t.Helper()
	page, err := st.ExportVersions(t.Context(), ExportVersionsOptions{StartKey: start, EndKey: end, MaxVersions: 100, includeRetired: true})
	require.NoError(t, err)
	require.True(t, page.Done)
	return page.Versions
}

func RetirementProgressForTest(t *testing.T, st MVCCStore) (uint64, uint64, int) {
	t.Helper()
	switch s := st.(type) {
	case *mvccStore:
		return s.controlAppliedIndex, s.versionRetirement.adoptionEpoch, len(s.versionRetirement.records)
	case *pebbleStore:
		idx, _, err := s.LastAppliedIndex()
		require.NoError(t, err)
		return idx, s.versionRetirement.adoptionEpoch, len(s.versionRetirement.records)
	default:
		t.Fatal("unexpected retirement backend")
		return 0, 0, 0
	}
}

func ReturnRetiredRowsForTest(t *testing.T, st MVCCStore, index uint64) {
	t.Helper()
	// Model an already-installed later generation. Job promotion itself
	// remains unavailable until the ownership-return protocol exists.
	const epoch = 3
	rows := []MVCCVersion{
		{Key: []byte("n-token"), CommitTS: 10, Value: []byte("returned"), ExpireAt: 1000, adoptionEpoch: epoch},
		{Key: []byte("n-deleted"), CommitTS: 12, Tombstone: true, adoptionEpoch: epoch},
	}
	switch s := st.(type) {
	case *mvccStore:
		s.mtx.Lock()
		for _, row := range rows {
			s.putMigratedVersionLocked(row)
		}
		s.publishMemoryPromotionEpoch(epoch, index)
		s.mtx.Unlock()
	case *pebbleStore:
		s.dbMu.Lock()
		_, err := s.finishPebblePromotion(nil, nil, rows, 8, nil, PromoteVersionsResult{}, index, 12, s.raftApplyWriteOpts(), epoch)
		s.dbMu.Unlock()
		require.NoError(t, err)
	}
}

func RequireRetiredAliasProjectionForTest(t *testing.T, st MVCCStore) {
	t.Helper()
	source, ok := st.(v4ProjectionSource)
	require.True(t, ok)
	events, _ := projectionPages(t, source, projectionHeader("d", "m", 5, 30),
		MigrationV4PageLimits{Rows: 1, ScanRows: 1, KeyBytes: 1024, Bytes: 1024})
	require.Len(t, events, 2)
	require.Equal(t, v4Absent, events[0].Kind)
	require.EqualValues(t, 20, events[0].OriginalTS)
	require.Equal(t, v4Value, events[1].Kind)
	require.EqualValues(t, 10, events[1].OriginalTS)
}

// Keep the previously synced prefix and force the next pebble.Sync batch to fail.
func DisableRetirementWALForTest(t *testing.T, st MVCCStore, dir string) {
	t.Helper()
	s, ok := st.(*pebbleStore)
	require.True(t, ok)
	require.NoError(t, s.db.Flush())
	require.NoError(t, s.db.Close())
	db, err := pebble.Open(dir, &pebble.Options{DisableWAL: true})
	require.NoError(t, err)
	s.db = db
	s.fsmApplyWriteOpts = pebble.NoSync
}
