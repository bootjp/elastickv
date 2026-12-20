package distribution

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"math"

	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

var ErrMigrationDecision = errors.New("inconsistent V4 catalog decision")
var ErrMigrationPromotedSource = errors.New("V4 export does not support an already promoted source")

// MigrationCut binds a fenced child to both protected PREPARE records.
// The digests identify the exact applied records (including lineage,
// configuration, history hold and activation), not RPC acknowledgements.
type MigrationCut struct {
	JobID, Version, TargetGroup, FenceTS, TargetWatermark uint64
	Source                                                RouteDescriptor
	SourcePrepare, TargetPrepare                          [sha256.Size]byte
}

type MigrationSeal struct {
	BracketID    uint64
	Header, Seal [sha256.Size]byte
}

// MigrationDecision remains available after delta and job-history GC.
// Cut.Version is the reservation version. CommitVersion is assigned by
// the catalog only, after comparing the two participant records.
type MigrationDecision struct {
	CommitVersion uint64
	Cut           MigrationCut
	Manifest      [sha256.Size]byte
	Exports       []MigrationSeal
}

const (
	catalogV4DecisionPrefix    = catalogMetaPrefix + "v4/decision/"
	catalogV4ReservationPrefix = catalogMetaPrefix + "v4/reservation/"
)

func decisionKey(id uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte(catalogV4DecisionPrefix), id)
}

func reservationKey(id uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte(catalogV4ReservationPrefix), id)
}

var ErrMigrationReservationTooLarge = errors.New("V4 migration reservation exceeds its encoded size limit")

// The reservation precedes both participant PREPAREs. It cannot yet bind
// their receipts, the cut timestamp or the target watermark.
func (c MigrationCut) reservation() ([]byte, error) {
	if !c.validReservation() {
		return nil, ErrMigrationDecision
	}
	c.FenceTS, c.TargetWatermark = 0, 0
	c.SourcePrepare, c.TargetPrepare = [32]byte{}, [32]byte{}
	raw, err := json.Marshal(c)
	if err != nil {
		return nil, errors.Join(ErrMigrationDecision, err)
	}
	if len(raw) >= maxOwnershipPartitionManifestBytes {
		return nil, errors.Join(ErrMigrationDecision, ErrMigrationReservationTooLarge)
	}
	return append([]byte{1}, raw...), nil
}

// ValidateMigrationV4SourceExport rejects routes whose retained history includes
// a private generation. The ordinary source scan cannot export that history.
func ValidateMigrationV4SourceExport(route RouteDescriptor) error {
	if route.MinWriteTSExclusive != 0 || route.MigrationJobID != 0 || route.StagedVisibilityActive {
		return ErrMigrationPromotedSource
	}
	return nil
}

func validFence(ts, version, target uint64, active RouteDescriptor) bool {
	return ts != 0 && version != 0 && version < math.MaxUint64-1 && target != 0 && target != active.GroupID &&
		active.State == RouteStateActive && !active.StagedVisibilityActive
}

// BuildMigrationFenceAt reserves the next shared job number and fences
// an existing child. Never publish this batch separately from its delta.
func (s *CatalogStore) BuildMigrationFenceAt(ctx context.Context, ts, version, target uint64, active RouteDescriptor) (MigrationCut, []*store.KVPairMutation, error) {
	if err := ValidateMigrationV4SourceExport(active); err != nil {
		return MigrationCut{}, nil, errors.Join(ErrMigrationDecision, err)
	}
	if !validFence(ts, version, target, active) || !s.AllowsRouteDescriptorV2Writes() {
		return MigrationCut{}, nil, ErrMigrationDecision
	}
	if _, err := PlanMigrationV4Manifest(active.Start, active.End); err != nil {
		return MigrationCut{}, nil, err
	}
	c, reservation, err := s.buildV4Reservation(ctx, ts, version, target, active)
	if err != nil {
		return MigrationCut{}, nil, err
	}
	ops, err := s.migrationRouteBatch(ctx, ts, version, active, c.Source)
	if err != nil {
		return MigrationCut{}, nil, err
	}
	return c, append(ops, reservation...), nil
}

func (s *CatalogStore) buildV4Reservation(ctx context.Context, ts, version, target uint64, active RouteDescriptor) (MigrationCut, []*store.KVPairMutation, error) {
	id, err := s.NextProtectedMigrationV4JobID(ctx, ts)
	if err != nil || id > store.MaxV4JobID {
		return MigrationCut{}, nil, errors.Join(ErrMigrationDecision, err)
	}
	for _, key := range [][]byte{reservationKey(id), decisionKey(id), migrationAbortKey(id), CatalogSplitJobKey(id)} {
		if _, err := s.store.GetAt(ctx, key, ts); !errors.Is(err, store.ErrKeyNotFound) {
			return MigrationCut{}, nil, errors.Join(ErrMigrationDecision, err)
		}
	}
	c := MigrationCut{JobID: id, Version: version + 1, Source: CloneRouteDescriptor(active), TargetGroup: target}
	c.Source.State = RouteStateWriteFenced
	raw, err := c.reservation()
	if err != nil {
		return MigrationCut{}, nil, err
	}
	return c, []*store.KVPairMutation{
		{Op: store.OpTypePut, Key: CatalogNextSplitJobIDKey(), Value: EncodeCatalogNextSplitJobID(id + 1)},
		{Op: store.OpTypePut, Key: reservationKey(id), Value: raw},
	}, nil
}

func (c MigrationCut) validReservation() bool {
	return c.JobID != 0 && c.JobID <= store.MaxV4JobID && c.Version != 0 && c.Version < math.MaxUint64 &&
		c.Source.State == RouteStateWriteFenced && !c.Source.StagedVisibilityActive &&
		validateRouteDescriptor(c.Source) == nil && c.TargetGroup != 0 && c.TargetGroup != c.Source.GroupID
}

func (c MigrationCut) valid() bool {
	zero := [sha256.Size]byte{}
	return c.validReservation() &&
		c.FenceTS > c.Source.MinWriteTSExclusive && max(c.FenceTS, c.TargetWatermark) < math.MaxUint64 &&
		c.SourcePrepare != zero && c.TargetPrepare != zero && c.SourcePrepare != c.TargetPrepare
}

func (s MigrationSeal) matches(id uint64) bool {
	return s.BracketID == id && s.Header != ([32]byte{}) && s.Seal != ([32]byte{})
}

// ValidatePublished checks the complete immutable COMMIT before a
// participant can act on it.
func (d MigrationDecision) ValidatePublished() error {
	if d.CommitVersion <= d.Cut.Version {
		return ErrMigrationDecision
	}
	return d.validate()
}

func (d MigrationDecision) validate() error {
	if !d.Cut.valid() {
		return ErrMigrationDecision
	}
	m, err := PlanMigrationV4Manifest(d.Cut.Source.Start, d.Cut.Source.End)
	if err != nil || m.Digest() != d.Manifest {
		return ErrMigrationDecision
	}
	i := 0
	for _, entry := range m.Entries() {
		if entry.Disposition != MigrationV4Export {
			continue
		}
		if i >= len(d.Exports) || !d.Exports[i].matches(entry.BracketID) {
			return ErrMigrationDecision
		}
		i++
	}
	if i != len(d.Exports) {
		return ErrMigrationDecision
	}
	return nil
}

func (d MigrationDecision) encode() ([]byte, error) {
	if err := d.validate(); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(d)
	if err != nil {
		return nil, errors.Wrap(err, "encode V4 decision")
	}
	if len(raw) >= maxOwnershipPartitionManifestBytes {
		return nil, ErrMigrationDecision
	}
	return append([]byte{1}, raw...), nil
}

// MigrationDecisionAt must be read at a catalog applied barrier. Absence
// means undecided, not permission to release either participant's fences.
func (s *CatalogStore) MigrationDecisionAt(ctx context.Context, id, ts uint64) (MigrationDecision, bool, error) {
	if id == 0 || ts == 0 {
		return MigrationDecision{}, false, ErrMigrationDecision
	}
	raw, err := s.store.GetAt(ctx, decisionKey(id), ts)
	if errors.Is(err, store.ErrKeyNotFound) {
		return MigrationDecision{}, false, nil
	}
	if err != nil {
		return MigrationDecision{}, false, errors.Wrap(err, "read V4 decision")
	}
	return decodeDecision(id, raw)
}

// ScanMigrationCommitsAt returns one page of applied COMMITs in job order.
func (s *CatalogStore) ScanMigrationCommitsAt(ctx context.Context, ts, after uint64) ([]MigrationDecision, error) {
	rows, err := s.scanV4JobRows(ctx, catalogV4DecisionPrefix, ts, after)
	if err != nil {
		return nil, err
	}
	decisions := make([]MigrationDecision, 0, len(rows))
	for _, row := range rows {
		id := binary.BigEndian.Uint64(row.Key[len(catalogV4DecisionPrefix):])
		decision, found, err := decodeDecision(id, row.Value)
		if err != nil || !found {
			return nil, errors.Join(ErrMigrationDecision, err)
		}
		decisions = append(decisions, decision)
	}
	return decisions, nil
}

// StageParticipantCommit is called only after protected apply verifies the
// catalog receipt against the participant's terminal record.
func (d MigrationDecision) StageParticipantCommit(ctx context.Context, st store.RaftControlMetadataStore) error {
	if d.CommitVersion <= d.Cut.Version {
		return ErrMigrationDecision
	}
	raw, err := d.encode()
	if err != nil {
		return err
	}
	return errors.WithStack(store.StageParticipantDecision(ctx, st, d.Cut.JobID, raw))
}

func ParticipantCommit(ctx context.Context, st store.RaftControlMetadataStore, id uint64) (MigrationDecision, error) {
	raw, err := store.ParticipantDecision(ctx, st, id)
	if err != nil {
		return MigrationDecision{}, errors.WithStack(err)
	}
	d, _, err := decodeDecision(id, raw)
	return d, err
}

func decodeDecision(id uint64, raw []byte) (MigrationDecision, bool, error) {
	var d MigrationDecision
	if len(raw) < 2 || len(raw) > maxOwnershipPartitionManifestBytes || raw[0] != 1 || json.Unmarshal(raw[1:], &d) != nil {
		return MigrationDecision{}, false, ErrMigrationDecision
	}
	canonical, err := d.encode()
	if err != nil || d.CommitVersion <= d.Cut.Version || d.Cut.JobID != id || !bytes.Equal(raw, canonical) {
		return MigrationDecision{}, false, ErrMigrationDecision
	}
	return d, true, nil
}

func (d MigrationDecision) Target() RouteDescriptor {
	r := CloneRouteDescriptor(d.Cut.Source)
	r.State = RouteStateActive
	r.GroupID = d.Cut.TargetGroup
	r.MinWriteTSExclusive = max(d.Cut.FenceTS, d.Cut.TargetWatermark)
	return r
}

// BuildMigrationCommitAt compares independent terminal records read at
// participant barriers. Submit the entire batch at ts with the catalog
// coordinator. Both participants must remain fenced until local apply.
func (s *CatalogStore) BuildMigrationCommitAt(ctx context.Context, ts uint64, source, target MigrationDecision) ([]*store.KVPairMutation, error) {
	version, err := s.commitBase(ctx, ts, source, target)
	if err != nil {
		return nil, err
	}
	source.CommitVersion, target.CommitVersion = version+1, version+1
	raw, err := source.encode()
	if err != nil {
		return nil, err
	}
	other, err := target.encode()
	if err != nil || !bytes.Equal(raw, other) || !s.AllowsRouteDescriptorV2Writes() {
		return nil, ErrMigrationDecision
	}
	c := source.Cut
	ops, err := s.migrationRouteBatch(ctx, ts, version, c.Source, source.Target())
	if err != nil {
		return nil, err
	}
	return append(ops, &store.KVPairMutation{Op: store.OpTypePut, Key: decisionKey(c.JobID), Value: raw}), nil
}

func (s *CatalogStore) commitBase(ctx context.Context, ts uint64, source, target MigrationDecision) (uint64, error) {
	if source.CommitVersion != 0 || target.CommitVersion != 0 {
		return 0, ErrMigrationDecision
	}
	c := source.Cut
	if err := s.checkMigrationUndecided(ctx, ts, c.JobID); err != nil {
		return 0, err
	}
	if err := s.checkReservation(ctx, c, ts); err != nil {
		return 0, err
	}
	if err := s.sameRouteWrite(ctx, ts, c.Source, reservationKey(c.JobID)); err != nil {
		return 0, err
	}
	v, err := s.versionAt(ctx, ts)
	if err != nil || v < c.Version || v == math.MaxUint64 {
		return 0, errors.Join(ErrMigrationDecision, err)
	}
	return v, nil
}

// Every fence and decision is written atomically with the route. Comparing
// MVCC versions rules out an identical-looking replacement after an ABA.
func (s *CatalogStore) sameRouteWrite(ctx context.Context, ts uint64, r RouteDescriptor, key []byte) error {
	a, err := store.GetVersionAt(ctx, s.store, key, ts)
	if err != nil {
		return errors.Join(ErrMigrationDecision, err)
	}
	b, err := store.GetVersionAt(ctx, s.store, CatalogRouteKey(r.RouteID), ts)
	if err != nil || a.TS == 0 || a.TS != b.TS {
		return errors.Join(ErrMigrationDecision, err)
	}
	return nil
}

func (s *CatalogStore) checkReservation(ctx context.Context, c MigrationCut, ts uint64) error {
	want, err := c.reservation()
	if err != nil {
		return err
	}
	got, err := s.store.GetAt(ctx, reservationKey(c.JobID), ts)
	if err != nil || !bytes.Equal(want, got) {
		return errors.Join(ErrMigrationDecision, err)
	}
	return nil
}

// RecoverMigrationAt returns a reserved cut and no decision before COMMIT.
// Never replay an old decision over a later catalog incarnation.
func (s *CatalogStore) RecoverMigrationAt(ctx context.Context, id, ts uint64) (MigrationCut, *MigrationDecision, error) {
	d, found, err := s.MigrationDecisionAt(ctx, id, ts)
	if err != nil {
		return MigrationCut{}, nil, err
	}
	abort, aborted, err := s.MigrationAbortAt(ctx, id, ts)
	if err != nil {
		return MigrationCut{}, nil, err
	}
	if aborted {
		if found {
			return MigrationCut{}, nil, ErrMigrationDecision
		}
		return abort.Cut, nil, ErrMigrationAborted
	}
	if found {
		return s.recoverCommittedMigration(ctx, ts, d)
	}
	raw, err := s.store.GetAt(ctx, reservationKey(id), ts)
	if err != nil {
		return MigrationCut{}, nil, errors.Join(ErrMigrationDecision, err)
	}
	c, err := decodeReservation(id, raw)
	if err != nil {
		return MigrationCut{}, nil, err
	}
	if err := s.checkCurrentRoute(ctx, ts, c.Source, c.Version); err != nil {
		return MigrationCut{}, nil, err
	}
	return c, nil, s.sameRouteWrite(ctx, ts, c.Source, reservationKey(id))
}

func (s *CatalogStore) recoverCommittedMigration(ctx context.Context, ts uint64, d MigrationDecision) (MigrationCut, *MigrationDecision, error) {
	if err := s.checkReservation(ctx, d.Cut, ts); err != nil {
		return MigrationCut{}, nil, err
	}
	if err := s.checkCurrentRoute(ctx, ts, d.Target(), d.CommitVersion); err != nil {
		return MigrationCut{}, nil, err
	}
	if err := s.sameRouteWrite(ctx, ts, d.Target(), decisionKey(d.Cut.JobID)); err != nil {
		return MigrationCut{}, nil, err
	}
	return d.Cut, &d, nil
}

func decodeReservation(id uint64, raw []byte) (MigrationCut, error) {
	var c MigrationCut
	if len(raw) < 2 || len(raw) > maxOwnershipPartitionManifestBytes || raw[0] != 1 || json.Unmarshal(raw[1:], &c) != nil || c.JobID != id {
		return MigrationCut{}, ErrMigrationDecision
	}
	canonical, err := c.reservation()
	if err != nil || !bytes.Equal(raw, canonical) {
		return MigrationCut{}, ErrMigrationDecision
	}
	return c, nil
}

func (s *CatalogStore) checkCurrentRoute(ctx context.Context, ts uint64, expected RouteDescriptor, version uint64) error {
	v, err := s.versionAt(ctx, ts)
	if err != nil || v < version {
		return errors.Join(ErrMigrationDecision, err)
	}
	current, err := s.store.GetAt(ctx, CatalogRouteKey(expected.RouteID), ts)
	if err != nil {
		return errors.Wrap(err, "read migration route")
	}
	route, err := DecodeRouteDescriptor(current)
	if err != nil || !route.Equal(expected) {
		return ErrMigrationDecision
	}
	return nil
}

func (s *CatalogStore) migrationRouteBatch(ctx context.Context, ts, version uint64, expected, next RouteDescriptor) ([]*store.KVPairMutation, error) {
	key := CatalogRouteKey(expected.RouteID)
	if err := s.checkCurrentRoute(ctx, ts, expected, version); err != nil {
		return nil, err
	}
	encoded, err := EncodeRouteDescriptorForCatalogWrite(next, true)
	if err != nil {
		return nil, err
	}
	delta := CatalogDelta{PreviousVersion: version, Version: version + 1, Mutations: []CatalogRouteMutation{{Op: CatalogMutationUpsert, RouteID: next.RouteID, Route: next}}}
	ops, err := s.BuildDeltaMutationsAt(ctx, ts, delta)
	if err != nil {
		return nil, err
	}
	return append(ops,
		&store.KVPairMutation{Op: store.OpTypePut, Key: key, Value: encoded},
		&store.KVPairMutation{Op: store.OpTypePut, Key: CatalogVersionKey(), Value: EncodeCatalogVersion(delta.Version)}), nil
}

// ReservationDigest identifies the original fenced route and its attempt.
func (c MigrationCut) ReservationDigest() ([sha256.Size]byte, error) {
	raw, err := c.reservation()
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	return sha256.Sum256(raw), nil
}

// V4TerminalDecisionBytes bounds the encoded catalog decisions for this
// reserved range. Fill each seal and participant digest with the longest
// canonical JSON encoding so the result is independent of export contents.
func V4TerminalDecisionBytes(c MigrationCut) (commit, abort int, err error) {
	reservation, err := c.reservation()
	if err != nil {
		return 0, 0, err
	}
	manifest, err := PlanMigrationV4Manifest(c.Source.Start, c.Source.End)
	if err != nil {
		return 0, 0, err
	}
	var digest [32]byte
	for i := range digest {
		digest[i] = 255
	}
	c.SourcePrepare, c.TargetPrepare = digest, digest
	c.SourcePrepare[0]--
	c.FenceTS, c.TargetWatermark = math.MaxUint64-1, math.MaxUint64-1
	d := MigrationDecision{CommitVersion: math.MaxUint64, Cut: c, Manifest: manifest.Digest()}
	for _, entry := range manifest.Entries() {
		if entry.Disposition == MigrationV4Export {
			d.Exports = append(d.Exports, MigrationSeal{BracketID: entry.BracketID, Header: digest, Seal: digest})
		}
	}
	raw, err := d.encode()
	if err != nil {
		return 0, 0, err
	}
	return len(raw), len(reservation) + binary.Size(uint64(0)), nil
}
