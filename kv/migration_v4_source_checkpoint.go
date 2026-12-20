package kv

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/json"
	"math"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
)

type V4SourceExportCheckpoint struct {
	Bracket, Sequence uint64
	Canonical         []byte
	Evidence          store.MigrationV4PageEvidence
	Count             uint64                          `json:",omitempty"`
	StreamState, Seal []byte                          `json:",omitempty"`
	Applied           raftengine.AppliedEntryIdentity `json:",omitzero"`
	Prepared          raftengine.AppliedEntryIdentity `json:",omitzero"`
	StoredDigest      [32]byte                        `json:",omitzero"`
}

func (c *V4SourceExportCheckpoint) valid() bool {
	return c != nil && c.Bracket != 0 && c.Sequence != 0 && len(c.Canonical) != 0 &&
		c.Evidence.Digest == sha256.Sum256(c.Canonical)
}

func (c *V4SourceExportCheckpoint) ValidApplied() bool {
	return c.valid() && validV4SourceApplyIdentity(c.Applied) &&
		validV4SourceApplyIdentity(c.Prepared) && c.Applied.Index > c.Prepared.Index
}

func (c *V4SourceExportCheckpoint) isRequestedPage() bool {
	return c.valid() && c.Count == 0 && len(c.StreamState) == 0 && len(c.Seal) == 0 && c.Applied == (raftengine.AppliedEntryIdentity{}) && c.Prepared == (raftengine.AppliedEntryIdentity{}) && c.StoredDigest == [32]byte{}
}

func CheckV4SourceExportBinding(cut distribution.MigrationCut, watermark uint64, prepared V4SourcePreparation) error {
	reservation, err := cut.ReservationDigest()
	if err != nil || prepared.PrepareEntry.Index == 0 || reservation != prepared.Reservation || watermark != prepared.TargetWatermark {
		return errors.Join(store.ErrMigrationOwnership, err)
	}
	return nil
}

func stageV4SourceExportOpenings(ctx context.Context, st store.RaftControlMetadataStore, cut distribution.MigrationCut,
	plan *V4SourceExportPlan,
) error {
	if !plan.CheckpointRecords {
		return nil
	}
	for _, bracket := range plan.TargetBrackets {
		var header pb.MigrationV4AuthenticatedHeader
		if err := pb.UnmarshalMigrationV4(bracket.Header, &header); err != nil {
			return errors.WithStack(err)
		}
		raw, err := json.Marshal(bracket)
		if err != nil {
			return errors.WithStack(err)
		}
		if err := store.StageV4SourceExportRecord(ctx, st, cut.JobID, header.GetHeader().GetBracketId(), 0, raw); err != nil {
			return errors.WithStack(err)
		}
	}
	return nil
}

// PlanV4SourceExportCheckpoint reads one page of the immutable prepared
// bracket. Its caller must commit the result in the source group's Raft log.
func PlanV4SourceExportCheckpoint(ctx context.Context, st store.MVCCStore, codec v4.Codec,
	cut distribution.MigrationCut, prepared V4SourcePreparation, bracket, sequence uint64,
) (V4SourceExportCheckpoint, error) {
	planner, canPlan := st.(v4ExportPlanner)
	meta, canRead := st.(store.RaftControlMetadataStore)
	if !canPlan || !canRead || codec == nil {
		return V4SourceExportCheckpoint{}, errors.WithStack(store.ErrNotSupported)
	}
	opening, projection, err := readV4SourceOpening(ctx, meta, codec, cut, prepared, bracket)
	if err != nil {
		return V4SourceExportCheckpoint{}, err
	}
	if sequence == 0 || sequence > opening.MaxPages {
		return V4SourceExportCheckpoint{}, errors.WithStack(store.ErrInvalidExportBudget)
	}
	_, prior, err := v4SourceExportPrior(ctx, meta, codec, cut.JobID, bracket, sequence, opening)
	if err != nil {
		return V4SourceExportCheckpoint{}, err
	}
	page, err := planner.PlanV4ExportPage(ctx, codec, projection, prepared.Hold, opening.Profile, sequence, prior)
	if err != nil {
		return V4SourceExportCheckpoint{}, errors.WithStack(err)
	}
	return V4SourceExportCheckpoint{Bracket: bracket, Sequence: sequence, Canonical: page.Canonical, Evidence: page.Evidence}, nil
}

func v4SourceExportPrior(ctx context.Context, st store.RaftControlMetadataStore, codec v4.Codec,
	job, bracket, sequence uint64, opening V4TargetBracket,
) (V4SourceExportCheckpoint, *v4.Cursor, error) {
	if sequence == 1 {
		return V4SourceExportCheckpoint{}, nil, nil
	}
	prior, err := ReadV4SourceExportCheckpoint(ctx, st, job, bracket, sequence-1)
	if errors.Is(err, store.ErrKeyNotFound) {
		return prior, nil, errors.WithStack(store.ErrMigrationOwnership)
	}
	if err != nil {
		return prior, nil, err
	}
	previous, err := decodeV4SourceCheckpoint(codec, &prior, opening)
	if err != nil {
		return prior, nil, errors.New("invalid persisted V4 source page")
	}
	if previous.Terminal {
		return prior, nil, errors.WithStack(store.ErrMigrationOwnership)
	}
	return prior, previous.NextCursor, nil
}

func (f *kvFSM) stageV4SourceExportCheckpoint(ctx context.Context, st v4SourcePrepareStore, c V4SourcePrepareCommand,
	prepared V4SourcePreparation, entry raftengine.AppliedEntryIdentity,
) error {
	request := c.Export
	if f.migrationCodec == nil || prepared.PrepareEntry.Index == 0 {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	prior, err := ReadV4SourceExportCheckpoint(ctx, st, c.Cut.JobID, request.Bracket, request.Sequence)
	if err == nil {
		if sameV4SourceCheckpoint(&prior, request) {
			return nil
		}
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	if !errors.Is(err, store.ErrKeyNotFound) {
		return err
	}
	return f.persistV4SourceExportCheckpoint(ctx, st, c, prepared, entry)
}

func (f *kvFSM) persistV4SourceExportCheckpoint(ctx context.Context, st v4SourcePrepareStore, c V4SourcePrepareCommand,
	prepared V4SourcePreparation, entry raftengine.AppliedEntryIdentity,
) error {
	request := c.Export
	opening, projection, err := readV4SourceOpening(ctx, st, f.migrationCodec, c.Cut, prepared, request.Bracket)
	if err != nil {
		return err
	}
	page, err := decodeV4SourceCheckpoint(f.migrationCodec, request, opening)
	if err != nil {
		return err
	}
	previous, cursor, err := v4SourceExportPrior(ctx, st, f.migrationCodec, c.Cut.JobID, request.Bracket, request.Sequence, opening)
	if err != nil {
		return err
	}
	if !cursor.Equal(page.PriorCursor) || (request.Sequence > 1 && !validV4CheckpointSuccessor(previous, prepared, entry)) {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	if err := store.VerifyV4SourceExportPage(f.migrationCodec, projection, opening.Profile, page, request.Evidence); err != nil {
		return errors.WithStack(err)
	}
	committed, err := extendV4SourceStream(f.migrationCodec, previous, *request, page, projection.Header.PhysicalEnd)
	if err != nil {
		return err
	}
	committed.Applied, committed.Prepared = entry, prepared.PrepareEntry
	return stageV4CheckpointRecords(ctx, st, c.Cut.JobID, committed, page)
}

func stageV4CheckpointRecords(ctx context.Context, st store.RaftControlMetadataStore, job uint64,
	committed V4SourceExportCheckpoint, page *v4.Page,
) error {
	var err error
	committed.StoredDigest, err = committed.storedDigest()
	if err != nil {
		return err
	}
	raw, err := json.Marshal(committed)
	if err != nil {
		return errors.WithStack(err)
	}
	if err := store.StageV4SourceExportRecord(ctx, st, job, committed.Bracket, committed.Sequence, raw); err != nil {
		return errors.WithStack(err)
	}
	if !page.Terminal {
		return nil
	}
	var digests [2 * sha256.Size]byte
	sealDigest := sha256.Sum256(committed.Seal)
	copy(digests[:sha256.Size], page.HeaderDigest)
	copy(digests[sha256.Size:], sealDigest[:])
	return errors.WithStack(store.StageV4SourceTerminal(ctx, st, job, committed.Bracket, digests))
}

func validV4CheckpointSuccessor(previous V4SourceExportCheckpoint, prepared V4SourcePreparation, entry raftengine.AppliedEntryIdentity) bool {
	return previous.Prepared == prepared.PrepareEntry && previous.Applied.Index < entry.Index && previous.Applied.Term <= entry.Term
}

// ReadV4SourceExportOpening resolves the immutable opening after the caller
// has established the source participant's applied barrier.
func ReadV4SourceExportOpening(ctx context.Context, st store.RaftControlMetadataStore, codec v4.Codec,
	cut distribution.MigrationCut, prepared V4SourcePreparation, bracket uint64,
) (V4TargetBracket, error) {
	opening, _, err := readV4SourceOpening(ctx, st, codec, cut, prepared, bracket)
	return opening, err
}

func readV4SourceOpening(ctx context.Context, st store.RaftControlMetadataStore, codec v4.Codec, cut distribution.MigrationCut,
	prepared V4SourcePreparation, bracket uint64,
) (V4TargetBracket, store.MigrationV4BracketProjection, error) {
	var opening V4TargetBracket
	var projection store.MigrationV4BracketProjection
	manifest, err := distribution.PlanMigrationV4Manifest(cut.Source.Start, cut.Source.End)
	if err != nil || manifest.Digest() != prepared.Manifest {
		return opening, projection, errors.Join(store.ErrMigrationOwnership, err)
	}
	opening, entry, err := readV4BoundOpening(ctx, st, cut.JobID, manifest, prepared.ExportPlan, bracket)
	if err != nil {
		return opening, projection, err
	}
	var header v4.AuthenticatedHeader
	if err := codec.DecodeAuthenticatedHeader(opening.Header, &header); err != nil {
		return opening, projection, errors.WithStack(err)
	}
	if header.Header == nil || header.Header.BracketID != bracket {
		return opening, projection, errors.WithStack(store.ErrMigrationOwnership)
	}
	return opening, v4BracketProjection(header.Header, entry), nil
}

func readV4BoundOpening(ctx context.Context, st store.RaftControlMetadataStore, job uint64, manifest distribution.MigrationV4Manifest,
	digest [32]byte, bracket uint64,
) (V4TargetBracket, distribution.MigrationV4ManifestEntry, error) {
	var opening V4TargetBracket
	var selected distribution.MigrationV4ManifestEntry
	var plan []V4TargetBracket
	for _, entry := range manifest.Entries() {
		if entry.Disposition != distribution.MigrationV4Export {
			continue
		}
		raw, err := store.ReadV4SourceExportRecord(ctx, st, job, entry.BracketID, 0)
		if err != nil {
			return opening, selected, errors.WithStack(err)
		}
		var value V4TargetBracket
		if err := json.Unmarshal(raw, &value); err != nil {
			return opening, selected, errors.WithStack(err)
		}
		plan = append(plan, value)
		if entry.BracketID == bracket {
			opening, selected = value, entry
		}
	}
	got, err := v4ExportPlanDigest(plan)
	if err != nil || got != digest || selected.BracketID == 0 {
		return opening, selected, errors.Join(store.ErrMigrationOwnership, err)
	}
	return opening, selected, nil
}

func decodeV4SourceCheckpoint(codec v4.Codec, checkpoint *V4SourceExportCheckpoint, opening V4TargetBracket) (*v4.Page, error) {
	var page v4.Page
	if !checkpoint.valid() || checkpoint.Sequence > opening.MaxPages || len(checkpoint.Canonical) > opening.Profile.Bytes {
		return nil, errors.WithStack(store.ErrInvalidExportBudget)
	}
	if err := codec.DecodePage(checkpoint.Canonical, &page); err != nil || page.Sequence != checkpoint.Sequence ||
		(page.Sequence == opening.MaxPages && !page.Terminal) {
		return nil, errors.Join(store.ErrMigrationOwnership, err)
	}
	return &page, nil
}

func extendV4SourceStream(codec v4.Codec, previous, checkpoint V4SourceExportCheckpoint, page *v4.Page, end []byte) (V4SourceExportCheckpoint, error) {
	stream := sha256.New()
	if page.Sequence != 1 {
		stateReader, ok := stream.(encoding.BinaryUnmarshaler)
		if !ok {
			return checkpoint, errors.New("V4 source digest state cannot be decoded")
		}
		if err := stateReader.UnmarshalBinary(previous.StreamState); err != nil {
			return checkpoint, errors.Wrap(err, "read persisted V4 source stream")
		}
	}
	events, err := codec.EncodeEvents(page.OrderedEvents)
	if err != nil {
		return checkpoint, errors.WithStack(err)
	}
	_, _ = stream.Write(events)
	eventCount := uint64(len(page.OrderedEvents.Events))
	if eventCount > math.MaxUint64-previous.Count {
		return checkpoint, errors.WithStack(store.ErrInvalidExportBudget)
	}
	checkpoint.Count = previous.Count + eventCount
	if page.Terminal {
		seal := &pb.MigrationV4Seal{HeaderDigest: page.HeaderDigest, TerminalSequence: page.Sequence, RangeEnd: end,
			EventCount: checkpoint.Count, StreamDigest: stream.Sum(nil)}
		checkpoint.Seal, err = (proto.MarshalOptions{Deterministic: true}).Marshal(seal)
	} else {
		stateWriter, ok := stream.(encoding.BinaryMarshaler)
		if !ok {
			return checkpoint, errors.New("V4 source digest state cannot be encoded")
		}
		checkpoint.StreamState, err = stateWriter.MarshalBinary()
	}
	return checkpoint, errors.WithStack(err)
}

func ReadV4SourceExportCheckpoint(ctx context.Context, st store.RaftControlMetadataStore, job, bracket, sequence uint64) (V4SourceExportCheckpoint, error) {
	var checkpoint V4SourceExportCheckpoint
	raw, err := store.ReadV4SourceExportRecord(ctx, st, job, bracket, sequence)
	if err != nil {
		return checkpoint, errors.WithStack(err)
	}
	if err := json.Unmarshal(raw, &checkpoint); err != nil {
		return checkpoint, errors.WithStack(err)
	}
	if checkpoint.Bracket != bracket || checkpoint.Sequence != sequence || !checkpoint.validStored() {
		return checkpoint, errors.New("invalid persisted V4 source checkpoint")
	}
	return checkpoint, nil
}

func (c V4SourceExportCheckpoint) storedDigest() ([32]byte, error) {
	c.StoredDigest = [32]byte{}
	raw, err := json.Marshal(c)
	if err != nil {
		return [32]byte{}, errors.WithStack(err)
	}
	return sha256.Sum256(raw), nil
}

func (c V4SourceExportCheckpoint) validStored() bool {
	digest, err := c.storedDigest()
	return err == nil && digest == c.StoredDigest && c.ValidApplied() &&
		(len(c.StreamState) == 0) != (len(c.Seal) == 0)
}

func replayV4ExportCheckpoint(ctx context.Context, st store.RaftControlMetadataStore, c V4SourcePrepareCommand,
	prepared V4SourcePreparation, entry raftengine.AppliedEntryIdentity,
) (error, error) {
	if CheckV4SourceExportBinding(c.Cut, c.TargetWatermark, prepared) != nil {
		return errV4SourcePrepareReplay, nil
	}
	request := c.Export
	prior, err := ReadV4SourceExportCheckpoint(ctx, st, c.Cut.JobID, request.Bracket, request.Sequence)
	switch {
	case err == nil && (prior.Applied == entry || prior.Applied.Index < entry.Index) && sameV4SourceCheckpoint(&prior, request):
		return nil, nil
	case err != nil && !errors.Is(err, store.ErrKeyNotFound):
		return nil, err
	default:
		return errV4SourcePrepareReplay, nil
	}
}

func sameV4SourceCheckpoint(a, b *V4SourceExportCheckpoint) bool {
	persisted := *a
	persisted.Count, persisted.StreamState, persisted.Seal = 0, nil, nil
	persisted.StoredDigest = [32]byte{}
	persisted.Applied, persisted.Prepared = raftengine.AppliedEntryIdentity{}, raftengine.AppliedEntryIdentity{}
	first, err := json.Marshal(persisted)
	if err != nil {
		return false
	}
	second, err := json.Marshal(b)
	return err == nil && bytes.Equal(first, second)
}
