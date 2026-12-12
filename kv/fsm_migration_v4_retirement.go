package kv

import (
	"context"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv/migrationwire"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
)

const retireV4SourceBracketVersion byte = 1

func MarshalRetireV4SourceBracket(req *pb.MigrationV4RetireSourceBracketRequest) ([]byte, error) {
	if proto.Size(req) > pb.MaxMigrationV4RetirementBytes {
		return nil, errors.New("oversized migration v4 retirement")
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(req)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if err := pb.UnmarshalMigrationV4(raw, new(pb.MigrationV4RetireSourceBracketRequest)); err != nil {
		return nil, errors.WithStack(err)
	}
	return append([]byte{raftengine.RetireV4SourceBracketOpcode, retireV4SourceBracketVersion}, raw...), nil
}

// StageV4SourceRetirement decodes the original Raft payload before entering storage.
func StageV4SourceRetirement(ctx context.Context, index, group uint64, raw []byte) (*pb.MigrationV4RetireSourceBracketResult, bool, error) {
	ref, err := migrationwire.DecodeRetirementReference(raw)
	if err != nil {
		return nil, false, errors.WithStack(err)
	}
	result, conflict, err := store.StageV4SourceRetirement(ctx, index, group, ref)
	if err != nil || conflict {
		return nil, conflict, errors.WithStack(err)
	}
	return &pb.MigrationV4RetireSourceBracketResult{RetirementId: result.RetirementID, Epoch: result.Epoch}, false, nil
}

func (f *kvFSM) applyV4SourceRetirement(ctx context.Context, payload []byte) any {
	if len(payload) == 0 || payload[0] != retireV4SourceBracketVersion {
		return haltErr(errors.New("unsupported migration v4 source retirement version"))
	}
	api, ok := f.store.(store.RaftEntryApplier)
	if !ok || f.pendingApplyIdx == 0 {
		return haltErr(store.ErrRaftControlScopeRequired)
	}
	var result *pb.MigrationV4RetireSourceBracketResult
	var conflict bool
	err := api.ApplyRaftEntry(ctx, f.pendingApplyIdx, func(entry context.Context) error {
		var err error
		result, conflict, err = StageV4SourceRetirement(entry, f.pendingApplyIdx, f.shardGroupID, payload[1:])
		return errors.WithStack(err)
	})
	if err != nil {
		return haltErr(err)
	}
	if conflict {
		return store.ErrVersionRetirementConflict
	}
	return result
}
