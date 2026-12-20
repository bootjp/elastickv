package kv

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
)

// MigrationV4HistoryProbe binds the complete read to the protected session.
// The old generic migration probe remains available for legacy callers.
func MigrationV4HistoryProbe(req *pb.ProbeMigrationStateRequest, group uint64) (store.MVCCHistoryHold, [32]byte, error) {
	var hold store.MVCCHistoryHold
	if req == nil || len(req.GetMvccHistoryHold()) > 1<<20 {
		return hold, [32]byte{}, errors.WithStack(ErrInvalidRequest)
	}
	expected := &pb.ProbeMigrationStateRequest{
		JobId: req.GetJobId(), Kind: pb.MigrationStateProbeKind_MIGRATION_STATE_PROBE_KIND_MVCC_HISTORY_HOLD,
		MvccHistoryHold: req.GetMvccHistoryHold(), ReadDrainMinTs: req.GetReadDrainMinTs(),
	}
	if !proto.Equal(req, expected) || json.Unmarshal(expected.MvccHistoryHold, &hold) != nil {
		return hold, [32]byte{}, errors.WithStack(ErrInvalidRequest)
	}
	canonical, err := json.Marshal(hold)
	if err != nil || !bytes.Equal(canonical, expected.MvccHistoryHold) {
		return hold, [32]byte{}, errors.Join(ErrInvalidRequest, err)
	}
	if !validV4HistoryProbeHold(hold, expected, group) {
		return hold, [32]byte{}, errors.WithStack(ErrInvalidRequest)
	}
	wire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(expected)
	if err != nil {
		return hold, [32]byte{}, errors.WithStack(err)
	}
	return hold, sha256.Sum256(append([]byte("elastickv/migration/v4/history-probe\x00"), wire...)), nil
}

func validV4HistoryProbeHold(hold store.MVCCHistoryHold, req *pb.ProbeMigrationStateRequest, group uint64) bool {
	return group != 0 && hold.Source.SourceGroupID == group && hold.Source.JobID != 0 &&
		hold.Source.JobID == req.GetJobId() && hold.ConfigurationIndex != 0 &&
		hold.PrepareIndex > hold.ConfigurationIndex &&
		(req.GetReadDrainMinTs() == 0 || req.GetReadDrainMinTs() == hold.Floor)
}
