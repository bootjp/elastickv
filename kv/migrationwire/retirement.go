package migrationwire

import (
	"bytes"

	pb "github.com/bootjp/elastickv/proto"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
)

func DecodeRetirementReference(raw []byte) (*v4.RetirementReference, error) {
	var req pb.MigrationV4RetireSourceBracketRequest
	if err := pb.UnmarshalMigrationV4(raw, &req); err != nil {
		return nil, errors.WithStack(err)
	}
	return &v4.RetirementReference{SourceGroupID: req.SourceGroupId, JobID: req.JobId,
		BracketID: req.BracketId, SourceLineage: req.SourceLineage, Canonical: bytes.Clone(raw)}, nil
}
