package etcd

import (
	"context"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
)

// MVCCProtectedBaseline is authority to extend a specific protected WAL. Only
// verification of the accepted manifest and its original backup can mint it.
type MVCCProtectedBaseline struct {
	identity WALIdentity
}

// MVCCProtectedLearnerBaseline binds a new learner to the accepted group's
// signed baseline. It carries no authority to migrate an existing replica.
type MVCCProtectedLearnerBaseline struct {
	identity WALIdentity
	floor    raftbootstrap.Floor
	member   raftbootstrap.Member
}

func VerifyMVCCProtectedLearnerBaseline(intent raftbootstrap.Intent, manifest raftbootstrap.BaselineManifest,
	member raftbootstrap.Member,
) (MVCCProtectedLearnerBaseline, error) {
	var result MVCCProtectedLearnerBaseline
	if _, err := raftbootstrap.MarshalIntent(intent); err != nil {
		return result, errors.WithStack(err)
	}
	if !isProtectedLearnerDestination(intent, member) {
		return result, errors.New("protected learner requires an activated accepted baseline")
	}
	for _, original := range intent.Baseline.Members {
		if original.ID == member.ID {
			return result, errors.New("protected learner cannot reuse a baseline member ID")
		}
	}
	expected := manifest.BaselineContext
	expected.Identity, expected.Configuration, expected.Minimum = intent.Identity, intent.Baseline, intent.Minimum
	if err := raftbootstrap.VerifyBaselineManifest(manifest, expected); err != nil {
		return result, errors.WithStack(err)
	}
	digest, err := raftbootstrap.BaselineManifestDigest(manifest)
	if err != nil {
		return result, errors.WithStack(err)
	}
	identity, err := baselineDestinationIdentity(OfflineBaselineOptions{Expected: expected, MemberID: member.ID}, digest)
	if err != nil {
		return result, err
	}
	return MVCCProtectedLearnerBaseline{identity: *identity, floor: intent.Floor, member: member}, nil
}

func isProtectedLearnerDestination(intent raftbootstrap.Intent, member raftbootstrap.Member) bool {
	return intent.BaselineKind == raftbootstrap.Accepted && intent.Floor.ActivationIndex != 0 &&
		member.ID != 0 && member.Address != "" && member.PublicKeyDigest != [32]byte{}
}

// ProtectedLearnerIdentity authenticates the offline enrollment against the
// independently verified group baseline and current durable protection floor.
func (r *MVCCRecovery) ProtectedLearnerIdentity(baseline MVCCProtectedLearnerBaseline) (WALIdentity, error) {
	p := r.journal.certificate.receipt
	if !r.HasLearnerEnrollment() || baseline.identity == (WALIdentity{}) || p.Protected != baseline.identity || p.LearnerMember != baseline.member ||
		p.LearnerFloor.ActivationIndex != baseline.floor.ActivationIndex || p.LearnerFloor.Generation > baseline.floor.Generation {
		return WALIdentity{}, errors.New("learner enrollment does not match the accepted protected baseline and floor")
	}
	return p.Protected, nil
}

func (b MVCCProtectedBaseline) Identity() WALIdentity { return b.identity }

func VerifyMVCCProtectedBaseline(ctx context.Context, dir string, owner *RaftDirectoryOwnership,
	expected raftbootstrap.BaselineContext, manifest raftbootstrap.BaselineManifest, member uint64,
) (MVCCProtectedBaseline, error) {
	if owner == nil {
		return MVCCProtectedBaseline{}, errors.New("protected MVCC migration requires exclusive Raft directory ownership")
	}
	if err := owner.verify(dir); err != nil {
		return MVCCProtectedBaseline{}, err
	}
	if err := raftbootstrap.VerifyBaselineManifest(manifest, expected); err != nil {
		return MVCCProtectedBaseline{}, errors.WithStack(err)
	}
	options := OfflineBaselineOptions{DataDir: dir, Expected: expected, MemberID: member}
	paths := baselineMigrationPaths(options)
	journal, err := readBaselineJournal(paths.Directory)
	if err != nil {
		return MVCCProtectedBaseline{}, err
	}
	hash, err := raftbootstrap.BaselineManifestDigest(manifest)
	if err != nil {
		return MVCCProtectedBaseline{}, errors.WithStack(err)
	}
	if journal.phase != baselineBound || journal.manifest != hash {
		return MVCCProtectedBaseline{}, errors.New("protected MVCC source differs from the accepted baseline")
	}
	if err := verifyCompleteBaselineBackup(ctx, options, manifest, paths, journal); err != nil {
		return MVCCProtectedBaseline{}, err
	}
	identity, err := baselineDestinationIdentity(options, hash)
	if err != nil {
		return MVCCProtectedBaseline{}, err
	}
	return MVCCProtectedBaseline{identity: *identity}, nil
}

func (r *MVCCRecovery) VerifyProtectedBaseline(baseline MVCCProtectedBaseline) error {
	if r.HasLearnerEnrollment() || baseline.identity.PreparationDigest == [32]byte{} || r.journal.certificate.receipt.Protected != baseline.identity {
		return errors.New("MVCC recovery was not provisioned for this accepted protected baseline")
	}
	return nil
}

func ProvisionProtectedMVCCRecovery(ctx context.Context, dir, provisionDir string, owner *RaftDirectoryOwnership,
	baseline MVCCProtectedBaseline, activation raftengine.AppliedEntryIdentity, encryption MVCCRecoveryEncryption,
) error {
	id := baseline.identity
	if id.PreparationDigest == [32]byte{} || id.NodeID == 0 {
		return errors.New("protected MVCC recovery requires a verified baseline archive")
	}
	recovery, err := OpenMVCCRecovery(dir, provisionDir, id.Identity.Group, id.NodeID, owner)
	if err != nil {
		return err
	}
	if recovery != nil {
		if err := recovery.VerifyProtectedBaseline(baseline); err != nil {
			return err
		}
		cut := recovery.journal.certificate.receipt.Boundary.Commit
		if _, err := recovery.VerifyProvisionedCut(ctx, encryption, id.Identity.Group, activation, cut, id.Identity.Cluster); err != nil {
			return err
		}
		// A previous attempt may have renamed the receipt before syncing its directory.
		return syncDir(filepath.Dir(recovery.journal.introduction.path))
	}
	return provisionMVCCRecovery(ctx, dir, provisionDir, owner, id.Identity.Group, id.NodeID, id.Identity.Cluster, activation, encryption, &id)
}
