package server

import (
	"context"
	"crypto"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const mvccProtectedBaselineDirEnv = "ELASTICKV_MVCC_PROTECTED_BASELINE_DIR"

type protectedMVCCStartup struct {
	archive etcd.MVCCProtectedBaseline
	option  store.PebbleStoreOption
}

func loadProtectedMVCCStartup(ctx context.Context, spec *clusterbootstrap.GroupBootstrapSpec,
	owner *etcd.RaftDirectoryOwnership,
) (*protectedMVCCStartup, error) {
	manifest, err := loadProtectedMVCCBaseline(spec)
	if err != nil {
		return nil, err
	}
	expected := manifest.BaselineContext
	expected.Identity = spec.Intent.Identity
	expected.Configuration = spec.Intent.Baseline
	expected.Minimum = spec.Intent.Minimum
	archive, err := etcd.VerifyMVCCProtectedBaseline(ctx, spec.Dir, owner, expected, manifest, spec.Config.Local.Member)
	if err != nil {
		return nil, errors.Wrap(err, "verify the original signed protected baseline and backup")
	}
	if spec.Config.ServerTLS == nil || len(spec.Config.ServerTLS.Certificates) != 1 {
		return nil, errors.New("protected MVCC migration requires the local bootstrap certificate")
	}
	signer, ok := spec.Config.ServerTLS.Certificates[0].PrivateKey.(crypto.Signer)
	if !ok {
		return nil, errors.New("protected MVCC migration requires its pinned local bootstrap signer")
	}
	scope := store.ProtectedMVCCMigrationScope{Identity: expected.Identity, Replica: spec.Config.Local.Member,
		SignerPin: spec.Config.Local.Key, BaselineManifest: archive.Identity().PreparationDigest,
		BaselineData: manifest.DataDigest, BaselineCommit: manifest.CommitIndex}
	return &protectedMVCCStartup{archive: archive, option: store.WithProtectedMVCCMigration(scope, signer)}, nil
}

func loadProtectedMVCCLearnerBaseline(spec *clusterbootstrap.GroupBootstrapSpec) (etcd.MVCCProtectedLearnerBaseline, error) {
	manifest, err := loadProtectedMVCCBaseline(spec)
	if err != nil {
		return etcd.MVCCProtectedLearnerBaseline{}, err
	}
	local := spec.Config.Local
	baseline, err := etcd.VerifyMVCCProtectedLearnerBaseline(spec.Intent, manifest,
		raftbootstrap.Member{ID: local.Member, Address: local.Address, PublicKeyDigest: local.Key})
	return baseline, errors.WithStack(err)
}

func loadProtectedMVCCBaseline(spec *clusterbootstrap.GroupBootstrapSpec) (raftbootstrap.BaselineManifest, error) {
	if spec == nil || spec.Config == nil || spec.Intent.Floor.ActivationIndex == 0 ||
		spec.Intent.BaselineKind != raftbootstrap.Accepted {
		return raftbootstrap.BaselineManifest{}, errors.New("protected MVCC startup requires an activated independently accepted baseline")
	}
	dir := os.Getenv(mvccProtectedBaselineDirEnv)
	if !filepath.IsAbs(dir) {
		return raftbootstrap.BaselineManifest{}, errors.New("protected MVCC startup requires an absolute baseline manifest directory")
	}
	return readMVCCProtectedBaseline(filepath.Join(dir, fmt.Sprintf("group-%d.baseline", spec.Intent.Identity.Group)))
}

func readMVCCProtectedBaseline(path string) (raftbootstrap.BaselineManifest, error) {
	file, err := atomicdir.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return raftbootstrap.BaselineManifest{}, errors.WithStack(err)
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, raftbootstrap.MaxFileSize+1))
	if err != nil {
		return raftbootstrap.BaselineManifest{}, errors.WithStack(err)
	}
	manifest, err := raftbootstrap.ParseBaselineManifest(raw)
	return manifest, errors.WithStack(err)
}
