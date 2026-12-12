package server

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/cockroachdb/errors"
)

const (
	mvccRaftPeerAuthEnv      = "ELASTICKV_MVCC_RAFT_PEER_AUTH"
	mvccLearnerDirectoryMode = 0o700
)

func loadMVCCRaftPeerAuthentication(trust *mvccActivationTrust, group, member uint64) (*etcd.MVCCPeerAuthentication, error) {
	if os.Getenv(mvccRaftPeerAuthEnv) != "1" {
		return nil, nil
	}
	if trust == nil {
		return nil, fmt.Errorf("MVCC Raft peer authentication requires activation trust for group %d", group)
	}
	dir := os.Getenv(mvccLearnerSigningDirEnv)
	if !filepath.IsAbs(dir) {
		return nil, errors.New("MVCC peer signing directory must be absolute")
	}
	key, err := readMVCCActivationSigningKey(filepath.Join(dir, fmt.Sprintf("group-%d.pem", group)))
	if err != nil {
		return nil, err
	}
	authentication, err := etcd.NewMVCCPeerAuthentication(group, trust.Lineage, member, key, trust.Members)
	return authentication, errors.WithStack(err)
}

type mvccLearnerEnrollment = raftengine.MVCCLearnerEnrollment

func dispatchMVCCLearnerProvision(args []string, diagnostics io.Writer) (err error) {
	flags := flag.NewFlagSet("provision-mvcc-learner", flag.ContinueOnError)
	flags.SetOutput(diagnostics)
	dir := flags.String("raft-data-dir", "", "Fresh local Raft group directory for the learner")
	provision := flags.String("provision-dir", "", "Private destination directory outside the Raft data volume")
	id := flags.String("raft-id", "", "Replica's configured Raft ID")
	path := flags.String("enrollment-file", "", "Administrator-provisioned committed activation and learner participation")
	protectedPeers := flags.String("protected-peer-config-dir", "", "Protected peer configuration directory for an accepted local intent")
	raftAddress := flags.String("raft-address", "", "Configured local Raft address for the protected learner")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return errors.WithStack(err)
	}
	if flags.NArg() != 0 || !hasMVCCLearnerProvisionArguments(*dir, *provision, *id, *path) {
		return errors.New("provision-mvcc-learner requires a new target, provision directory, Raft ID and enrollment")
	}
	if (*protectedPeers == "") != (*raftAddress == "") {
		return errors.New("protected learner provisioning requires both its peer configuration directory and configured Raft address")
	}
	enrollment, err := readMVCCLearnerEnrollment(*path)
	if err != nil {
		return err
	}
	if err := verifyMVCCLearnerEnrollment(*id, enrollment); err != nil {
		return err
	}
	return provisionMVCCLearnerEnrollment(*dir, *provision, *id, *raftAddress, *protectedPeers, enrollment)
}

func hasMVCCLearnerProvisionArguments(dir, provision, id, path string) bool {
	return dir != "" && provision != "" && id != "" && path != ""
}

func readMVCCLearnerEnrollment(path string) (_ mvccLearnerEnrollment, err error) {
	var enrollment mvccLearnerEnrollment
	file, err := os.Open(path)
	if err != nil {
		return enrollment, errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	decoder := json.NewDecoder(io.LimitReader(file, maxMVCCActivationArtifactBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&enrollment); err != nil {
		return enrollment, errors.WithStack(err)
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		return enrollment, errors.New("learner enrollment must contain one JSON object")
	}
	return enrollment, nil
}

func verifyMVCCLearnerEnrollment(id string, enrollment mvccLearnerEnrollment) error {
	peer := raftengine.DeriveNodeID(id)
	if enrollment.Request.Peer != peer {
		return errors.New("learner enrollment identifies a different replica")
	}
	trust, err := loadMVCCActivationTrust(os.Getenv(mvccActivationDirEnv), enrollment.Request.Group)
	if err != nil {
		return err
	}
	if trust == nil || trust.Lineage != enrollment.Request.Lineage {
		return errors.New("learner enrollment does not match configured MVCC lineage")
	}
	if auth, err := loadMVCCRaftPeerAuthentication(trust, enrollment.Request.Group, peer); err != nil || auth == nil {
		return errors.Join(errors.New("learner enrollment requires the pinned local Raft signing key"), err)
	}
	for _, voter := range enrollment.Voters {
		if _, ok := trust.Members[voter]; !ok {
			return errors.New("initial learner voter has no independent Raft signing key")
		}
	}
	return nil
}

func provisionMVCCLearnerEnrollment(dir, provision, id, raftAddress, protectedPeers string, enrollment mvccLearnerEnrollment) (err error) {
	if err := os.MkdirAll(dir, mvccLearnerDirectoryMode); err != nil {
		return errors.WithStack(err)
	}
	owner, err := etcd.AcquireRaftDirectoryOwnership(dir)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, owner.Close()) }()
	if protectedPeers != "" {
		return provisionProtectedLearner(dir, provision, id, raftAddress, protectedPeers, owner, enrollment)
	}
	return errors.WithStack(etcd.ProvisionMVCCLearner(context.Background(), dir, provision, owner, enrollment))
}

func provisionProtectedLearner(dir, provision, id, raftAddress, protectedPeers string, owner *etcd.RaftDirectoryOwnership, enrollment mvccLearnerEnrollment) error {
	spec, err := clusterbootstrap.LoadGroupBootstrapSpec(id,
		noderuntime.GroupSpec{ID: enrollment.Request.Group, Address: raftAddress}, dir, protectedPeers)
	if err != nil {
		return errors.WithStack(err)
	}
	baseline, err := loadProtectedMVCCLearnerBaseline(spec)
	if err != nil {
		return err
	}
	return errors.WithStack(etcd.ProvisionProtectedMVCCLearner(context.Background(), dir, provision, owner, enrollment.Request,
		enrollment.Activation, enrollment.SenderGenerations, baseline))
}
