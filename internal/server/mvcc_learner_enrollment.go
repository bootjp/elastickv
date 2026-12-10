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

const mvccRaftPeerAuthEnv = "ELASTICKV_MVCC_RAFT_PEER_AUTH"

func loadMVCCRaftPeerAuthentication(trust *mvccActivationTrust, group, member uint64) (*etcd.MVCCPeerAuthentication, error) {
	if os.Getenv(mvccRaftPeerAuthEnv) != "1" || trust == nil {
		return nil, nil
	}
	dir := os.Getenv(mvccLearnerSigningDirEnv)
	if !filepath.IsAbs(dir) {
		return nil, errors.New("MVCC peer signing directory must be absolute")
	}
	key, err := readMVCCActivationSigningKey(filepath.Join(dir, fmt.Sprintf("group-%d.pem", group)))
	if err != nil {
		return nil, err
	}
	return etcd.NewMVCCPeerAuthentication(group, trust.Lineage, member, key, trust.Members)
}

type mvccLearnerEnrollment struct {
	Request           raftengine.LearnerSnapshotRequest
	Activation        raftengine.AppliedEntryIdentity
	SenderGenerations map[uint64][32]byte
}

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
	if *dir == "" || *provision == "" || *id == "" || *path == "" || flags.NArg() != 0 {
		return errors.New("provision-mvcc-learner requires a new target, provision directory, Raft ID and enrollment")
	}
	if (*protectedPeers == "") != (*raftAddress == "") {
		return errors.New("protected learner provisioning requires both its peer configuration directory and configured Raft address")
	}
	var enrollment mvccLearnerEnrollment
	file, err := os.Open(*path)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	decoder := json.NewDecoder(io.LimitReader(file, maxMVCCActivationArtifactBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&enrollment); err != nil {
		return errors.WithStack(err)
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		return errors.New("learner enrollment must contain one JSON object")
	}
	peer := raftengine.DeriveNodeID(*id)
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
	if err := os.MkdirAll(*dir, 0o700); err != nil {
		return errors.WithStack(err)
	}
	owner, err := etcd.AcquireRaftDirectoryOwnership(*dir)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, owner.Close()) }()
	if *protectedPeers != "" {
		spec, err := clusterbootstrap.LoadGroupBootstrapSpec(*id,
			noderuntime.GroupSpec{ID: enrollment.Request.Group, Address: *raftAddress}, *dir, *protectedPeers)
		if err != nil {
			return err
		}
		baseline, err := loadProtectedMVCCLearnerBaseline(spec)
		if err != nil {
			return err
		}
		return etcd.ProvisionProtectedMVCCLearner(context.Background(), *dir, *provision, owner, enrollment.Request,
			enrollment.Activation, enrollment.SenderGenerations, baseline)
	}
	return etcd.ProvisionMVCCLearner(context.Background(), *dir, *provision, owner, enrollment.Request, enrollment.Activation, enrollment.SenderGenerations)
}
