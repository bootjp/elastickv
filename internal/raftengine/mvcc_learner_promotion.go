package raftengine

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"slices"
)

// MVCCLearnerPromotionTransition is derived from the native configuration
// immediately before and after applying a committed promotion entry.
type MVCCLearnerPromotionTransition struct {
	Peer, PredecessorIndex uint64
	PredecessorDigest      [32]byte
	SuccessorDigest        [32]byte
	PredecessorVoters      []uint64
}

// MVCCLearnerPromotionReceipt is replicated control metadata. Only voters in
// this predecessor roster may attest to the committed transition.
type MVCCLearnerPromotionReceipt struct {
	MVCCLearnerPromotionTransition
	Add, Promotion AppliedEntryIdentity
	Participation  [32]byte
	Voters         map[uint64][32]byte
}

// MVCCLearnerConfiguration distinguishes the successor roster from learners
// whose first membership was established by this particular entry.
type MVCCLearnerConfiguration struct {
	Learners, Added []uint64
	Promotion       *MVCCLearnerPromotionTransition
}

type MVCCLearnerPromotionStateMachine interface {
	RecordAppliedMVCCConfiguration(index uint64, members []uint64, change MVCCLearnerConfiguration) error
	MVCCLearnerAddIdentity(context.Context, uint64) (AppliedEntryIdentity, bool, error)
	MVCCLearnerPromotionReceipt(context.Context, uint64) (MVCCLearnerPromotionReceipt, bool, error)
}

func MVCCPromotionConfigurationDigest(configuration NativeConfiguration) [32]byte {
	data := []byte("elastickv/mvcc/promotion-configuration/v1\x00")
	for _, ids := range [][]uint64{configuration.Voters, configuration.VotersOutgoing, configuration.Learners, configuration.LearnersNext} {
		ids = slices.Clone(ids)
		slices.Sort(ids)
		data = binary.BigEndian.AppendUint64(data, uint64(len(ids)))
		for _, id := range ids {
			data = binary.BigEndian.AppendUint64(data, id)
		}
	}
	if configuration.AutoLeave {
		data = append(data, 1)
	} else {
		data = append(data, 0)
	}
	return sha256.Sum256(data)
}
