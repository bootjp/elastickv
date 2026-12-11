package raftbootstrap

import (
	"bytes"
	"slices"
)

const kvCheckpointDomain = "elastickv/kv-checkpoint/v1\x00"

// The four role lists use the order and counted big-endian uint64 format of
// encodeConfiguration. Membership overlap across joint voter sets is valid.
func checkpointRoleSets(state *ConfState) [4]*[]uint64 {
	return [4]*[]uint64{&state.Voters, &state.VotersOutgoing, &state.Learners, &state.LearnersNext}
}

func (s KVCheckpointStatement) validMetadata() bool {
	return s.Identity.Cluster != (UUID{}) && s.VerifiedBaseID != (Digest{}) &&
		s.SourceMemberID != 0 && s.SourceKeyID != (Digest{}) && s.SlotTerm != 0 &&
		s.ConfigurationIndex > 0 && s.ConfigurationIndex <= s.CutIndex && s.PayloadLength > 0
}

func (s *KVCheckpointStatement) canonicalizeRoles() error {
	if _, err := configurationEncodedSize(Configuration{State: s.ConfState}); err != nil {
		return err
	}
	for _, ids := range checkpointRoleSets(&s.ConfState) {
		*ids = slices.Clone(*ids)
		slices.Sort(*ids)
		if err := validateIDs(*ids); err != nil {
			return err
		}
	}
	if err := validateRoles(s.ConfState); err != nil {
		return err
	}
	if !containsID(s.ConfState.Voters, s.SourceMemberID) && !containsID(s.ConfState.VotersOutgoing, s.SourceMemberID) &&
		!containsID(s.ConfState.Learners, s.SourceMemberID) {
		return ErrInvalid
	}

	return nil
}

func (s KVCheckpointStatement) marshalPrefix() ([]byte, error) {
	if !s.validMetadata() {
		return nil, ErrInvalid
	}
	if err := s.canonicalizeRoles(); err != nil {
		return nil, err
	}
	w := &encoder{limit: MaxFileSize - checksumSize}
	w.appendString(kvCheckpointDomain)
	w.fixed(s.Identity)
	w.fixed(s.VerifiedBaseID)
	w.fixed(s.SourceMemberID)
	w.fixed(s.SourceKeyID)
	w.fixed(s.CutIndex)
	w.fixed(s.SlotTerm)
	w.fixed(s.ConfigurationIndex)
	w.fixed(s.ConfState.AutoLeave)
	for _, ids := range checkpointRoleSets(&s.ConfState) {
		w.length(len(*ids))
		w.fixed(*ids)
	}
	w.fixed(s.PayloadLength)
	return w.Bytes(), w.err
}

// MarshalKVCheckpointStatement returns the domain-separated signing bytes.
// It canonicalizes in-memory role ordering without modifying the caller's cut.
func MarshalKVCheckpointStatement(s KVCheckpointStatement) ([]byte, error) {
	prefix, err := s.marshalPrefix()
	if err != nil {
		return nil, err
	}
	return append(prefix, s.PayloadSHA256[:]...), nil
}

// ParseKVCheckpointStatement checks syntax and canonical encoding. Its
// returned fields are untrusted until VerifyKVCheckpoint succeeds.
func ParseKVCheckpointStatement(raw []byte) (KVCheckpointStatement, error) {
	if len(raw) > MaxFileSize || !bytes.HasPrefix(raw, []byte(kvCheckpointDomain)) {
		return KVCheckpointStatement{}, ErrInvalid
	}
	r := &decoder{Reader: bytes.NewReader(raw[len(kvCheckpointDomain):])}
	var s KVCheckpointStatement
	r.fixed(&s.Identity)
	r.fixed(&s.VerifiedBaseID)
	r.fixed(&s.SourceMemberID)
	r.fixed(&s.SourceKeyID)
	r.fixed(&s.CutIndex)
	r.fixed(&s.SlotTerm)
	r.fixed(&s.ConfigurationIndex)
	r.fixed(&s.ConfState.AutoLeave)
	for _, ids := range checkpointRoleSets(&s.ConfState) {
		n := r.count(memberIDSize)
		if n > 0 {
			*ids = make([]uint64, n)
			r.fixed(*ids)
		}
	}
	r.fixed(&s.PayloadLength)
	r.fixed(&s.PayloadSHA256)
	if r.err != nil || r.Len() != 0 {
		return KVCheckpointStatement{}, ErrInvalid
	}
	canonical, err := MarshalKVCheckpointStatement(s)
	if err != nil || !bytes.Equal(raw, canonical) {
		return KVCheckpointStatement{}, ErrInvalid
	}
	return s, nil
}
