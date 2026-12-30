package kv

import (
	"bytes"
	"context"
	"encoding/binary"
	"log/slog"
	"math"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// GroupFormatProbe checks the advertised group and native member, including
// learners. Both optional formats use exactly the local required wire mode.
type GroupFormatProbe func(ctx context.Context, address string, group, member uint64) error

type activationProofKey string

type groupFormat struct {
	key      []byte
	frame    string
	parse    func([]byte) (uint64, bool)
	inactive error
	required func(*ShardGroup) bool
}

func (c groupFormat) marker(group uint64, n raftengine.NativeConfiguration) []byte {
	v4 := attemptMarker(group, n)
	if len(v4) < 2 || group == 0 {
		return nil
	}
	header := binary.BigEndian.AppendUint64([]byte(c.frame), group)
	return append(header, v4[1:]...)
}

// An apply checks only durable state that preceded this entry. Admission
// additionally requires a certificate for the current native configuration.
func (c groupFormat) require(ctx context.Context, st store.MVCCStore, group uint64, n *raftengine.NativeConfiguration) error {
	value, err := c.read(ctx, st, group)
	if err != nil {
		return err
	}
	if value == nil || (n != nil && !bytes.Equal(value, c.marker(group, *n))) {
		return c.inactive
	}
	return nil
}

func (c groupFormat) read(ctx context.Context, st store.MVCCStore, group uint64) ([]byte, error) {
	key := c.key
	value, err := st.GetAt(store.WithInternalControlRead(ctx, key), key, math.MaxUint64)
	if errors.Is(err, store.ErrKeyNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.WithStack(err)
	}
	owner, ok := c.parse(value)
	if !ok || owner != group {
		return nil, errors.WithStack(ErrTxnInvalidMeta)
	}
	return value, nil
}

func (c groupFormat) validateRecovery(f *kvFSM, group uint64, required bool) error {
	err := c.require(context.Background(), f.store, group, nil)
	if errors.Is(err, c.inactive) {
		return nil
	}
	if err != nil || !required || f.shardGroupID != group {
		return errors.Join(c.inactive, err)
	}
	return nil
}

func (c groupFormat) applyMarker(ctx context.Context, f *kvFSM, data []byte) any {
	writer, ok := f.store.(store.ReplicatedControlStore)
	group, valid := c.parse(data)
	if !ok || !valid || group != f.shardGroupID || f.pendingApplyIdx == 0 {
		return haltErr(c.inactive)
	}
	// The existing activation carries the digest for exactly the same cut.
	v4, err := f.store.GetAt(store.WithInternalControlRead(ctx, attemptControlKey), attemptControlKey, math.MaxUint64)
	if err != nil || len(v4) < 2 || v4[0] != raftEncodeTxnAttemptActivation || !bytes.Equal(v4[1:], data[len(c.frame)+uint64FieldSize:]) {
		return haltErr(errors.Join(c.inactive, err))
	}
	if _, err := writer.ApplyReplicatedControlState(ctx, c.key, data, f.pendingApplyIdx); err != nil {
		return haltErr(err)
	}
	return nil
}

func (c groupFormat) validateCut(ctx context.Context, f *kvFSM, group uint64, n *raftengine.NativeConfiguration) error {
	if n == nil || !stableAttemptConfiguration(*n) || group == 0 || f.shardGroupID != group {
		return c.inactive
	}
	active, err := attemptRecorded(ctx, f.store, group, *n)
	if err != nil || !active {
		return errors.Join(c.inactive, err)
	}
	return nil
}

func (c groupFormat) validateMarker(ctx context.Context, group uint64, data []byte, n *raftengine.NativeConfiguration) error {
	proof, _ := ctx.Value(activationProofKey(c.frame)).([]byte)
	if !bytes.Equal(proof, data) || !bytes.Equal(data, c.marker(group, *n)) || raftengine.ProposalConfigurationFence(ctx) != n.Index {
		return c.inactive
	}
	return nil
}

func (c groupFormat) activate(ctx context.Context, g *ShardGroup, probe GroupFormatProbe) error {
	group := g.attemptGroupID()
	n, term, ok := g.attemptCut()
	if !ok || group == 0 || !c.required(g) || probe == nil {
		return c.inactive
	}
	if err := c.require(ctx, g.Store, group, &n); !errors.Is(err, c.inactive) {
		return err
	}
	active, err := attemptRecorded(ctx, g.Store, group, n)
	if !active || err != nil {
		return errors.Join(c.inactive, err)
	}
	if err := probeAttemptMembers(ctx, n, func(c context.Context, address string, member uint64) error { return probe(c, address, group, member) }); err != nil {
		return err
	}
	p, ok := g.Proposer().(raftengine.TermFencedProposer)
	if !ok {
		return c.inactive
	}
	return c.proposeActivation(ctx, p, term, group, n)
}

func (c groupFormat) proposeActivation(ctx context.Context, p raftengine.TermFencedProposer, term, group uint64, n raftengine.NativeConfiguration) error {
	marker := c.marker(group, n)
	ctx = context.WithValue(raftengine.WithProposalConfigurationFence(ctx, n.Index), activationProofKey(c.frame), marker)
	if _, err := p.ProposeIfTerm(ctx, term, marker); err != nil {
		return errors.WithStack(err)
	}
	if c.frame == raftengine.DynamoReceiptActivationFrame {
		slog.InfoContext(ctx, "DynamoDB item receipts activated", "group", group, "configuration_index", n.Index)
	}
	return nil
}

func (g *ShardGroup) activateGroupFormats(ctx context.Context, probe GroupFormatProbe) error {
	for _, format := range []groupFormat{dynamoFormat, ownerFormat} {
		if format.required(g) {
			if err := format.activate(ctx, g, probe); err != nil {
				return err
			}
		}
	}
	return nil
}
