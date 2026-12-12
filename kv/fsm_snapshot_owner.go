package kv

import (
	"context"
	"sync"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

type volatileStore interface {
	LastCommitTS() uint64
	ApplyMutationsRaftAt(context.Context, []*store.KVPairMutation, [][]byte, uint64, uint64, uint64) error
}

// Replay uses the live tracker and HLC. Only its storage target changes.
type volatileApply struct {
	*kvFSM
	store           volatileStore
	pendingApplyIdx uint64
}

func (f *kvFSM) volatileApply() volatileApply {
	return volatileApply{f, f.store, f.pendingApplyIdx}
}

type receivedSnapshotOwner struct {
	mu         sync.Mutex
	live       *kvFSM
	pending    *store.PendingSnapshotGeneration
	source     store.SnapshotRecoveryStore
	encryption *encryption.SnapshotGenerationGuard
}

type receivedReader struct {
	raftengine.ReceivedSnapshotReader
}

func (o *receivedSnapshotOwner) Reader() raftengine.ReceivedSnapshotReader {
	return receivedReader{o.source}
}
func (o *receivedSnapshotOwner) SyncRaftStartup() error {
	return errors.WithStack(o.source.SyncRaftStartup())
}

func (o *receivedSnapshotOwner) RecoverNamespaceConfiguration(index uint64, members []uint64) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.live.recoverNamespaceFrom(o.source, index, members)
}

func (o *receivedSnapshotOwner) ReplayVolatile(data []byte) any {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.pending == nil {
		return haltErr(errors.New("received snapshot recovery has finished"))
	}
	if !o.live.IsVolatileOnlyPayload(data) {
		return nil
	}
	apply := volatileApply{kvFSM: o.live, store: o.source}
	switch data[0] {
	case raftEncodeBackup:
		return apply.applyBackup(data[1:])
	case raftEncodeWatermarkAdvance:
		return apply.applyWatermarkAdvance(store.WithReplicatedApply(context.Background()), data[1:])
	case raftEncodeHLCLease:
		return apply.applyHLCLease(data[1:])
	default:
		return haltErr(errors.New("unsupported received snapshot volatile command"))
	}
}

func (o *receivedSnapshotOwner) Publish() {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.pending != nil {
		o.pending.Publish()
		o.encryption.CompletePublication()
		o.pending = nil
	}
}

func (o *receivedSnapshotOwner) Abort() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.pending == nil {
		return nil
	}
	err := o.pending.Abort()
	o.pending = nil
	return errors.WithStack(err)
}
