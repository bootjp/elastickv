package etcd

import (
	"github.com/cockroachdb/errors"
	etcdstorage "go.etcd.io/etcd/server/v3/storage"
	etcdraft "go.etcd.io/raft/v3"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

var errInvalidAsyncStorageAppend = errors.New("invalid asynchronous storage append")

// asyncStorageAppendWork retains the complete local message, including opaque
// responses and snapshot tokens, until the owner retires its disk completion.
// Callers must transfer ownership without mutating the message after submission.
func asyncStorageAppendWork(persist etcdstorage.Storage, message *raftpb.Message) (storageWork, error) {
	return asyncStorageAppendWorkWithRoutes(persist, message, nil)
}

func asyncStorageAppendWorkWithRoutes(persist etcdstorage.Storage, message *raftpb.Message, routes []walVerifiedRoute) (storageWork, error) {
	if !validAsyncStorageAppend(persist, message) {
		return storageWork{}, errors.WithStack(errInvalidAsyncStorageAppend)
	}
	size := proto.Size(message)
	if size < 0 {
		return storageWork{}, errors.WithStack(errInvalidAsyncStorageAppend)
	}
	return storageWork{
		token:         message,
		retainedBytes: uint64(size) + retainedWALVerifiedRouteBytes(routes),
		run: func() (any, error) {
			return nil, persistAsyncStorageAppendWithRoutes(persist, message, nil, routes)
		},
	}, nil
}

func validAsyncStorageAppend(persist etcdstorage.Storage, message *raftpb.Message) bool {
	return persist != nil && message != nil && message.GetType() == raftpb.MsgStorageAppend && message.GetTo() == etcdraft.LocalAppendThread
}

// persistAsyncStorageAppend is only the disk phase. The owner still retains
// the message and any snapshot resources until installation/publication barriers
// complete. A nil error authorizes its opaque responses only after this prefix
// is durable; it is not itself an FSM or snapshot-installation receipt.
func persistAsyncStorageAppend(persist etcdstorage.Storage, message *raftpb.Message) error {
	return persistAsyncStorageAppendWithSnapshotPeers(persist, message, nil)
}

func persistAsyncStorageAppendWithSnapshotPeers(persist etcdstorage.Storage, message *raftpb.Message, peers []Peer) error {
	return persistAsyncStorageAppendWithRoutes(persist, message, peers, nil)
}

func persistAsyncStorageAppendWithRoutes(persist etcdstorage.Storage, message *raftpb.Message, peers []Peer, routes []walVerifiedRoute) error {
	if !validAsyncStorageAppend(persist, message) {
		return errors.WithStack(errInvalidAsyncStorageAppend)
	}
	ready := etcdraft.Ready{
		HardState: &raftpb.HardState{Term: message.Term, Vote: message.Vote, Commit: message.Commit},
		Entries:   message.Entries,
		Snapshot:  message.Snapshot,
	}
	if err := persistReadyWithRoutes(persist, ready, peers, routes); err != nil {
		return errors.Wrap(err, "persist asynchronous storage append")
	}
	// Preserve the response barrier (including response-only messages) unless
	// this very append has already explicitly synced its commit.
	if (len(message.Responses) > 0 || len(peers) > 0) && !readyNeedsCommitSync(ready) {
		if err := persist.Sync(); err != nil {
			return errors.Wrap(err, "sync asynchronous storage prefix")
		}
	}
	return nil
}
