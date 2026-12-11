package raftengine

import (
	"io"

	"google.golang.org/grpc"
)

// FactoryConfig holds engine-agnostic parameters for creating a raft engine.
type FactoryConfig struct {
	ReceivedSnapshotOpen io.Closer
	GroupID              uint64
	LocalID              string
	LocalAddress         string
	DataDir              string
	Peers                []Server
	// BootstrapSeed carries the original startup peer list when it
	// came from the multi-group bootstrap surface. Engines may persist
	// it to detect divergent bootstrap flags on restart. Empty keeps
	// the legacy --raftBootstrapMembers behavior unchanged.
	BootstrapSeed []Server
	Bootstrap     bool
	StateMachine  StateMachine
	// JoinAsLearner records the operator-stated expectation that the
	// local node will be added to the cluster via AddLearner, never
	// AddVoter. The flag is purely an alarm: if a post-apply ConfState
	// lists this node as a voter instead of a learner, the engine
	// emits an ERROR-level structured log and increments a metric.
	// The node keeps running -- by the time the conf change has
	// applied, the node already counts toward quorum and an unilateral
	// shutdown would shrink the cluster's effective fault tolerance.
	// See docs/design/2026_04_26_implemented_raft_learner.md §4.5.
	JoinAsLearner bool
}

// FactoryResult holds the output of Factory.Create.
type FactoryResult struct {
	// ServerOptions augments the existing shared group listener. Existing
	// business authorization interceptors remain installed by the startup owner.
	ServerOptions     []grpc.ServerOption
	PublicReady       func() bool
	Engine            Engine
	RegisterTransport func(grpc.ServiceRegistrar)
	// Close releases engine-specific resources that are not owned by
	// Engine.Close (e.g. raft log stores, transport managers). Callers
	// must call Engine.Close first to ensure the raft instance is fully
	// shut down before the underlying stores and transports are released.
	Close func() error
}

// Factory creates raft engine instances. Engine-specific configuration
// (timeouts, tick intervals, etc.) is provided at factory construction
// time; the Create method receives only engine-agnostic parameters.
type Factory interface {
	EngineType() string
	Create(cfg FactoryConfig) (*FactoryResult, error)
}
