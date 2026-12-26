package peersession

import (
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/cockroachdb/errors"
)

// RecoverPolicyProjection verifies durable evidence without publishing session
// authority. Generation is intentionally unset: the runtime binds publication
// to a current native ticket under its admission arbiter, after this I/O ends.
func (o *Owner) RecoverPolicyProjection(files *raftbootstrap.Store, groupID uint64, policy raftbootstrap.PolicyRecord, state raftbootstrap.RaftState) (Group, error) {
	if files == nil || state != raftbootstrap.Intact || policy.Identity.Cluster != o.local.Cluster || policy.Identity.Group != groupID {
		return Group{}, errors.WithStack(ErrDenied)
	}
	digest, err := raftbootstrap.PolicyDigest(policy)
	if err != nil {
		return Group{}, errors.WithStack(err)
	}
	floor := raftbootstrap.Floor{ActivationIndex: policy.ActivationIndex, Generation: policy.Generation}
	authoritative := raftbootstrap.Policy{
		Identity: policy.Identity, BaselineDigest: policy.BaselineDigest, Minimum: policy.Minimum, Floor: floor,
	}
	inspection, err := files.Inspect(raftbootstrap.Evidence{
		Identity: &policy.Identity, BaselineDigest: &policy.BaselineDigest, RaftState: state, Policy: &authoritative,
	})
	if err != nil {
		return Group{}, errors.WithStack(err)
	}
	if inspection.Class != raftbootstrap.Required {
		return Group{}, errors.WithStack(ErrDenied)
	}
	group := Group{
		ID: policy.Identity.Group, Configuration: policy.Configuration,
		Policy: digest, Floor: floor, Minimum: policy.Minimum, State: Intact,
		Stage: IdentityReady, Pending: PendingClear, MarkerReady: true,
	}
	if !memberMatches(o.local, group) {
		return Group{}, errors.WithStack(ErrDenied)
	}
	return group, nil
}

// SuspendGroup closes current sessions AND future restricted admission before
// the runtime publishes changed term/role/configuration state. Unlike mere
// connection revocation, a fresh handshake cannot regain the old permission.
// Reopening requires a strictly newer validated projection via UpdateGroup.
func (o *Owner) SuspendGroup(id uint64) {
	o.mu.Lock()
	transports := o.revokeGroupLocked(id)
	if group, ok := o.groups[id]; ok {
		group.Stage = Reconciling
		group.Pending = PendingTransition
		o.groups[id] = group
	}
	o.mu.Unlock()
	closeTransports(transports)
}
