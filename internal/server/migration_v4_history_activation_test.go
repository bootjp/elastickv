package server

import (
	"bytes"
	"context"
	"fmt"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/raftenginetest"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

func newV4HistoryTarget(t *testing.T, engine *raftenginetest.StubEngine) *clusterbootstrap.GroupRuntime {
	t.Helper()
	gate := bootstrapIngressFixture(t)
	bootstrapIngressLoadCatalog(t, gate)
	return &clusterbootstrap.GroupRuntime{
		GroupRuntime:    &noderuntime.GroupRuntime{Spec: noderuntime.GroupSpec{ID: 1}, Engine: engine},
		BootstrapDomain: gate.Domain,
	}
}

func TestV4HistoryFencesWaitForCatalog(t *testing.T) {
	for _, tc := range []struct {
		loadAt, want time.Duration
	}{
		{0, 35 * time.Millisecond},
		{45 * time.Millisecond, 70 * time.Millisecond},
		{960 * time.Millisecond, 980 * time.Millisecond},
	} {
		t.Run(tc.loadAt.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				gate := bootstrapIngressFixture(t)
				var proposals [][]byte
				engine := &raftenginetest.StubEngine{ProposeFunc: func(_ context.Context, data []byte) (*raftengine.ProposalResult, error) {
					proposals = append(proposals, data)
					return &raftengine.ProposalResult{CommitIndex: uint64(len(proposals))}, nil
				}}
				rt := &clusterbootstrap.GroupRuntime{
					GroupRuntime:    &noderuntime.GroupRuntime{Spec: noderuntime.GroupSpec{ID: 1}, Engine: engine},
					BootstrapDomain: gate.Domain,
				}
				require.ErrorIs(t, enableV4HistoryFences(t.Context(), rt), raftadmission.ErrClosed)
				require.Empty(t, proposals)
				parent, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				done := make(chan error, 1)
				start := time.Now()
				go func() { done <- waitV4HistoryFences(parent, rt) }()
				synctest.Wait()
				time.Sleep(tc.loadAt)
				synctest.Wait()
				require.Empty(t, done)
				require.Empty(t, proposals)
				bootstrapIngressLoadCatalog(t, gate)
				require.NoError(t, <-done)
				require.Equal(t, tc.want, time.Since(start))
				require.Equal(t, [][]byte{kv.EncodeCommitTSFenceActivation(), kv.EncodeMigrationVersionIdentityActivation()}, proposals)
			})
		})
	}
}

func TestV4HistoryFencesDeadlineDuringRetry(t *testing.T) {
	for _, budget := range []time.Duration{10 * time.Millisecond, 35 * time.Millisecond} {
		t.Run(budget.String(), func(t *testing.T) {
			for i, stage := range []string{"commit timestamp fence", "migration version identity"} {
				synctest.Test(t, func(t *testing.T) {
					calls := 0
					engine := &raftenginetest.StubEngine{ProposeFunc: func(context.Context, []byte) (*raftengine.ProposalResult, error) {
						calls++
						if calls == i+1 {
							return nil, raftengine.ErrNotLeader
						}
						return &raftengine.ProposalResult{CommitIndex: uint64(calls)}, nil
					}}
					rt := newV4HistoryTarget(t, engine)
					parent, cancel := context.WithTimeout(t.Context(), budget)
					defer cancel()
					start := time.Now()
					err := waitV4HistoryFences(parent, rt)
					require.ErrorIs(t, err, context.DeadlineExceeded)
					require.ErrorIs(t, err, raftengine.ErrNotLeader)
					require.ErrorContains(t, err, stage)
					require.Equal(t, budget, time.Since(start))
					require.Equal(t, i+1, calls)
				})
			}
		})
	}
}

func TestV4HistoryFencesExhaustedRetryBlocksPublication(t *testing.T) {
	// The final error still matches a transient refusal. Only the readiness
	// loop can retry it. Its caller must not proceed to an existing route.
	for _, refusal := range []error{
		raftengine.ErrNotLeader, raftengine.ErrLeadershipLost, raftengine.ErrLeadershipTransferInProgress,
		raftengine.ErrStaleAdmissionTerm, raftengine.ErrVersionCASUnavailable,
		raftadmission.ErrStale, raftadmission.ErrClosed,
	} {
		t.Run(refusal.Error(), func(t *testing.T) {
			for i, stage := range []string{"commit timestamp fence", "migration version identity"} {
				synctest.Test(t, func(t *testing.T) {
					start := time.Now()
					calls := 0
					engine := &raftenginetest.StubEngine{ProposeFunc: func(ctx context.Context, _ []byte) (*raftengine.ProposalResult, error) {
						calls++
						if calls <= i {
							return &raftengine.ProposalResult{CommitIndex: 1}, nil
						}
						time.Sleep(15*time.Second - 10*time.Millisecond)
						require.NoError(t, ctx.Err())
						return nil, refusal
					}}
					err := checkV4HistoryPublicationBlocked(t, engine)
					require.ErrorIs(t, err, context.DeadlineExceeded)
					require.ErrorIs(t, err, refusal)
					require.ErrorContains(t, err, stage)
					require.Equal(t, 15*time.Second, time.Since(start))
					require.Equal(t, i+1, calls)
				})
			}
		})
	}
}

func TestV4HistoryFencesDeadlineAfterMixedRefusals(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// The second refusal leaves less than one retry interval.
		parent, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		start := time.Now()
		calls := 0
		engine := &raftenginetest.StubEngine{ProposeFunc: func(context.Context, []byte) (*raftengine.ProposalResult, error) {
			calls++
			switch calls {
			case 1:
				return nil, raftengine.ErrNotLeader
			case 2:
				return &raftengine.ProposalResult{CommitIndex: 1}, nil
			default:
				return nil, raftengine.ErrVersionCASUnavailable
			}
		}}
		err := waitV4HistoryFences(parent, newV4HistoryTarget(t, engine))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorIs(t, err, raftengine.ErrVersionCASUnavailable)
		require.NotErrorIs(t, err, raftengine.ErrNotLeader)
		require.ErrorContains(t, err, "migration version identity")
		require.Equal(t, 3, calls)
		require.Equal(t, 50*time.Millisecond, time.Since(start))
	})
}

func TestV4HistoryFencesRejectApplyDuringRevocation(t *testing.T) {
	for stage, name := range []string{"commit timestamp fence", "migration version identity"} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			engine := &raftenginetest.StubEngine{}
			rt := newV4HistoryTarget(t, engine)
			engine.ProposeFunc = func(ctx context.Context, _ []byte) (*raftengine.ProposalResult, error) {
				calls++
				if calls == stage+1 {
					bootstrapIngressObserve(t, rt.BootstrapDomain.Admission, 2)
					require.ErrorIs(t, ctx.Err(), context.Canceled)
					bootstrapTransportRepublish(t, &clusterbootstrap.StartupPublicKVGate{Domain: rt.BootstrapDomain})
					return &raftengine.ProposalResult{CommitIndex: 2, Response: kv.ErrVersionCASUnavailable}, nil
				}
				return &raftengine.ProposalResult{CommitIndex: uint64(calls)}, nil
			}
			err := waitV4HistoryFences(t.Context(), rt)
			require.ErrorContains(t, err, name+": rejected on apply: "+kv.ErrVersionCASUnavailable.Error())
			require.NotErrorIs(t, err, raftadmission.ErrStale)
			require.Equal(t, stage+1, calls)
		})
	}
}

type v4HistoryQuorumEngine struct{ *raftenginetest.StubEngine }

func (v4HistoryQuorumEngine) NativeConfigurationSnapshot() (raftengine.NativeConfiguration, uint64, bool) {
	return raftengine.NativeConfiguration{}, 1, true
}

type v4HistoryRouteProbe struct {
	scopedMigrationActivationStore
	record []byte
	reads  int
}

func (s *v4HistoryRouteProbe) ReadRaftControlMetadata(context.Context, []byte) ([]byte, error) {
	s.reads++
	return s.record, nil
}

func newV4HistoryRouteProbe(t *testing.T) *v4HistoryRouteProbe {
	t.Helper()
	logical := store.MVCCActivation{Group: 1, Index: 2, Term: 1, ConfigurationIndex: 1, Lineage: [16]byte{1}, EntryDigest: [32]byte{1}}
	record := store.RouteActivationRecord{Logical: logical, Entry: logical, Attempt: [32]byte{1}}
	record.Entry.Index, record.Entry.EntryDigest = 4, [32]byte{2}
	raw, err := record.MarshalBinary()
	require.NoError(t, err)
	return &v4HistoryRouteProbe{record: raw}
}

func TestV4HistoryFencesGateRoutePublication(t *testing.T) {
	fence := kv.EncodeCommitTSFenceActivation()
	identity := kv.EncodeMigrationVersionIdentityActivation()
	// Refusals are indexed by the one-based proposal number.
	election := map[int]error{1: raftengine.ErrNotLeader}
	cas := map[int]error{2: raftengine.ErrVersionCASUnavailable}
	both := map[int]error{1: raftengine.ErrNotLeader, 3: raftengine.ErrVersionCASUnavailable}
	const proposalTime = 2 * time.Second
	for _, tc := range []struct {
		name     string
		reject   int
		refusals map[int]error
		want     [][]byte
	}{
		{"success", 0, nil, [][]byte{fence, identity}},
		{"commit timestamp fence", 1, nil, [][]byte{fence}},
		{"migration version identity", 2, nil, [][]byte{fence, identity}},
		{"leader change", 0, election, [][]byte{fence, fence, identity}},
		{"CAS refused", 0, cas, [][]byte{fence, identity, fence, identity}},
		{"election then CAS", 0, both, [][]byte{fence, fence, identity, fence, identity}},
		{"rejected after both refusals", 5, both, [][]byte{fence, fence, identity, fence, identity}},
		{"fence rejected after election", 2, election, [][]byte{fence, fence}},
		{"identity rejected after election", 3, election, [][]byte{fence, fence, identity}},
		{"fence rejected after CAS", 3, cas, [][]byte{fence, identity, fence}},
		{"identity rejected after CAS", 4, cas, [][]byte{fence, identity, fence, identity}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				probe := newV4HistoryRouteProbe(t)
				// Capture Done while the operation is live. Already-canceled contexts
				// may return the same preclosed channel on their first Done call.
				var calls []<-chan struct{}
				var starts []time.Time
				deadline := time.Now().Add(15 * time.Second)
				engine := &raftenginetest.StubEngine{ProposeFunc: func(ctx context.Context, data []byte) (*raftengine.ProposalResult, error) {
					require.Zero(t, probe.reads)
					require.Less(t, len(calls), len(tc.want))
					require.Equal(t, tc.want[len(calls)], data)
					starts = append(starts, time.Now())
					calls = append(calls, ctx.Done())
					// Together the two proposals outlast the old quarter-window cap.
					until, ok := ctx.Deadline()
					require.True(t, ok)
					require.Equal(t, deadline, until)
					time.Sleep(proposalTime)
					require.NoError(t, ctx.Err())
					if refusal := tc.refusals[len(calls)]; refusal != nil {
						return nil, refusal
					}
					result := &raftengine.ProposalResult{CommitIndex: uint64(len(calls))}
					if len(calls) == tc.reject {
						result.Response = kv.ErrVersionCASUnavailable
					}
					return result, nil
				}}
				rt := newV4HistoryTarget(t, engine)
				rt.Engine, rt.Store = v4HistoryQuorumEngine{engine}, probe
				err := enableV4HistoryQuorum(t, rt, nil, mvccActivationTrust{})
				require.Len(t, calls, len(tc.want))
				for i := 1; i < len(calls); i++ {
					// A refusal starts a fresh admission after backoff. Within
					// an attempt the identity proposal follows immediately.
					gap := starts[i].Sub(starts[i-1]) - proposalTime
					if tc.refusals[i] != nil {
						require.NotEqual(t, calls[i-1], calls[i])
						require.Equal(t, 35*time.Millisecond, gap)
					} else {
						require.Equal(t, calls[i-1], calls[i])
						require.Zero(t, gap)
					}
				}
				if tc.reject != 0 {
					stage := "commit timestamp fence"
					if bytes.Equal(tc.want[tc.reject-1], identity) {
						stage = "migration version identity"
					}
					require.ErrorContains(t, err, stage+": rejected on apply")
					require.NotErrorIs(t, err, raftengine.ErrNotLeader)
					require.NotErrorIs(t, err, raftengine.ErrVersionCASUnavailable)
					require.Zero(t, probe.reads)
					return
				}
				require.NoError(t, err)
				require.Equal(t, 1, probe.reads)
			})
		})
	}
}

// A valid route record would allow the caller to report success if it
// continued past a failed fence. Even the first metadata read must be gated.
func checkV4HistoryPublicationBlocked(t *testing.T, engine *raftenginetest.StubEngine) error {
	t.Helper()
	probe := newV4HistoryRouteProbe(t)
	rt := newV4HistoryTarget(t, engine)
	rt.Engine, rt.Store = v4HistoryQuorumEngine{engine}, probe
	err := enableV4HistoryQuorum(t, rt, nil, mvccActivationTrust{})
	require.Zero(t, probe.reads)
	return err
}

func TestV4HistoryFencesRejectInvalidAcknowledgement(t *testing.T) {
	for stage, name := range []string{"commit timestamp fence", "migration version identity"} {
		for _, tc := range []struct {
			reason string
			result *raftengine.ProposalResult
		}{
			{"missing result", nil},
			{"missing commit index", &raftengine.ProposalResult{}},
			// An apply rejection is final even if the same error can occur before append.
			{"rejected on apply", &raftengine.ProposalResult{CommitIndex: 2, Response: kv.ErrVersionCASUnavailable}},
			{"rejected on apply: false", &raftengine.ProposalResult{CommitIndex: 2, Response: false}},
			{"rejected on apply: true", &raftengine.ProposalResult{CommitIndex: 2, Response: true}},
			{"rejected on apply: unexpected", &raftengine.ProposalResult{CommitIndex: 2, Response: "unexpected"}},
		} {
			t.Run(name+"/"+tc.reason, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					start := time.Now()
					calls := 0
					engine := &raftenginetest.StubEngine{ProposeFunc: func(context.Context, []byte) (*raftengine.ProposalResult, error) {
						calls++
						if calls == stage+1 {
							return tc.result, nil
						}
						return &raftengine.ProposalResult{CommitIndex: 1}, nil
					}}
					err := checkV4HistoryPublicationBlocked(t, engine)
					require.ErrorContains(t, err, name+": "+tc.reason)
					require.Equal(t, stage+1, calls)
					require.Zero(t, time.Since(start))
				})
			})
		}
	}
}

func requireV4HistoryDataAdmission(t *testing.T, rt *clusterbootstrap.GroupRuntime, ctx context.Context) {
	t.Helper()
	require.NoError(t, rt.BootstrapDomain.Admission.ValidateResult(ctx))
	// Only a data admission can be reused for a nested data operation.
	nested, finish, err := rt.BootstrapDomain.OperationAdmission(ctx, rt.Spec.ID, kv.AdmissionData)
	require.NoError(t, err)
	require.NoError(t, finish(nil))
	require.Equal(t, ctx.Done(), nested.Done())
}

func TestV4HistoryFencesRefreshAdmission(t *testing.T) {
	for _, tc := range []struct {
		name    string
		refusal error
	}{
		{"stale term", raftengine.ErrStaleAdmissionTerm},
		{"leadership lost", raftengine.ErrLeadershipLost},
		{"not leader", raftengine.ErrNotLeader},
		{"leadership transfer", errors.WithStack(errors.Mark(errors.New("transferring"), raftengine.ErrLeadershipTransferInProgress))},
		// The native engine marks a more specific error with the shared sentinel.
		{"native follower", errors.WithStack(errors.Mark(errors.New("etcd raft engine is not leader"), raftengine.ErrNotLeader))},
		{"temporarily closed", raftadmission.ErrClosed},
		{"native stale handle", fmt.Errorf("%w: %w", raftengine.ErrNativeAdmissionDenied, raftadmission.ErrStale)},
		{"revoked", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { checkV4HistoryAdmissionRetry(t, tc.refusal) })
		})
	}
}

func checkV4HistoryAdmissionRetry(t *testing.T, refusal error) {
	t.Helper()
	// A nonempty pre-fence sample must not be reused after the election.
	engine := &raftenginetest.StubEngine{StatusValue: raftengine.Status{Term: 6, ConfigurationIndex: 2}}
	rt := newV4HistoryTarget(t, engine)
	parent, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	deadline, _ := parent.Deadline()
	start := time.Now()
	var calls []context.Context
	engine.ProposeFunc = func(ctx context.Context, data []byte) (*raftengine.ProposalResult, error) {
		requireV4HistoryDataAdmission(t, rt, ctx)
		until, ok := ctx.Deadline()
		require.True(t, ok)
		require.Equal(t, deadline, until)
		proof, attached := raftengine.VersionCASProposalProof(ctx)
		calls = append(calls, ctx)
		if len(calls) <= 2 {
			require.Equal(t, kv.EncodeCommitTSFenceActivation(), data)
			require.False(t, attached)
			if len(calls) == 1 {
				if refusal != nil {
					return nil, refusal
				}
				// The new term revokes this operation. Recover the same
				// domain before the caller can request its next admission.
				bootstrapIngressObserve(t, rt.BootstrapDomain.Admission, 2)
				require.ErrorIs(t, ctx.Err(), context.Canceled)
				bootstrapTransportRepublish(t, &clusterbootstrap.StartupPublicKVGate{Domain: rt.BootstrapDomain})
				return nil, ctx.Err()
			}
			require.Equal(t, 35*time.Millisecond, time.Since(start))
			require.ErrorIs(t, calls[0].Err(), context.Canceled)
			engine.StatusValue = raftengine.Status{Term: 7, ConfigurationIndex: 3}
			return &raftengine.ProposalResult{CommitIndex: 4}, nil
		}
		require.Equal(t, kv.EncodeMigrationVersionIdentityActivation(), data)
		require.Equal(t, calls[1].Done(), ctx.Done())
		require.True(t, attached)
		require.Equal(t, raftengine.VersionCASProof{Term: 7, ConfigurationIndex: 3}, proof)
		return &raftengine.ProposalResult{CommitIndex: 5}, nil
	}
	require.NoError(t, waitV4HistoryFences(parent, rt))
	require.Len(t, calls, 3)
	require.NoError(t, parent.Err())
}

func TestV4HistoryFencesRetryVersionCASWithinOneBudget(t *testing.T) {
	for _, tc := range []struct {
		name   string
		revoke bool
		err    error
	}{
		{"CAS refusal", false, raftengine.ErrVersionCASUnavailable},
		{"leadership transfer", false, raftengine.ErrLeadershipTransferInProgress},
		{"leader lost", false, raftengine.ErrLeadershipLost},
		{"not leader", false, raftengine.ErrNotLeader},
		{"stale term", false, raftengine.ErrStaleAdmissionTerm},
		{"revoked after success", true, nil},
		{"revoked during second proposal", true, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { checkV4HistoryFinalRetry(t, tc.revoke, tc.err) })
		})
	}
}

func checkV4HistoryFinalRetry(t *testing.T, revoke bool, resultErr error) {
	t.Helper()
	engine := &raftenginetest.StubEngine{StatusValue: raftengine.Status{Term: 4, ConfigurationIndex: 7}}
	rt := newV4HistoryTarget(t, engine)
	parent := t.Context()
	_, bounded := parent.Deadline()
	require.False(t, bounded)
	var deadline time.Time
	var admission context.Context
	calls := 0
	start := time.Now()
	earliest := start.Add(15 * time.Second)
	engine.ProposeFunc = func(ctx context.Context, data []byte) (*raftengine.ProposalResult, error) {
		calls++
		requireV4HistoryDataAdmission(t, rt, ctx)
		until, ok := ctx.Deadline()
		require.True(t, ok)
		if calls == 1 {
			require.False(t, until.Before(earliest))
			require.False(t, until.After(time.Now().Add(15*time.Second)))
			deadline = until
		}
		require.Equal(t, deadline, until)
		proof, attached := raftengine.VersionCASProposalProof(ctx)
		switch calls {
		case 1, 3:
			require.Equal(t, kv.EncodeCommitTSFenceActivation(), data)
			require.False(t, attached)
			if calls == 3 {
				require.Equal(t, 35*time.Millisecond, time.Since(start))
				require.NotEqual(t, admission.Done(), ctx.Done())
				require.ErrorIs(t, admission.Err(), context.Canceled)
			}
			admission = ctx
		case 2, 4:
			require.Equal(t, kv.EncodeMigrationVersionIdentityActivation(), data)
			require.Equal(t, admission.Done(), ctx.Done())
			require.True(t, attached)
			require.Equal(t, engine.StatusValue.Term, proof.Term)
			require.Equal(t, engine.StatusValue.ConfigurationIndex, proof.ConfigurationIndex)
			if calls == 2 {
				engine.StatusValue = raftengine.Status{Term: 5, ConfigurationIndex: 9}
				if revoke {
					// Either the proposal or finish may observe the revocation.
					bootstrapIngressObserve(t, rt.BootstrapDomain.Admission, 2)
					require.ErrorIs(t, ctx.Err(), context.Canceled)
					bootstrapTransportRepublish(t, &clusterbootstrap.StartupPublicKVGate{Domain: rt.BootstrapDomain})
				}
				if resultErr != nil {
					return nil, resultErr
				}
			}
		default:
			t.Fatal("unexpected extra activation attempt")
		}
		return &raftengine.ProposalResult{CommitIndex: uint64(calls)}, nil
	}
	require.NoError(t, waitV4HistoryFences(parent, rt))
	require.Equal(t, 4, calls)
	require.NoError(t, parent.Err())
}

func TestV4HistoryFencesRejectRevocationAfterSuccess(t *testing.T) {
	engine := &raftenginetest.StubEngine{}
	rt := newV4HistoryTarget(t, engine)
	calls := 0
	engine.ProposeFunc = func(context.Context, []byte) (*raftengine.ProposalResult, error) {
		calls++
		if calls == 2 {
			bootstrapIngressObserve(t, rt.BootstrapDomain.Admission, 2)
		}
		return &raftengine.ProposalResult{CommitIndex: uint64(calls)}, nil
	}
	err := enableV4HistoryFences(t.Context(), rt)
	require.ErrorIs(t, err, raftadmission.ErrStale)
	require.Equal(t, 2, calls)
}

func TestV4HistoryFencesDoNotRetryTerminalProposal(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
	}{
		{"live cancellation", context.Canceled},
		{"proposal timeout", context.DeadlineExceeded},
		{"wrapped timeout", fmt.Errorf("proposal: %w", context.DeadlineExceeded)},
		{"outcome unknown", kv.ErrTransactionOutcomeUnknown},
		{"unclassified failure", errors.New("proposal failed")},
		{"invalid payload", clusterbootstrap.ErrBootstrapAdmissionPayload},
		{"native denial", raftengine.ErrNativeAdmissionDenied},
		{"permanent rejection", raftengine.ErrProposalConfigurationChanged},
	} {
		for i, stage := range []string{"commit timestamp fence", "migration version identity"} {
			t.Run(tc.name+"/"+stage, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					checkV4TerminalProposal(t, i+1, stage, tc.cause)
				})
			})
		}
	}
}

func checkV4TerminalProposal(t *testing.T, failAt int, stage string, cause error) {
	t.Helper()
	// A permanent refusal must return before even a short parent expires.
	// Running the retry delay would mask the cause.
	parent, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	start := time.Now()
	calls := 0
	engine := &raftenginetest.StubEngine{ProposeFunc: func(ctx context.Context, _ []byte) (*raftengine.ProposalResult, error) {
		calls++
		require.NoError(t, ctx.Err())
		require.LessOrEqual(t, calls, failAt)
		if calls == failAt {
			return nil, cause
		}
		return &raftengine.ProposalResult{CommitIndex: uint64(calls)}, nil
	}}
	check := func(err error) {
		t.Helper()
		require.ErrorIs(t, err, cause)
		require.NotErrorIs(t, err, raftadmission.ErrStale)
		require.ErrorContains(t, err, stage)
		// An inner timeout must survive while both outer contexts are live.
		require.Equal(t, errors.Is(cause, context.DeadlineExceeded), errors.Is(err, context.DeadlineExceeded))
		require.Equal(t, errors.Is(cause, context.Canceled), errors.Is(err, context.Canceled))
		require.Equal(t, failAt, calls)
		require.NoError(t, parent.Err())
		require.Zero(t, time.Since(start))
	}
	check(waitV4HistoryFences(parent, newV4HistoryTarget(t, engine)))
	calls = 0
	check(checkV4HistoryPublicationBlocked(t, engine))
}

func TestV4HistoryFencesReleaseOnInterruptedProposal(t *testing.T) {
	for i, stage := range []string{"commit timestamp fence", "migration version identity"} {
		t.Run(stage+"/panic", func(t *testing.T) { checkV4HistoryInterruption(t, i+1, false) })
		t.Run(stage+"/FailNow", func(t *testing.T) { checkV4HistoryInterruption(t, i+1, true) })
	}
}

func checkV4HistoryInterruption(t *testing.T, interruptAt int, exit bool) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		var owned context.Context
		var before error
		calls := 0
		engine := &raftenginetest.StubEngine{ProposeFunc: func(ctx context.Context, _ []byte) (*raftengine.ProposalResult, error) {
			calls++
			if calls == interruptAt {
				owned, before = ctx, ctx.Err()
				if exit {
					// FailNow terminates its goroutine without a recoverable panic.
					runtime.Goexit()
				}
				panic("proposal interrupted")
			}
			return &raftengine.ProposalResult{CommitIndex: uint64(calls)}, nil
		}}
		rt := newV4HistoryTarget(t, engine)
		parent := t.Context()
		var recovered any
		returned := false
		done := make(chan struct{})
		go func() {
			defer func() {
				recovered = recover()
				close(done)
			}()
			_ = enableV4HistoryFences(parent, rt)
			returned = true
		}()
		<-done
		require.False(t, returned)
		if exit {
			require.Nil(t, recovered)
		} else {
			require.Equal(t, "proposal interrupted", recovered)
		}
		require.Equal(t, interruptAt, calls)
		require.NotNil(t, owned)
		require.NoError(t, before)
		require.ErrorIs(t, owned.Err(), context.Canceled)
		require.NoError(t, parent.Err())
	})
}

func TestV4HistoryFencesFinishAdmission(t *testing.T) {
	// Call a single attempt so cleanup of the retry deadline cannot cancel
	// an admission that the attempt failed to release.
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"committed", nil},
		{"failed", raftengine.ErrStaleAdmissionTerm},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var owned context.Context
			engine := &raftenginetest.StubEngine{ProposeFunc: func(ctx context.Context, _ []byte) (*raftengine.ProposalResult, error) {
				owned = ctx
				if tc.err != nil {
					return nil, tc.err
				}
				return &raftengine.ProposalResult{CommitIndex: 1}, nil
			}}
			err := enableV4HistoryFences(t.Context(), newV4HistoryTarget(t, engine))
			require.ErrorIs(t, err, tc.err)
			require.NotNil(t, owned)
			require.ErrorIs(t, owned.Err(), context.Canceled)
			require.NoError(t, t.Context().Err())
		})
	}
}

func TestV4HistoryFencesParentCancelsProposal(t *testing.T) {
	for i, stage := range []string{"commit timestamp fence", "migration version identity"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				parent, cancel := context.WithCancel(t.Context())
				defer cancel()
				calls := 0
				engine := &raftenginetest.StubEngine{ProposeFunc: func(ctx context.Context, _ []byte) (*raftengine.ProposalResult, error) {
					calls++
					if calls == i+1 {
						cancel()
						synctest.Wait() // Let the arbiter forward the cancellation.
						require.ErrorIs(t, ctx.Err(), context.Canceled)
						return nil, ctx.Err()
					}
					return &raftengine.ProposalResult{CommitIndex: uint64(calls)}, nil
				}}
				err := waitV4HistoryFences(parent, newV4HistoryTarget(t, engine))
				require.ErrorIs(t, err, context.Canceled)
				require.NotErrorIs(t, err, raftadmission.ErrStale)
				require.ErrorContains(t, err, stage)
				require.Equal(t, i+1, calls)
			})
		})
	}
}

func TestV4HistoryFencesDeadlineDuringProposal(t *testing.T) {
	for i, stage := range []string{"commit timestamp fence", "migration version identity"} {
		for _, budget := range []time.Duration{15 * time.Second, 250 * time.Millisecond, 30 * time.Second} {
			t.Run(stage+"/"+budget.String(), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					start := time.Now()
					limit := min(budget, 15*time.Second)
					calls := 0
					engine := &raftenginetest.StubEngine{ProposeFunc: func(ctx context.Context, _ []byte) (*raftengine.ProposalResult, error) {
						deadline, ok := ctx.Deadline()
						require.True(t, ok)
						require.Equal(t, start.Add(limit), deadline)
						calls++
						if calls == i+1 {
							<-ctx.Done()
							return nil, ctx.Err()
						}
						return &raftengine.ProposalResult{CommitIndex: uint64(calls)}, nil
					}}
					var err error
					if budget == 15*time.Second {
						err = checkV4HistoryPublicationBlocked(t, engine)
					} else {
						parent, cancel := context.WithTimeout(t.Context(), budget)
						defer cancel()
						err = waitV4HistoryFences(parent, newV4HistoryTarget(t, engine))
						if budget > limit {
							require.NoError(t, parent.Err())
						}
					}
					require.ErrorIs(t, err, context.DeadlineExceeded)
					require.ErrorContains(t, err, stage)
					require.NotErrorIs(t, err, raftadmission.ErrStale)
					require.Equal(t, limit, time.Since(start))
					require.Equal(t, i+1, calls)
				})
			})
		}
	}
}

func TestV4HistoryFencesIdentifyRevokedAdmission(t *testing.T) {
	engine := &raftenginetest.StubEngine{}
	rt := newV4HistoryTarget(t, engine)
	engine.ProposeFunc = func(context.Context, []byte) (*raftengine.ProposalResult, error) {
		return nil, context.Canceled
	}
	// Finishing a live admission must not make a proposal error retryable.
	err := enableV4HistoryFences(t.Context(), rt)
	require.ErrorIs(t, err, context.Canceled)
	require.NotErrorIs(t, err, raftadmission.ErrStale)

	engine.ProposeFunc = func(ctx context.Context, _ []byte) (*raftengine.ProposalResult, error) {
		bootstrapIngressObserve(t, rt.BootstrapDomain.Admission, 2)
		return nil, ctx.Err()
	}
	err = enableV4HistoryFences(t.Context(), rt)
	require.ErrorIs(t, err, raftadmission.ErrStale)
	require.ErrorIs(t, err, context.Canceled)
}

func TestV4HistoryFencesKeepFailureOnCancellation(t *testing.T) {
	for i, stage := range []string{"commit timestamp fence", "migration version identity"} {
		t.Run(stage, func(t *testing.T) {
			parent, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls := 0
			engine := &raftenginetest.StubEngine{ProposeFunc: func(context.Context, []byte) (*raftengine.ProposalResult, error) {
				calls++
				if calls == i+1 {
					cancel()
					return nil, clusterbootstrap.ErrBootstrapAdmissionPayload
				}
				return &raftengine.ProposalResult{CommitIndex: uint64(calls)}, nil
			}}
			err := waitV4HistoryFences(parent, newV4HistoryTarget(t, engine))
			require.Equal(t, i+1, calls)
			require.ErrorIs(t, err, context.Canceled)
			require.ErrorIs(t, err, clusterbootstrap.ErrBootstrapAdmissionPayload)
			require.ErrorContains(t, err, stage)
		})
	}
}

func TestV4HistoryFencesStopOnFatalDuringProposal(t *testing.T) {
	for i, stage := range []string{"commit timestamp fence", "migration version identity"} {
		t.Run(stage, func(t *testing.T) {
			for _, cancelParent := range []bool{false, true} {
				synctest.Test(t, func(t *testing.T) {
					engine := &raftenginetest.StubEngine{}
					parent, cancel := context.WithCancel(t.Context())
					defer cancel()
					rt := newV4HistoryTarget(t, engine)
					calls := 0
					engine.ProposeFunc = func(ctx context.Context, _ []byte) (*raftengine.ProposalResult, error) {
						calls++
						if calls == i+1 {
							rt.BootstrapDomain.Admission.LatchFatal(clusterbootstrap.ErrBootstrapAdmissionPayload)
							if cancelParent {
								cancel()
							}
							require.ErrorIs(t, ctx.Err(), context.Canceled)
							return nil, ctx.Err()
						}
						return &raftengine.ProposalResult{CommitIndex: uint64(calls)}, nil
					}
					start := time.Now()
					err := waitV4HistoryFences(parent, rt)
					require.ErrorIs(t, err, clusterbootstrap.ErrBootstrapAdmissionPayload)
					require.ErrorIs(t, err, context.Canceled)
					require.ErrorContains(t, err, stage)
					require.Equal(t, i+1, calls)
					require.Zero(t, time.Since(start))
				})
			}
		})
	}
}

func TestV4HistoryFencesFatalDuringRetry(t *testing.T) {
	for _, tc := range []struct {
		name         string
		cancelParent bool
		elapsed      time.Duration
	}{
		{"live parent", false, 35 * time.Millisecond},
		{"canceled parent", true, 10 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for i, stage := range []string{"commit timestamp fence", "migration version identity"} {
				synctest.Test(t, func(t *testing.T) {
					engine := &raftenginetest.StubEngine{}
					rt := newV4HistoryTarget(t, engine)
					parent, cancel := context.WithCancel(t.Context())
					defer cancel()
					calls := 0
					engine.ProposeFunc = func(context.Context, []byte) (*raftengine.ProposalResult, error) {
						calls++
						if calls <= i {
							return &raftengine.ProposalResult{CommitIndex: 1}, nil
						}
						time.AfterFunc(10*time.Millisecond, func() {
							rt.BootstrapDomain.Admission.LatchFatal(clusterbootstrap.ErrBootstrapAdmissionPayload)
							if tc.cancelParent {
								cancel()
							}
						})
						return nil, raftengine.ErrNotLeader
					}
					start := time.Now()
					err := waitV4HistoryFences(parent, rt)
					require.Equal(t, tc.cancelParent, errors.Is(err, context.Canceled))
					require.ErrorIs(t, err, clusterbootstrap.ErrBootstrapAdmissionPayload)
					require.ErrorIs(t, err, raftadmission.ErrClosed)
					require.ErrorIs(t, err, raftengine.ErrNotLeader)
					require.ErrorContains(t, err, stage)
					require.Equal(t, i+1, calls)
					require.Equal(t, tc.elapsed, time.Since(start))
				})
			}
		})
	}
}

func TestV4HistoryFencesStopAfterClosure(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
	}{
		{"shutdown", nil},
		{"fatal payload", clusterbootstrap.ErrBootstrapAdmissionPayload},
		{"other fatal cause", errors.New("catalog failed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				engine := &raftenginetest.StubEngine{ProposeFunc: func(context.Context, []byte) (*raftengine.ProposalResult, error) {
					t.Fatal("permanently closed admission must not propose")
					return nil, nil
				}}
				rt := newV4HistoryTarget(t, engine)
				if tc.cause == nil {
					rt.BootstrapDomain.Admission.Close()
				} else {
					rt.BootstrapDomain.Admission.LatchFatal(tc.cause)
				}
				start := time.Now()
				err := waitV4HistoryFences(t.Context(), rt)
				require.ErrorIs(t, err, raftadmission.ErrClosed)
				require.NotErrorIs(t, err, context.DeadlineExceeded)
				if tc.cause != nil {
					require.ErrorIs(t, err, tc.cause)
				}
				require.Zero(t, time.Since(start))
			})
		})
	}
}

func TestV4HistoryFencesRequireLiveParent(t *testing.T) {
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	expired, release := context.WithTimeout(t.Context(), 0)
	defer release()
	for _, parent := range []context.Context{canceled, expired} {
		calls := 0
		engine := &raftenginetest.StubEngine{ProposeFunc: func(context.Context, []byte) (*raftengine.ProposalResult, error) {
			calls++
			return &raftengine.ProposalResult{CommitIndex: uint64(calls)}, nil
		}}
		require.ErrorIs(t, waitV4HistoryFences(parent, newV4HistoryTarget(t, engine)), parent.Err())
		require.Zero(t, calls)
	}
}

func TestV4HistoryFencesStopWhenParentCanceled(t *testing.T) {
	parent, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	engine := &raftenginetest.StubEngine{ProposeFunc: func(context.Context, []byte) (*raftengine.ProposalResult, error) {
		calls++
		cancel()
		return nil, raftengine.ErrStaleAdmissionTerm
	}}
	err := waitV4HistoryFences(parent, newV4HistoryTarget(t, engine))
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, err, raftengine.ErrStaleAdmissionTerm)
	require.ErrorContains(t, err, "commit timestamp fence")
	require.Equal(t, 1, calls)
}
