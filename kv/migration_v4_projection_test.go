package kv

import (
	"bytes"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func projectionDecision(t *testing.T) (store.V4PrepareDecision, []distribution.MigrationV4ManifestEntry) {
	t.Helper()
	start, end := []byte("m"), []byte("z")
	manifest, err := distribution.PlanMigrationV4Manifest(start, end)
	require.NoError(t, err)
	d := store.V4PrepareDecision{ChildStart: start, ChildEnd: end, JobID: 1, CatalogVersion: 2, ParentRouteID: 3, ChildRouteID: 4,
		Source: raftbootstrap.Identity{Group: 5, Cluster: raftbootstrap.UUID{6}}, Target: raftbootstrap.Identity{Group: 7, Cluster: raftbootstrap.UUID{8}},
		Attempt: [32]byte{1}, PairDigest: [32]byte{2}, ChildHash: [32]byte{3}, Manifest: manifest.Digest(),
		OwnershipGeneration: "0123456789abcdef", Cut: 20, Profile: store.MigrationV4PageLimits{ScanRows: 4, Rows: 2, KeyBytes: 128, Bytes: 1024}}
	return d, manifest.Entries()
}

func projectionHeader(d store.V4PrepareDecision, b distribution.MigrationBracket) *pb.MigrationV4JobHeader {
	return &pb.MigrationV4JobHeader{JobId: d.JobID, BracketId: b.BracketID, SourceGroupId: d.Source.Group, TargetGroupId: d.Target.Group,
		OwnershipGeneration: d.OwnershipGeneration, FencedCut: d.Cut, HistoryFloor: 1, RouteStart: bytes.Clone(d.ChildStart), RouteEnd: bytes.Clone(d.ChildEnd),
		PhysicalStart: bytes.Clone(b.Start), PhysicalEnd: bytes.Clone(b.End)}
}

func signProjectionHeader(t *testing.T, d store.V4PrepareDecision, h *pb.MigrationV4JobHeader, b distribution.MigrationBracket, noReclaim bool) {
	t.Helper()
	wire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(h)
	require.NoError(t, err)
	h.DescriptorDigest = V4BracketDigest(wire, d.ChildHash[:], d.Manifest, distribution.MigrationStagedDataKeyPrefix(d.JobID), d.CatalogVersion, b, noReclaim)
}

func TestV4TransferProjectionManifest(t *testing.T) {
	d, entries := projectionDecision(t)
	for _, entry := range entries {
		b := entry.MigrationBracket
		h := projectionHeader(d, b)
		alias := b.Family == distribution.MigrationFamilyLegacyListMetaDelta
		signProjectionHeader(t, d, h, b, alias)
		p, err := V4TransferProjection(d, h)
		if entry.Disposition != distribution.MigrationV4Export {
			require.ErrorIs(t, err, store.ErrMigrationOwnership)
			continue
		}
		require.NoError(t, err)
		require.Equal(t, h.DescriptorDigest, p.Header.DescriptorDigest)
		require.Equal(t, alias, p.SelectKey == nil)
		if b.Family == distribution.MigrationFamilyUser {
			h.RouteStart[0] = 'y'
			require.Equal(t, []byte("m"), p.Header.RouteStart)
			for key, want := range map[string]bool{"a": false, "m": true, "z": false} {
				got, err := p.SelectKey([]byte(key))
				require.NoError(t, err)
				require.Equal(t, want, got, key)
			}
		}
	}
}

func TestV4TransferProjectionRejectsForgedBindings(t *testing.T) {
	d, entries := projectionDecision(t)
	b := entries[0].MigrationBracket
	require.Equal(t, distribution.MigrationFamilyUser, b.Family)
	type inputs struct {
		decision  store.V4PrepareDecision
		header    *pb.MigrationV4JobHeader
		bracket   distribution.MigrationBracket
		noReclaim bool
	}
	for name, alter := range map[string]func(*inputs){
		"invalid decision": func(in *inputs) {
			in.decision.PairDigest = [32]byte{}
		},
		"manifest": func(in *inputs) {
			in.decision.Manifest[0] ^= 1
		},
		"job": func(in *inputs) {
			in.header.JobId++
		},
		"source": func(in *inputs) {
			in.header.SourceGroupId++
		},
		"target": func(in *inputs) {
			in.header.TargetGroupId++
		},
		"generation": func(in *inputs) {
			in.header.OwnershipGeneration += "x"
		},
		"cut": func(in *inputs) {
			in.header.FencedCut++
		},
		"route start": func(in *inputs) {
			in.header.RouteStart = nil
		},
		"route end": func(in *inputs) {
			in.header.RouteEnd = nil
		},
		"physical start": func(in *inputs) {
			in.header.PhysicalStart = nil
		},
		"physical end": func(in *inputs) {
			in.header.PhysicalEnd = nil
		},
		"unknown bracket": func(in *inputs) {
			in.header.BracketId = 0
		},
		"route check": func(in *inputs) {
			in.bracket.RequiresRouteKeyCheck = !in.bracket.RequiresRouteKeyCheck
		},
		"decoded S3": func(in *inputs) {
			in.bracket.RequiresDecodedS3 = !in.bracket.RequiresDecodedS3
		},
		"known internal": func(in *inputs) {
			in.bracket.ExcludeKnownInternal = !in.bracket.ExcludeKnownInternal
		},
		"drain only": func(in *inputs) {
			in.bracket.DrainOnly = !in.bracket.DrainOnly
		},
		"exclude prefixes": func(in *inputs) {
			in.bracket.ExcludePrefixes = nil
		},
		"no reclaim": func(in *inputs) {
			in.noReclaim = true
		},
	} {
		t.Run(name, func(t *testing.T) {
			in := inputs{decision: d, header: projectionHeader(d, b), bracket: b.Clone()}
			alter(&in)
			signProjectionHeader(t, in.decision, in.header, in.bracket, in.noReclaim)
			p, err := V4TransferProjection(in.decision, in.header)
			require.ErrorIs(t, err, store.ErrMigrationOwnership)
			require.Nil(t, p)
		})
	}
}
