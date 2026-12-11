package etcd

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestBaselineWALMonotonicAppendCost(t *testing.T) {
	// Compare equal-sized batches near each checkpoint. The median tolerates
	// occasional pauses for GC, scheduling, or map growth.
	const batchSize = 1000
	var batches [5]time.Duration
	var first time.Duration
	image := newBaselineWALImage()
	entry := &raftpb.Entry{Term: proto.Uint64(1), Data: []byte("x")}
	var records [batchSize][]byte
	var index uint64
	for _, count := range []uint64{10_000, 50_000, 100_000} {
		for index < count {
			for i := range records {
				index++
				entry.Index = &index
				var err error
				records[i], err = proto.Marshal(entry)
				if err != nil {
					t.Fatal(err)
				}
			}
			start := time.Now()
			for _, record := range records {
				if err := image.consumeEntry(record); err != nil {
					t.Fatal(err)
				}
			}
			batches[(index/batchSize-1)%uint64(len(batches))] = time.Since(start)
		}
		require.Len(t, image.entries, int(count))
		slices.Sort(batches[:])
		median := batches[len(batches)/2]
		t.Logf("%d entries: median per %d appends %v", count, batchSize, median)
		if first == 0 {
			first = median
		}
		// A sweep of the retained prefix costs over 10x as much near
		// 100k as near 10k. Leave room for cache and allocator effects.
		require.Less(t, median, 8*first)
	}
}

func TestBaselineWALOverwriteSuffix(t *testing.T) {
	for _, keep := range []bool{false, true} {
		t.Run("keepPayloads="+strconv.FormatBool(keep), func(t *testing.T) {
			image := newBaselineWALImage()
			image.keepPayloads = keep
			appendEntries := func(term, start, end uint64) {
				for i := start; i <= end; i++ {
					entry := &raftpb.Entry{Index: proto.Uint64(i), Term: proto.Uint64(term), Data: []byte{byte(term), byte(i)}}
					switch i {
					case 8:
						entry.Type = raftpb.EntryConfChange.Enum()
					case 9:
						entry.Type = raftpb.EntryConfChangeV2.Enum()
					case 12:
						entry.ProtoReflect().SetUnknown([]byte{0x78, 0x01})
					}
					data, err := proto.Marshal(entry)
					require.NoError(t, err)
					require.NoError(t, image.consumeEntry(data))
				}
			}
			appendEntries(1, 1, 12)
			appendEntries(2, 7, 9)

			// SHA-256 of all 15 physical frames, including the unknown field at 12.
			require.Equal(t, "2ed272bc9664c2a345555b8041b822dc76280e5d925ed70dcaad17dd3b9edba4", hex.EncodeToString(image.entrySequence.Sum(nil)))
			require.Len(t, image.entries, 9)
			require.Len(t, image.entryDigests, 9)
			for i := uint64(1); i <= 9; i++ {
				term := uint64(1)
				if i >= 7 {
					term = 2
				}
				payload := []byte{byte(term), byte(i)}
				entry := image.entries[i]
				require.Equal(t, term, entry.GetTerm())
				require.EqualValues(t, sha256.Sum256(payload), image.entryDigests[i])
				if keep || i >= 8 {
					require.Equal(t, payload, entry.Data)
				} else {
					require.Nil(t, entry.Data)
				}
			}
		})
	}
}
