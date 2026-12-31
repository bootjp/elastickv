package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	etcdraftengine "github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/internal/snapshotoffload"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Use the real pre-change executable. The candidate is this test binary's
// standard server entry point. No test hook can select its receipt format.
func TestDynamoReceiptRollingUpgrade(t *testing.T) {
	baseline := os.Getenv("ELASTICKV_RECEIPT_BASELINE")
	if baseline == "" {
		t.Skip("set ELASTICKV_RECEIPT_BASELINE to a pre-activation server binary")
	}
	require.True(t, filepath.IsAbs(baseline))
	c := newReceiptCluster(t, 3, 0)
	for i := range c.nodes {
		c.start(i, baseline, false)
	}
	leader := c.waitLeader()
	c.call(leader, "CreateTable", `{"TableName":"receipt-test","AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}],"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST"}`)
	// Allow the V4 capability round to finish before the first item.
	time.Sleep(6 * time.Second)
	c.put(leader, 0)
	// Transfer to an upgraded node while both other replicas are legacy.
	for j := 1; j <= len(c.nodes); j++ {
		i := (leader + j) % len(c.nodes)
		c.stop(i)
		if j == 1 {
			// Match a copied legacy marker while exercising normal Raft startup.
			marker := filepath.Join(c.dir, c.nodes[i].id, raftbootstrap.MarkerFile)
			require.NoError(t, os.Chmod(marker, 0o640))
		}
		c.start(i, "", false)
		c.waitApplied(i, c.status(c.waitLeader()).GetCommitIndex())
		if j == 1 {
			c.transfer(leader, i)
		}
		owner := c.waitLeader()
		if j == len(c.nodes) {
			// Exercise the upgraded follower while item receipts are still off.
			c.put((owner+1)%len(c.nodes), j)
		} else {
			c.put(owner, j)
		}
	}
	c.drain()
	before := c.checkReplicas(false, 0)
	for i := range c.nodes {
		c.start(i, "", true)
	}
	leader = c.waitLeader()
	c.waitItemReceiptActivation()
	c.put(leader, 4)
	target := (leader + 1) % len(c.nodes)
	c.transfer(leader, target)
	c.put(target, 5)
	// No HTTP leader map is configured. This write uses the owner RPC.
	c.put((target+1)%len(c.nodes), 6)
	c.checkItems(target, 4, 5, 6)
	c.drain()
	require.Equal(t, before, c.checkReplicas(true, 3), "the pre-cut table receipt changed")
	c.start(0, baseline, false)
	select {
	case err := <-c.nodes[0].done:
		require.Error(t, err)
	case <-time.After(bootstrapE2EWaitTimeout):
		t.Fatal("old binary started with the required marker")
	}
	output, err := os.ReadFile(c.nodes[0].log)
	require.NoError(t, err)
	require.Contains(t, string(output), "invalid raft engine marker")
}

type receiptProcess struct {
	bootstrapE2EEndpoint
	admin pb.RaftAdminClient
	cmd   *exec.Cmd
	done  <-chan error
	log   string
}

type receiptCluster struct {
	t       *testing.T
	dir     string
	nodes   []receiptProcess
	members string
}

func newReceiptCluster(t *testing.T, voters, learners int) *receiptCluster {
	t.Helper()
	endpoints, listeners := allocateBootstrapE2EEndpoints(t, voters+learners)
	closeBootstrapE2EListeners(listeners)
	c := &receiptCluster{t: t, dir: t.TempDir(), members: bootstrapMembersArg(endpoints[:voters])}
	for _, ep := range endpoints {
		conn, err := grpc.NewClient(ep.raftAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		c.nodes = append(c.nodes, receiptProcess{bootstrapE2EEndpoint: ep, admin: pb.NewRaftAdminClient(conn)})
	}
	return c
}

func (c *receiptCluster) start(i int, baseline string, required bool, joining ...string) {
	t, n := c.t, &c.nodes[i]
	t.Helper()
	binary := baseline
	var args []string
	if binary == "" {
		binary = os.Args[0]
		args = []string{"-test.run=^TestShutdownProcess$", "--"}
	}
	args = append(args, "--raftId="+n.id, "--raftDataDir="+c.dir, "--address="+n.raftAddr,
		"--dynamoAddress="+n.dynamoAddr, "--healthAddress="+n.redisAddr,
		"--redisAddress=", "--s3Address=", "--sqsAddress=", "--metricsAddress=", "--pprofAddress=")
	if len(joining) == 0 {
		args = append(args, "--raftBootstrapMembers="+c.members)
	} else {
		args = append(args, "--raftJoinAsLearner", "--raftJoinMembers="+joining[0])
	}
	cmd := exec.CommandContext(t.Context(), binary, args...)
	mode := "0"
	if required {
		mode = "1"
	}
	cmd.Env = append(os.Environ(),
		shutdownProcessTestEnv+"=1", dynamoReceiptEnv+"="+mode, dynamoReceiptGroupsEnv+"=",
		"ELASTICKV_DYNAMODB_ONEPHASE_DEDUP=1",
	)
	log, err := os.CreateTemp(c.dir, n.id+"-*.log")
	require.NoError(t, err)
	cmd.Stdout, cmd.Stderr = log, log
	require.NoError(t, cmd.Start())
	require.NoError(t, log.Close())
	done := make(chan error, 1)
	go func() { done <- cmd.Wait(); close(done) }()
	n.cmd, n.done, n.log = cmd, done, log.Name()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-done
		if t.Failed() {
			b, err := os.ReadFile(log.Name())
			if err == nil {
				t.Log(string(b[max(0, len(b)-1800):]))
			}
		}
	})
}

func (c *receiptCluster) stop(i int) {
	c.t.Helper()
	require.NoError(c.t, c.nodes[i].cmd.Process.Signal(syscall.SIGTERM))
	c.awaitStop(i)
}

func (c *receiptCluster) awaitStop(i int) {
	c.t.Helper()
	select {
	case err := <-c.nodes[i].done:
		require.NoError(c.t, err)
	case <-time.After(bootstrapE2EWaitTimeout):
		c.t.Fatal("shutdown timed out", i)
	}
}

func (c *receiptCluster) status(i int) *pb.RaftAdminStatusResponse {
	ctx, cancel := context.WithTimeout(c.t.Context(), bootstrapE2ERPCRequestTimeout)
	defer cancel()
	resp, err := c.nodes[i].admin.Status(ctx, &pb.RaftAdminStatusRequest{})
	if err != nil {
		return nil
	}
	return resp
}

func (c *receiptCluster) waitLeader() int {
	c.t.Helper()
	leader := -1
	require.Eventually(c.t, func() bool {
		for i := range c.nodes {
			if c.status(i).GetState() == pb.RaftAdminState_RAFT_ADMIN_STATE_LEADER {
				leader = i
				return true
			}
		}
		return false
	}, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
	return leader
}

func (c *receiptCluster) waitItemReceiptActivation() {
	c.t.Helper()
	require.Eventually(c.t, func() bool {
		for _, node := range c.nodes {
			if node.log == "" {
				continue
			}
			body, err := os.ReadFile(node.log)
			if err == nil && bytes.Contains(body, []byte("DynamoDB item receipts activated")) {
				return true
			}
		}
		return false
	}, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
}

func (c *receiptCluster) waitApplied(i int, index uint64) {
	c.t.Helper()
	require.NotZero(c.t, index)
	require.Eventually(c.t, func() bool { return c.status(i).GetAppliedIndex() >= index }, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
}

func (c *receiptCluster) transfer(leader, target int) {
	c.t.Helper()
	node := &c.nodes[target]
	ctx, cancel := context.WithTimeout(c.t.Context(), bootstrapE2EWaitTimeout)
	defer cancel()
	_, err := c.nodes[leader].admin.TransferLeadership(ctx, &pb.RaftAdminTransferLeadershipRequest{TargetId: node.id, TargetAddress: node.raftAddr})
	require.NoError(c.t, err)
	require.Eventually(c.t, func() bool { return c.status(target).GetState() == pb.RaftAdminState_RAFT_ADMIN_STATE_LEADER }, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
}

func (c *receiptCluster) drain() {
	c.t.Helper()
	index := c.status(c.waitLeader()).GetCommitIndex()
	for i := range c.nodes {
		c.waitApplied(i, index)
	}
	for i := range c.nodes {
		require.NoError(c.t, c.nodes[i].cmd.Process.Signal(syscall.SIGTERM))
	}
	for i := range c.nodes {
		c.awaitStop(i)
	}
}

func (c *receiptCluster) put(i, key int) {
	c.t.Helper()
	c.call(i, "PutItem", fmt.Sprintf(`{"TableName":"receipt-test","Item":{"id":{"S":"item-%d"}}}`, key))
}

func (c *receiptCluster) checkItems(node int, keys ...int) {
	c.t.Helper()
	for _, key := range keys {
		body := c.call(node, "GetItem", fmt.Sprintf(`{"TableName":"receipt-test","Key":{"id":{"S":"item-%d"}},"ConsistentRead":true}`, key))
		require.JSONEq(c.t, fmt.Sprintf(`{"Item":{"id":{"S":"item-%d"}}}`, key), string(body))
	}
}

func (c *receiptCluster) call(i int, action, body string) []byte {
	c.t.Helper()
	var result []byte
	require.EventuallyWithT(c.t, func(t *assert.CollectT) {
		ctx, cancel := context.WithTimeout(c.t.Context(), bootstrapE2ERPCRequestTimeout)
		defer cancel()
		r, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+c.nodes[i].dynamoAddr+"/", strings.NewReader(body))
		require.NoError(t, err)
		r.Header.Set("X-Amz-Target", "DynamoDB_20120810."+action)
		r.Header.Set("Content-Type", "application/x-amz-json-1.0")
		resp, err := http.DefaultClient.Do(r)
		require.NoError(t, err)
		defer func() { _ = resp.Body.Close() }()
		output, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode, string(output))
		result = output
	}, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
	return result
}

func (c *receiptCluster) checkReplicas(required bool, count int) []*store.KVPair {
	c.t.Helper()
	var first []*store.KVPair
	for _, node := range c.nodes {
		dir := filepath.Join(c.dir, node.id)
		on, err := raftbootstrap.DynamoReceiptFence(dir)
		require.NoError(c.t, err)
		require.Equal(c.t, required, on)
		db, err := store.NewPebbleStore(filepath.Join(dir, "fsm.db"))
		require.NoError(c.t, err)
		table := c.scan(db, "!txn|meta|attempt|")
		items := c.scan(db, "!txn|meta|ddb-item|")
		require.Len(c.t, table, 1)
		if !required {
			c.checkTableReceiptHistory(db, table[0].Key)
		}
		require.NoError(c.t, db.Close())
		require.Len(c.t, items, count)
		all := slices.Concat(table, items)
		if first == nil {
			first = all
		} else {
			require.Equal(c.t, first, all)
		}
	}
	return first[:1]
}

func (c *receiptCluster) scan(db store.MVCCStore, prefix string) []*store.KVPair {
	c.t.Helper()
	result, err := db.ScanAt(c.t.Context(), []byte(prefix), []byte(strings.TrimSuffix(prefix, "|")+"}"), 20, math.MaxUint64)
	require.NoError(c.t, err)
	return result
}

func (c *receiptCluster) checkTableReceiptHistory(db store.MVCCStore, receipt []byte) {
	c.t.Helper()
	items := c.scan(db, "!ddb|item|")
	require.Len(c.t, items, len(c.nodes)+1)
	for _, item := range items {
		ts, found, err := db.LatestCommitTS(c.t.Context(), item.Key)
		require.NoError(c.t, err)
		require.True(c.t, found)
		exists, err := db.CommittedVersionAt(c.t.Context(), receipt, ts)
		require.NoError(c.t, err)
		require.True(c.t, exists, "missing V4 receipt at item commit %d", ts)
	}
}

func TestDynamoReceiptLearnerAdvertisesBeforeEnrollment(t *testing.T) {
	c := newReceiptCluster(t, 1, 1)
	c.start(0, "", true)
	leader := c.waitLeader()
	learner := c.nodes[1]
	c.start(1, "", true, c.members+","+learner.id+"="+learner.raftAddr)
	c.waitReceiptCapability(learner, 1)
	ctx, cancel := context.WithTimeout(t.Context(), bootstrapE2EWaitTimeout)
	defer cancel()
	c.checkV4OnlyLearnerRejected(ctx, leader, learner.id)
	added, err := c.nodes[leader].admin.AddLearner(ctx, &pb.RaftAdminAddLearnerRequest{Id: learner.id, Address: learner.raftAddr, PreviousIndex: c.status(leader).GetConfigurationIndex()})
	require.NoError(t, err)
	c.waitApplied(1, added.GetIndex())
	c.drain()
}

func (c *receiptCluster) checkV4OnlyLearnerRejected(ctx context.Context, leader int, id string) {
	c.t.Helper()
	legacy := startDistributionTestServer(c.t, adapter.NewDistributionServer(distribution.NewEngine(), nil))
	require.NoError(c.t, adapter.ProbeTxnAttemptCapabilityPeerWithDial(ctx, legacy))
	before := c.status(leader)
	require.NotNil(c.t, before)
	_, err := c.nodes[leader].admin.AddLearner(ctx, &pb.RaftAdminAddLearnerRequest{
		Id: id, Address: legacy, PreviousIndex: before.GetConfigurationIndex(),
	})
	require.ErrorContains(c.t, err, kv.ErrDynamoReceiptInactive.Error())
	after := c.status(leader)
	require.NotNil(c.t, after)
	require.Equal(c.t, before.GetConfigurationIndex(), after.GetConfigurationIndex())
	require.Equal(c.t, before.GetNumPeers(), after.GetNumPeers())
	require.False(c.t, after.GetPendingConfChange())
}

func TestDynamoReceiptRestartRecertifiesWithOptionDisabled(t *testing.T) {
	c := newReceiptCluster(t, 1, 1)
	c.start(0, "", true)
	leader := c.waitLeader()
	c.call(leader, "CreateTable", `{"TableName":"receipt-test","AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}],"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST"}`)
	c.waitItemReceiptActivation()
	c.put(leader, 0)
	c.stop(leader)

	c.start(leader, "", false)
	require.Equal(t, leader, c.waitLeader())
	learner := c.nodes[1]
	c.start(1, "", true, c.members+","+learner.id+"="+learner.raftAddr)
	c.waitReceiptCapability(learner, 1)
	ctx, cancel := context.WithTimeout(t.Context(), bootstrapE2EWaitTimeout)
	defer cancel()
	priorIndex := c.status(leader).GetConfigurationIndex()
	added, err := c.nodes[leader].admin.AddLearner(ctx, &pb.RaftAdminAddLearnerRequest{
		Id: learner.id, Address: learner.raftAddr, PreviousIndex: priorIndex,
	})
	require.NoError(t, err)
	require.Greater(t, added.GetIndex(), priorIndex)
	c.waitApplied(1, added.GetIndex())

	c.put(leader, 1)
	c.put(1, 2)
	c.drain()
	var expected []*store.KVPair
	for _, node := range c.nodes {
		dir := filepath.Join(c.dir, node.id)
		required, err := raftbootstrap.DynamoReceiptFence(dir)
		require.NoError(t, err)
		require.True(t, required)
		receipts := c.itemReceipts(node.id)
		require.Len(t, receipts, 3)
		if expected == nil {
			expected = receipts
		} else {
			require.Equal(t, expected, receipts)
		}
	}
}

func (c *receiptCluster) itemReceipts(nodeID string) []*store.KVPair {
	c.t.Helper()
	db, err := store.NewPebbleStore(filepath.Join(c.dir, nodeID, "fsm.db"))
	require.NoError(c.t, err)
	defer func() { require.NoError(c.t, db.Close()) }()
	return c.scan(db, "!txn|meta|ddb-item|")
}

func (c *receiptCluster) waitReceiptCapability(node receiptProcess, group uint64) {
	c.t.Helper()
	require.EventuallyWithT(c.t, func(ct *assert.CollectT) {
		ctx, cancel := context.WithTimeout(c.t.Context(), bootstrapE2ERPCRequestTimeout)
		defer cancel()
		require.NoError(ct, adapter.ProbeDynamoReceiptPeer(ctx, node.raftAddr, group, raftengine.DeriveNodeID(node.id)))
	}, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
}

func TestDynamoReceiptPhysicalRestore(t *testing.T) {
	t.Run("retains the existing fence", func(t *testing.T) {
		testDynamoReceiptPhysicalRestore(t, true, false, 1)
	})
	t.Run("can enroll before the first restored startup", func(t *testing.T) {
		testDynamoReceiptPhysicalRestore(t, false, true, 0)
	})
}

func testDynamoReceiptPhysicalRestore(t *testing.T, sourceRequired, restoreOption bool, priorReceiptCount int) {
	t.Helper()
	// Snapshot offload already rejects snapshots with these GC control rows.
	t.Setenv(redisFenceGCEnv, "false")
	t.Setenv(txnDecisionGCEnv, "false")
	t.Setenv(dynamoReceiptGroupsEnv, "")
	t.Setenv("ELASTICKV_DYNAMODB_ONEPHASE_DEDUP", "1")
	c := newReceiptCluster(t, 1, 0)
	c.start(0, "", sourceRequired)
	leader := c.waitLeader()
	if !sourceRequired {
		// The V4 worker runs every three seconds. Allow two rounds, then
		// require the seeding PutItem to produce a real V4 receipt.
		time.Sleep(6 * time.Second)
	}
	c.call(leader, "CreateTable", `{"TableName":"receipt-test","AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}],"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST"}`)
	if sourceRequired {
		c.waitItemReceiptActivation()
	}
	c.put(leader, 0)
	status := c.status(leader)
	require.NotNil(t, status)
	c.drain()

	node := c.nodes[leader]
	before := c.itemReceipts(node.id)
	require.Len(t, before, priorReceiptCount)
	var beforeV4 receiptRestoreProof
	if !sourceRequired {
		beforeV4 = readPhysicalRestoreV4Proof(t, c, node.id)
	}
	root := t.TempDir()
	source := filepath.Join(root, "source")
	payload := filepath.Join(root, "physical.fsm")
	writeReceiptFSMSnapshot(t, filepath.Join(c.dir, node.id, "fsm.db"), payload)
	peers := []etcdraftengine.Peer{{
		ID: node.id, NodeID: raftengine.DeriveNodeID(node.id), Address: node.raftAddr,
	}}
	_, err := etcdraftengine.PreparePhysicalSnapshotRestore(etcdraftengine.PhysicalSnapshotRestoreOptions{
		Context: t.Context(), InputFSMPath: payload, DataDir: source,
		Index: status.GetCommitIndex(), Term: status.GetTerm(), Peers: peers,
		RequiredFeatures: raftengine.RequiredFeatures{DynamoReceipts: sourceRequired},
	})
	require.NoError(t, err)
	objects, err := snapshotoffload.NewLocalStore(filepath.Join(root, "objects"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, objects.Close()) })
	group := uint64(1)
	manifest, err := snapshotoffload.PublishPersistedSnapshot(t.Context(), snapshotoffload.PublishOptions{
		Store: objects, DataDir: source, GroupID: group, SourceCluster: "receipt-source",
	})
	require.NoError(t, err)
	require.Equal(t, sourceRequired, manifest.DynamoReceipts)

	c.dir = t.TempDir()
	sourcePayload, err := os.ReadFile(payload)
	require.NoError(t, err)
	_, err = snapshotoffload.RestorePhysicalSnapshot(t.Context(), snapshotoffload.RestoreOptions{
		Store: objects, ManifestKey: manifest.ManifestKey, DataDir: filepath.Join(c.dir, node.id),
		Peers: peers, ExpectGroupID: &group, ExpectSourceCluster: manifest.SourceCluster,
		ApprovedCatalogPayloadSHA256: fmt.Sprintf("%x", sha256.Sum256(sourcePayload)),
	})
	require.NoError(t, err)
	c.start(leader, "", restoreOption)
	require.Equal(t, leader, c.waitLeader())
	if restoreOption {
		c.waitItemReceiptActivation()
	}
	c.checkItems(leader, 0)
	c.put(leader, 1)
	c.drain()
	after := c.itemReceipts(node.id)
	if !sourceRequired {
		require.Equal(t, beforeV4, readPhysicalRestoreV4Proof(t, c, node.id))
	}
	require.Len(t, after, len(before)+1)
	for _, receipt := range before {
		require.Contains(t, after, receipt)
	}
}

func writeReceiptFSMSnapshot(t *testing.T, dbPath, payload string) {
	t.Helper()
	db, err := store.NewPebbleStore(dbPath)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	fsm := kv.NewKvFSMWithHLC(db, kv.NewHLC())
	snapshot, err := fsm.Snapshot()
	require.NoError(t, err)
	defer func() { require.NoError(t, snapshot.Close()) }()
	file, err := os.Create(payload)
	require.NoError(t, err)
	defer func() { require.NoError(t, file.Close()) }()
	_, err = snapshot.WriteTo(file)
	require.NoError(t, err)
}

type receiptRestoreProof struct {
	key, value []byte
	commitTS   uint64
}

func readPhysicalRestoreV4Proof(t *testing.T, c *receiptCluster, id string) receiptRestoreProof {
	t.Helper()
	db, err := store.NewPebbleStore(filepath.Join(c.dir, id, "fsm.db"))
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	ctx := t.Context()
	receipts := c.scan(db, "!txn|meta|attempt|")
	require.Len(t, receipts, 1, "the pre-cut item must leave a V4 receipt")
	receipt := receipts[0]
	ts, found, err := db.LatestCommitTS(ctx, receipt.Key)
	require.NoError(t, err)
	require.True(t, found)
	require.NotZero(t, ts)
	items := c.scan(db, "!ddb|item|")
	require.NotEmpty(t, items)
	itemTS, found, err := db.LatestCommitTS(ctx, items[0].Key)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, ts, itemTS, "the V4 receipt belongs to the pre-cut item-0 commit")
	reader, ok := db.(store.ExactValueReader)
	require.True(t, ok)
	value, found, err := reader.CommittedValueAt(ctx, receipt.Key, ts)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, receipt.Value, value)
	return receiptRestoreProof{key: receipt.Key, value: value, commitTS: ts}
}

func TestDynamoReceiptProductionNondefaultGroup(t *testing.T) {
	t.Setenv(dynamoReceiptEnv, "1")
	t.Setenv(dynamoReceiptGroupsEnv, "7")
	const selected = 7
	groups := []uint64{1, selected}
	endpoints, listeners := allocateBootstrapE2EMultiGroupEndpoints(t, 2, groups)
	closeBootstrapE2EMultiGroupListeners(listeners)
	cluster := receiptCluster{t: t, dir: t.TempDir()}
	peers := bootstrapGroupPeersArg(endpoints, groups)
	for _, endpoint := range endpoints {
		process, exited, log := startServerTestProcess(t, cluster.dir,
			"-raftId="+endpoint.id, "-raftDataDir="+cluster.dir,
			"-address="+endpoint.raftAddrs[1], "-raftGroups="+raftGroupsArg(endpoint, groups),
			"-raftGroupPeers="+peers, "-redisAddress=", "-dynamoAddress=", "-healthAddress=",
			"-s3Address=", "-sqsAddress=", "-metricsAddress=", "-pprofAddress=")
		conn, err := grpc.NewClient(endpoint.raftAddrs[selected], grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		cluster.nodes = append(cluster.nodes, receiptProcess{
			bootstrapE2EEndpoint: bootstrapE2EEndpoint{id: endpoint.id, raftAddr: endpoint.raftAddrs[selected]},
			admin:                pb.NewRaftAdminClient(conn), log: log,
		})
		defer func() {
			require.NoError(t, process.Signal(syscall.SIGTERM))
			select {
			case err := <-exited:
				require.NoError(t, err)
			case <-time.After(bootstrapE2EWaitTimeout):
				t.Fatal("production group process did not stop")
			}
		}()
	}
	for i, endpoint := range endpoints {
		cluster.waitReceiptCapability(cluster.nodes[i], selected)
		ctx, cancel := context.WithTimeout(t.Context(), bootstrapE2ERPCRequestTimeout)
		legacyErr := adapter.ProbeTxnAttemptCapabilityPeerWithDial(ctx, endpoint.raftAddrs[1])
		receiptErr := adapter.ProbeDynamoReceiptPeer(ctx, endpoint.raftAddrs[1], 1, raftengine.DeriveNodeID(endpoint.id))
		cancel()
		require.NoError(t, legacyErr)
		require.Error(t, receiptErr)
	}
	cluster.waitItemReceiptActivation()
	leader := cluster.waitLeader()
	index := cluster.status(leader).GetCommitIndex()
	for i := range cluster.nodes {
		cluster.waitApplied(i, index)
	}
	for _, endpoint := range endpoints {
		for _, group := range groups {
			dir := noderuntime.GroupDataDir(cluster.dir, endpoint.id, group, true)
			required, err := raftbootstrap.DynamoReceiptFence(dir)
			require.NoError(t, err)
			require.Equal(t, group == selected, required)
		}
	}
}
