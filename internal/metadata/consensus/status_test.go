package consensus

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	castorv1 "github.com/tharunn0/castor/api/gen/go/castor/v1"
)

func TestRaftNode_Status_SingleNodeLeader(t *testing.T) {
	port := freeTCPPort(t)
	addr := fmt.Sprintf("localhost:%d", port)
	node, _ := newAdvertisingRaftNode(t, "node-1", fmt.Sprintf("127.0.0.1:%d", port), addr, nil)
	waitForLeader(t, node)

	cmd, err := NewCreateBucketCommand(&castorv1.CreateBucketMetadataRequest{Bucket: "status", OwnerId: "admin"})
	if err != nil {
		t.Fatalf("build command: %v", err)
	}
	if _, err := node.Apply(cmd, 5*time.Second); err != nil {
		t.Fatalf("apply: %v", err)
	}

	st, err := node.Status()
	if err != nil {
		t.Fatalf("Status: %v", err)
	}

	if st.NodeID != "node-1" || st.Role != "LEADER" {
		t.Fatalf("NodeID/Role = %q/%q, want node-1/LEADER", st.NodeID, st.Role)
	}
	if st.Term < 1 {
		t.Fatalf("Term = %d, want >= 1", st.Term)
	}
	if st.LeaderID != "node-1" || st.LeaderRaftAddr != addr || st.RaftAddr != addr {
		t.Fatalf("leader %q@%q, local %q; want node-1@%q", st.LeaderID, st.LeaderRaftAddr, st.RaftAddr, addr)
	}
	if st.CommitIndex == 0 || st.CommitIndex != st.AppliedIndex {
		t.Fatalf("CommitIndex = %d, AppliedIndex = %d; want equal and > 0", st.CommitIndex, st.AppliedIndex)
	}
	if st.LastLogIndex < st.CommitIndex || st.LastLogTerm != st.Term {
		t.Fatalf("LastLogIndex = %d (commit %d), LastLogTerm = %d (term %d)", st.LastLogIndex, st.CommitIndex, st.LastLogTerm, st.Term)
	}
	if st.LastContactMs != 0 {
		t.Fatalf("LastContactMs = %d, want 0 on leader", st.LastContactMs)
	}
	if got := node.AppliedIndex(); got < st.AppliedIndex {
		t.Fatalf("AppliedIndex() = %d, want >= %d", got, st.AppliedIndex)
	}
	if st.LastLeaderChangeAt == nil {
		t.Fatal("LastLeaderChangeAt = nil, want the initial election")
	}
	if want := []Peer{{NodeID: "node-1", RaftAddr: addr, Suffrage: "VOTER", IsLeader: true}}; !slices.Equal(st.Peers, want) {
		t.Fatalf("Peers = %+v, want %+v", st.Peers, want)
	}
}

func TestRaftNode_Status_Cluster(t *testing.T) {
	ids := []string{"node-3", "node-1", "node-2"} // unsorted on purpose
	ports := make(map[string]int, len(ids))
	peers := make(map[string]string, len(ids))
	for _, id := range ids {
		ports[id] = freeTCPPort(t)
		peers[id] = fmt.Sprintf("localhost:%d", ports[id])
	}

	nodes := make([]*RaftNode, 0, len(ids))
	for _, id := range ids {
		n, _ := newAdvertisingRaftNode(t, id, fmt.Sprintf("127.0.0.1:%d", ports[id]), peers[id], peers)
		nodes = append(nodes, n)
	}
	leader := waitForLeader(t, nodes...)
	leaderID := leader.cfg.NodeID

	wantPeers := make([]Peer, 0, len(ids))
	for _, id := range []string{"node-1", "node-2", "node-3"} {
		wantPeers = append(wantPeers, Peer{NodeID: id, RaftAddr: peers[id], Suffrage: "VOTER", IsLeader: id == leaderID})
	}

	for _, n := range nodes {
		var st Status
		deadline := time.Now().Add(5 * time.Second)
		for {
			var err error
			st, err = n.Status()
			if err != nil {
				t.Fatalf("%s Status: %v", n.cfg.NodeID, err)
			}
			if st.LeaderID == leaderID && st.LastLeaderChangeAt != nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s never saw leader %s: %+v", n.cfg.NodeID, leaderID, st)
			}
			time.Sleep(20 * time.Millisecond)
		}

		wantRole := "FOLLOWER"
		if n == leader {
			wantRole = "LEADER"
		}
		if st.Role != wantRole {
			t.Fatalf("%s Role = %q, want %q", n.cfg.NodeID, st.Role, wantRole)
		}
		if st.LeaderRaftAddr != peers[leaderID] || st.RaftAddr != peers[n.cfg.NodeID] {
			t.Fatalf("%s leader addr %q, local %q", n.cfg.NodeID, st.LeaderRaftAddr, st.RaftAddr)
		}
		if n != leader && st.LastContactMs < 0 {
			t.Fatalf("%s LastContactMs = %d, want >= 0 on a follower in contact", n.cfg.NodeID, st.LastContactMs)
		}
		if !slices.Equal(st.Peers, wantPeers) {
			t.Fatalf("%s Peers = %+v, want %+v", n.cfg.NodeID, st.Peers, wantPeers)
		}
	}
}

func TestRaftNode_Status_LeaderChangeUpdatesTimestamp(t *testing.T) {
	ids := []string{"node-1", "node-2", "node-3"}
	ports := make(map[string]int, len(ids))
	peers := make(map[string]string, len(ids))
	for _, id := range ids {
		ports[id] = freeTCPPort(t)
		peers[id] = fmt.Sprintf("localhost:%d", ports[id])
	}

	nodes := make([]*RaftNode, 0, len(ids))
	for _, id := range ids {
		n, _ := newAdvertisingRaftNode(t, id, fmt.Sprintf("127.0.0.1:%d", ports[id]), peers[id], peers)
		nodes = append(nodes, n)
	}
	oldLeader := waitForLeader(t, nodes...)

	survivors := slices.DeleteFunc(slices.Clone(nodes), func(n *RaftNode) bool { return n == oldLeader })
	before := make(map[*RaftNode]time.Time, len(survivors))
	for _, n := range survivors {
		deadline := time.Now().Add(5 * time.Second)
		for n.lastLeaderChange.Load() == nil {
			if time.Now().After(deadline) {
				t.Fatalf("%s never observed the first leader", n.cfg.NodeID)
			}
			time.Sleep(20 * time.Millisecond)
		}
		before[n] = *n.lastLeaderChange.Load()
	}

	if err := oldLeader.Shutdown(); err != nil {
		t.Fatalf("shutdown leader: %v", err)
	}
	newLeader := waitForLeader(t, survivors...)

	deadline := time.Now().Add(5 * time.Second)
	for {
		st, err := newLeader.Status()
		if err != nil {
			t.Fatalf("Status: %v", err)
		}
		if st.LeaderID == newLeader.cfg.NodeID && st.LastLeaderChangeAt != nil && st.LastLeaderChangeAt.After(before[newLeader]) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("LastLeaderChangeAt = %v, want after %v (leader %q)", st.LastLeaderChangeAt, before[newLeader], st.LeaderID)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestLastContactMs(t *testing.T) {
	if got := lastContactMs(raft.Leader, time.Now().Add(-time.Hour)); got != 0 {
		t.Fatalf("leader = %d, want 0", got)
	}
	if got := lastContactMs(raft.Follower, time.Time{}); got != -1 {
		t.Fatalf("never contacted = %d, want -1", got)
	}
	if got := lastContactMs(raft.Follower, time.Now().Add(-1500*time.Millisecond)); got < 1500 || got > 2500 {
		t.Fatalf("1.5s ago = %d ms", got)
	}
}

func TestStatUint(t *testing.T) {
	stats := map[string]string{"ok": "42", "bad": "never"}
	if got := statUint(stats, "ok"); got != 42 {
		t.Fatalf("ok = %d", got)
	}
	if got := statUint(stats, "bad"); got != 0 {
		t.Fatalf("bad = %d, want 0", got)
	}
	if got := statUint(stats, "missing"); got != 0 {
		t.Fatalf("missing = %d, want 0", got)
	}
}
