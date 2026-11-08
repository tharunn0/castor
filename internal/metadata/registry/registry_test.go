package registry

import (
	"sync"
	"testing"
	"time"

	castorv1 "github.com/tharunn0/castor/api/gen/go/castor/v1"
)

func TestRegistry_RegisterAndHeartbeat(t *testing.T) {
	now := time.Date(2026, 9, 27, 10, 0, 0, 0, time.UTC)
	reg := New(
		WithOfflineTimeout(10*time.Second),
		WithNowFunc(func() time.Time { return now }),
	)

	// 1. Validation errors
	if err := reg.Register("", "10.0.0.1:9101", 1000, 500); err == nil {
		t.Fatal("expected error registering with empty node ID")
	}
	if err := reg.Register("node-1", "", 1000, 500); err == nil {
		t.Fatal("expected error registering with empty grpc address")
	}

	// 2. Successful registration
	if err := reg.Register("node-1", "10.0.0.1:9101", 1000, 500); err != nil {
		t.Fatalf("failed to register node: %v", err)
	}

	node, ok := reg.GetNode("node-1")
	if !ok {
		t.Fatal("expected node-1 to exist")
	}
	if node.Status != castorv1.NodeStatus_NODE_STATUS_HEALTHY {
		t.Fatalf("expected HEALTHY, got %v", node.Status)
	}
	if node.FreeRatio != 0.5 {
		t.Fatalf("expected FreeRatio 0.5, got %f", node.FreeRatio)
	}

	// 3. Update via Heartbeat
	if err := reg.Heartbeat(HeartbeatInfo{NodeID: "node-1", GRPCAddress: "10.0.0.1:9101", TotalBytes: 1000, FreeBytes: 20, Timestamp: now}); err != nil {
		t.Fatalf("failed to process heartbeat: %v", err)
	}

	node, _ = reg.GetNode("node-1")
	if node.Status != castorv1.NodeStatus_NODE_STATUS_DEGRADED {
		t.Fatalf("expected DEGRADED (<5%% space), got %v", node.Status)
	}

	// 4. Auto-register on heartbeat
	if err := reg.Heartbeat(HeartbeatInfo{NodeID: "node-2", GRPCAddress: "10.0.0.2:9102", TotalBytes: 2000, FreeBytes: 1500, Timestamp: now}); err != nil {
		t.Fatalf("failed to auto-register node-2: %v", err)
	}

	active := reg.GetActiveNodes()
	if len(active) != 2 {
		t.Fatalf("expected 2 active nodes, got %d", len(active))
	}
}

func TestRegistry_OfflineTransition(t *testing.T) {
	currentTime := time.Date(2026, 9, 27, 10, 0, 0, 0, time.UTC)
	reg := New(
		WithOfflineTimeout(5*time.Second),
		WithNowFunc(func() time.Time { return currentTime }),
	)

	_ = reg.Register("node-1", "10.0.0.1:9101", 1000, 500)
	_ = reg.Register("node-2", "10.0.0.2:9102", 1000, 500)

	// Advance time past offline timeout for node-1 only
	currentTime = currentTime.Add(6 * time.Second)
	_ = reg.Heartbeat(HeartbeatInfo{NodeID: "node-2", GRPCAddress: "10.0.0.2:9102", TotalBytes: 1000, FreeBytes: 500, Timestamp: currentTime})

	active := reg.GetActiveNodes()
	if len(active) != 1 {
		t.Fatalf("expected 1 active node after timeout, got %d", len(active))
	}
	if active[0].NodeId != "node-2" {
		t.Fatalf("expected node-2 to be active, got %s", active[0].NodeId)
	}

	all := reg.GetAllNodes()
	if len(all) != 2 {
		t.Fatalf("expected 2 total nodes in GetAllNodes, got %d", len(all))
	}

	node1, _ := reg.GetNode("node-1")
	if node1.Status != castorv1.NodeStatus_NODE_STATUS_OFFLINE {
		t.Fatalf("expected node-1 to be OFFLINE, got %v", node1.Status)
	}
}

func TestRegistry_Concurrency(t *testing.T) {
	reg := New()
	var wg sync.WaitGroup

	for i := range 10 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			nodeID := "node-" + string(rune('a'+id))
			addr := "10.0.0." + string(rune('1'+id)) + ":9101"
			for range 50 {
				_ = reg.Heartbeat(HeartbeatInfo{NodeID: nodeID, GRPCAddress: addr, TotalBytes: 10000, FreeBytes: 5000, Timestamp: time.Now()})
				_ = reg.GetActiveNodes()
			}
		}(i)
	}

	wg.Wait()
	if len(reg.GetActiveNodes()) != 10 {
		t.Fatalf("expected 10 active nodes, got %d", len(reg.GetActiveNodes()))
	}
}

func TestRegistry_HeartbeatStoresInventoryFields(t *testing.T) {
	now := time.Date(2026, 11, 8, 10, 0, 0, 0, time.UTC)
	reg := New(WithNowFunc(func() time.Time { return now }))

	if err := reg.Heartbeat(HeartbeatInfo{
		NodeID: "data-0", GRPCAddress: "data-0:9101", TotalBytes: 1000, FreeBytes: 900,
		ChunkCount: 4812, StagingFiles: 2, Zone: "us-central1-a", Timestamp: now,
	}); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}

	node, ok := reg.GetNode("data-0")
	if !ok {
		t.Fatal("data-0 not registered")
	}
	if node.ChunkCount != 4812 || node.StagingFiles != 2 || node.Zone != "us-central1-a" {
		t.Fatalf("inventory = %d/%d/%q", node.ChunkCount, node.StagingFiles, node.Zone)
	}
	if node.Status != castorv1.NodeStatus_NODE_STATUS_HEALTHY || node.StatusReason != "" {
		t.Fatalf("status = %v reason %q, want HEALTHY with no reason", node.Status, node.StatusReason)
	}

	// A later heartbeat replaces the values rather than accumulating them.
	_ = reg.Heartbeat(HeartbeatInfo{NodeID: "data-0", TotalBytes: 1000, FreeBytes: 900, ChunkCount: 10, Timestamp: now})
	node, _ = reg.GetNode("data-0")
	if node.ChunkCount != 10 || node.StagingFiles != 0 || node.Zone != "" || node.GrpcAddress != "data-0:9101" {
		t.Fatalf("after second heartbeat: %+v", node)
	}
}

func TestRegistry_StatusReason(t *testing.T) {
	now := time.Date(2026, 11, 8, 10, 0, 0, 0, time.UTC)
	reg := New(
		WithOfflineTimeout(9*time.Second),
		WithNowFunc(func() time.Time { return now }),
	)

	_ = reg.Heartbeat(HeartbeatInfo{NodeID: "offline", GRPCAddress: "a:1", TotalBytes: 1000, FreeBytes: 10, Timestamp: now.Add(-12500 * time.Millisecond)})
	_ = reg.Heartbeat(HeartbeatInfo{NodeID: "full", GRPCAddress: "b:1", TotalBytes: 1000, FreeBytes: 40, Timestamp: now})
	_ = reg.Heartbeat(HeartbeatInfo{NodeID: "almost", GRPCAddress: "c:1", TotalBytes: 1000, FreeBytes: 49, Timestamp: now})
	_ = reg.Heartbeat(HeartbeatInfo{NodeID: "ok", GRPCAddress: "d:1", TotalBytes: 1000, FreeBytes: 50, Timestamp: now})

	tests := []struct {
		id         string
		wantStatus castorv1.NodeStatus
		wantReason string
	}{
		// OFFLINE wins over low disk.
		{id: "offline", wantStatus: castorv1.NodeStatus_NODE_STATUS_OFFLINE, wantReason: "no heartbeat for 12s"},
		{id: "full", wantStatus: castorv1.NodeStatus_NODE_STATUS_DEGRADED, wantReason: "disk 96% full (free < 5%)"},
		// 95.1% used is reported as 95%, never rounded up past the real value.
		{id: "almost", wantStatus: castorv1.NodeStatus_NODE_STATUS_DEGRADED, wantReason: "disk 95% full (free < 5%)"},
		{id: "ok", wantStatus: castorv1.NodeStatus_NODE_STATUS_HEALTHY, wantReason: ""},
	}
	for _, tt := range tests {
		node, ok := reg.GetNode(tt.id)
		if !ok {
			t.Fatalf("%s not found", tt.id)
		}
		if node.Status != tt.wantStatus || node.StatusReason != tt.wantReason {
			t.Errorf("%s: status %v reason %q, want %v %q", tt.id, node.Status, node.StatusReason, tt.wantStatus, tt.wantReason)
		}
	}
}
