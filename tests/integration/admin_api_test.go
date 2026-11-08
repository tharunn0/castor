package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/tharunn0/castor/internal/adminhttp"
	dataadmin "github.com/tharunn0/castor/internal/data/admin"
	dataconfig "github.com/tharunn0/castor/internal/data/config"
	"github.com/tharunn0/castor/internal/data/heartbeat"
	metaadmin "github.com/tharunn0/castor/internal/metadata/admin"
)

const adminTestToken = "integration-admin-token"

func startAdminServer(t *testing.T, register func(*http.ServeMux)) string {
	t.Helper()
	mux := http.NewServeMux()
	register(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv.URL
}

// adminGet fetches an admin endpoint with the token and decodes the JSON body.
func adminGet(t *testing.T, url string, out any) int {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set(adminhttp.TokenHeader, adminTestToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	if out != nil && resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			t.Fatalf("decode %s: %v", url, err)
		}
	}
	return resp.StatusCode
}

type adminNodesBody struct {
	Counts struct {
		Total, Healthy, Degraded, Offline int
	} `json:"counts"`
	Nodes []struct {
		NodeID                string `json:"node_id"`
		GRPCAddress           string `json:"grpc_address"`
		Status                string `json:"status"`
		ChunkCount            int64  `json:"chunk_count"`
		StagingFiles          int32  `json:"staging_files"`
		Zone                  string `json:"zone"`
		ExcludedFromPlacement bool   `json:"excluded_from_placement"`
	} `json:"nodes"`
}

func TestIntegration_AdminAPI(t *testing.T) {
	meta := startHealingMetadataCluster(t, "meta-admin", time.Hour, time.Hour)
	defer meta.cleanup()

	metaURL := startAdminServer(t, metaadmin.New(meta.raft, meta.store, meta.registry, adminTestToken).Register)

	ids := []string{"data-admin-1", "data-admin-2", "data-admin-3"}
	dataURLs := make(map[string]string, len(ids))
	for _, id := range ids {
		node := startHealingDataNode(t, id)
		t.Cleanup(node.cleanup)

		syncer := heartbeat.NewSyncer(dataconfig.NodeConfig{
			NodeId:            id,
			AdvertiseAddr:     node.addr,
			MetadataNodes:     []string{meta.addr},
			HeartbeatInterval: 50 * time.Millisecond,
			Zone:              "zone-test",
		}, node.store, heartbeat.WithLogger(newTestLogger()))
		syncer.Start(context.Background())
		t.Cleanup(func() { _ = syncer.Stop() })

		dataURLs[id] = startAdminServer(t, dataadmin.New(node.store, dataadmin.NodeInfo{NodeID: id, AdvertiseAddr: node.addr}, adminTestToken).Register)
	}

	for _, u := range []string{metaURL + "/admin/raft/status", dataURLs[ids[0]] + "/admin/node/storage"} {
		resp, err := http.Get(u)
		if err != nil {
			t.Fatalf("GET %s: %v", u, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("GET %s without token = %d, want 401", u, resp.StatusCode)
		}
	}

	var raftStatus struct {
		NodeID   string `json:"node_id"`
		Role     string `json:"role"`
		LeaderID string `json:"leader_id"`
		Term     uint64 `json:"term"`
		Peers    []struct {
			NodeID   string `json:"node_id"`
			IsLeader bool   `json:"is_leader"`
		} `json:"peers"`
	}
	if code := adminGet(t, metaURL+"/admin/raft/status", &raftStatus); code != http.StatusOK {
		t.Fatalf("raft/status = %d", code)
	}
	if raftStatus.Role != "LEADER" || raftStatus.LeaderID != "meta-admin" || raftStatus.Term < 1 ||
		len(raftStatus.Peers) != 1 || !raftStatus.Peers[0].IsLeader {
		t.Fatalf("raft/status = %+v", raftStatus)
	}

	waitForNodes := func(desc string, ok func(adminNodesBody) bool) adminNodesBody {
		t.Helper()
		var body adminNodesBody
		deadline := time.Now().Add(5 * time.Second)
		for {
			body = adminNodesBody{}
			if code := adminGet(t, metaURL+"/admin/nodes", &body); code == http.StatusOK && ok(body) {
				return body
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s: %+v", desc, body)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	nodes := waitForNodes("3 healthy nodes after a heartbeat", func(b adminNodesBody) bool {
		if b.Counts.Healthy != 3 {
			return false
		}
		for _, n := range b.Nodes {
			if n.Zone != "zone-test" {
				return false
			}
		}
		return true
	})
	for i, n := range nodes.Nodes {
		if n.NodeID != ids[i] || n.Zone != "zone-test" || n.ChunkCount != 0 || n.ExcludedFromPlacement {
			t.Fatalf("nodes[%d] before upload = %+v", i, n)
		}
	}

	s3Client, _, gwCleanup := startHealingS3Gateway(t, meta, nil, 3)
	defer gwCleanup()

	ctx := context.Background()
	bucket := "admin-api-bucket"
	if _, err := s3Client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	const payloadSize = 9 << 20
	payload := make([]byte, payloadSize)
	if _, err := rand.Read(payload); err != nil {
		t.Fatalf("rand: %v", err)
	}
	for _, key := range []string{"copy-1.bin", "copy-2.bin"} {
		if _, err := s3Client.PutObject(ctx, &s3.PutObjectInput{
			Bucket:        aws.String(bucket),
			Key:           aws.String(key),
			Body:          bytes.NewReader(payload),
			ContentLength: aws.Int64(payloadSize),
		}); err != nil {
			t.Fatalf("PutObject %s: %v", key, err)
		}
	}

	var stats struct {
		Cached       bool   `json:"cached"`
		AppliedIndex uint64 `json:"applied_index"`
		Buckets      int64  `json:"buckets"`
		Objects      int64  `json:"objects"`
		ChunkRefs    int64  `json:"chunk_refs"`
		UniqueChunks int64  `json:"unique_chunks"`
		LogicalBytes int64  `json:"logical_bytes"`
		UniqueBytes  int64  `json:"unique_bytes"`
		StoredBytes  int64  `json:"stored_bytes"`
		Dedup        struct {
			BytesSaved   int64   `json:"bytes_saved"`
			SavingsRatio float64 `json:"savings_ratio"`
			Factor       float64 `json:"factor"`
		} `json:"dedup"`
		Replication struct {
			UnderReplicatedChunks int64 `json:"under_replicated_chunks"`
			ZeroReplicaChunks     int64 `json:"zero_replica_chunks"`
		} `json:"replication"`
		Quarantine struct {
			Chunks int64 `json:"chunks"`
		} `json:"quarantine"`
	}
	if code := adminGet(t, metaURL+"/admin/stats/storage?refresh=true", &stats); code != http.StatusOK {
		t.Fatalf("stats/storage = %d", code)
	}
	if stats.Cached || stats.AppliedIndex == 0 {
		t.Fatalf("stats freshness: cached=%v applied_index=%d", stats.Cached, stats.AppliedIndex)
	}
	if stats.Buckets != 1 || stats.Objects != 2 || stats.ChunkRefs != 6 || stats.UniqueChunks != 3 {
		t.Fatalf("buckets/objects/refs/unique = %d/%d/%d/%d, want 1/2/6/3",
			stats.Buckets, stats.Objects, stats.ChunkRefs, stats.UniqueChunks)
	}
	if stats.LogicalBytes != 2*payloadSize || stats.UniqueBytes != payloadSize || stats.StoredBytes != 3*payloadSize {
		t.Fatalf("logical/unique/stored = %d/%d/%d", stats.LogicalBytes, stats.UniqueBytes, stats.StoredBytes)
	}
	if stats.Dedup.BytesSaved != payloadSize || stats.Dedup.SavingsRatio != 0.5 || stats.Dedup.Factor != 2 {
		t.Fatalf("dedup = %+v", stats.Dedup)
	}
	if stats.Replication.UnderReplicatedChunks != 0 || stats.Replication.ZeroReplicaChunks != 0 || stats.Quarantine.Chunks != 0 {
		t.Fatalf("replication/quarantine = %+v / %+v", stats.Replication, stats.Quarantine)
	}

	var cachedStats struct {
		Cached bool `json:"cached"`
	}
	adminGet(t, metaURL+"/admin/stats/storage", &cachedStats)
	if !cachedStats.Cached {
		t.Fatal("second stats call within TTL was not served from cache")
	}

	waitForNodes("chunk counts from heartbeats", func(b adminNodesBody) bool {
		for _, n := range b.Nodes {
			if n.ChunkCount != 3 || n.StagingFiles != 0 {
				return false
			}
		}
		return len(b.Nodes) == 3
	})

	for _, id := range ids {
		var nodeStorage struct {
			NodeID    string `json:"node_id"`
			Inventory struct {
				ChunkCount   int64 `json:"chunk_count"`
				ChunkBytes   int64 `json:"chunk_bytes"`
				StagingFiles int64 `json:"staging_files"`
			} `json:"inventory"`
			Counters struct {
				ChunkCount   int64 `json:"chunk_count"`
				StagingFiles int32 `json:"staging_files"`
			} `json:"counters"`
			Filesystem struct {
				TotalBytes uint64 `json:"total_bytes"`
			} `json:"filesystem"`
		}
		url := fmt.Sprintf("%s/admin/node/storage?refresh=true", dataURLs[id])
		if code := adminGet(t, url, &nodeStorage); code != http.StatusOK {
			t.Fatalf("%s node/storage = %d", id, code)
		}
		if nodeStorage.NodeID != id || nodeStorage.Inventory.ChunkCount != 3 || nodeStorage.Inventory.ChunkBytes != payloadSize ||
			nodeStorage.Inventory.StagingFiles != 0 || nodeStorage.Filesystem.TotalBytes == 0 {
			t.Fatalf("%s node/storage = %+v", id, nodeStorage)
		}
		if nodeStorage.Counters.ChunkCount != nodeStorage.Inventory.ChunkCount || nodeStorage.Counters.StagingFiles != 0 {
			t.Fatalf("%s counters %+v drift from the walk %+v", id, nodeStorage.Counters, nodeStorage.Inventory)
		}
	}
}
