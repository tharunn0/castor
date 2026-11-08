package admin

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	castorv1 "github.com/tharunn0/castor/api/gen/go/castor/v1"
	"github.com/tharunn0/castor/internal/adminhttp"
	"github.com/tharunn0/castor/internal/metadata/consensus"
	"github.com/tharunn0/castor/internal/metadata/registry"
	"github.com/tharunn0/castor/internal/metadata/store"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	_ RaftSource  = (*consensus.RaftNode)(nil)
	_ StoreSource = (*store.Store)(nil)
	_ NodeLister  = (*registry.Registry)(nil)
)

type fakeRaft struct {
	status consensus.Status
	err    error
}

func (f fakeRaft) Status() (consensus.Status, error) { return f.status, f.err }
func (f fakeRaft) IsLeader() bool                    { return f.status.Role == "LEADER" }
func (f fakeRaft) LeaderID() string                  { return f.status.LeaderID }
func (f fakeRaft) LeaderAddr() string                { return f.status.LeaderRaftAddr }
func (f fakeRaft) AppliedIndex() uint64              { return f.status.AppliedIndex }

type fakeSizes struct{ lsm, vlog int64 }

func (f fakeSizes) Size() (int64, int64) { return f.lsm, f.vlog }
func (f fakeSizes) StorageStats(context.Context, int) (store.StorageStats, error) {
	return store.StorageStats{}, nil
}

func serve(t *testing.T, h *Handler, method, path, token string) *httptest.ResponseRecorder {
	t.Helper()
	mux := http.NewServeMux()
	h.Register(mux)
	req := httptest.NewRequest(method, path, nil)
	if token != "" {
		req.Header.Set(adminhttp.TokenHeader, token)
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

func errorCode(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var body adminhttp.ErrorBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode error body %q: %v", rec.Body.String(), err)
	}
	return body.Error.Code
}

func TestRaftStatus_Shape(t *testing.T) {
	changed := time.Date(2026, 11, 8, 15, 42, 31, 999, time.FixedZone("IST", 5*3600+1800))
	h := New(fakeRaft{status: consensus.Status{
		NodeID:             "metadata-1",
		Role:               "LEADER",
		Term:               14,
		LeaderID:           "metadata-1",
		LeaderRaftAddr:     "metadata-1.metadata:9091",
		RaftAddr:           "metadata-1.metadata:9091",
		CommitIndex:        1284551,
		AppliedIndex:       1284550,
		LastLogIndex:       1284552,
		LastLogTerm:        14,
		LastSnapshotIndex:  1280000,
		LastContactMs:      0,
		LastLeaderChangeAt: &changed,
		Peers: []consensus.Peer{
			{NodeID: "metadata-0", RaftAddr: "metadata-0.metadata:9091", Suffrage: "VOTER"},
			{NodeID: "metadata-1", RaftAddr: "metadata-1.metadata:9091", Suffrage: "VOTER", IsLeader: true},
		},
	}}, fakeSizes{lsm: 2061584302, vlog: 104857600}, nil, "")

	rec := serve(t, h, http.MethodGet, "/admin/raft/status", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}

	var got map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	want := map[string]any{
		"node_id":               "metadata-1",
		"role":                  "LEADER",
		"term":                  float64(14),
		"leader_id":             "metadata-1",
		"leader_raft_addr":      "metadata-1.metadata:9091",
		"raft_addr":             "metadata-1.metadata:9091",
		"commit_index":          float64(1284551),
		"applied_index":         float64(1284550),
		"last_log_index":        float64(1284552),
		"last_log_term":         float64(14),
		"last_snapshot_index":   float64(1280000),
		"last_contact_ms":       float64(0),
		"last_leader_change_at": "2026-11-08T10:12:31Z",
		"lsm_bytes":             float64(2061584302),
		"vlog_bytes":            float64(104857600),
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %#v, want %#v", k, got[k], v)
		}
	}
	if len(got) != len(want)+1 { // +1 for peers
		t.Errorf("unexpected key set: %v", got)
	}

	peers, ok := got["peers"].([]any)
	if !ok || len(peers) != 2 {
		t.Fatalf("peers = %#v", got["peers"])
	}
	p1 := peers[1].(map[string]any)
	if p1["node_id"] != "metadata-1" || p1["raft_addr"] != "metadata-1.metadata:9091" || p1["suffrage"] != "VOTER" || p1["is_leader"] != true {
		t.Fatalf("peers[1] = %#v", p1)
	}
	if peers[0].(map[string]any)["is_leader"] != false {
		t.Fatalf("peers[0] = %#v", peers[0])
	}
}

func TestRaftStatus_NullsAndEmptyPeers(t *testing.T) {
	h := New(fakeRaft{status: consensus.Status{NodeID: "metadata-2", Role: "CANDIDATE", LastContactMs: -1}}, fakeSizes{}, nil, "")

	rec := serve(t, h, http.MethodGet, "/admin/raft/status", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	body := rec.Body.String()
	for _, frag := range []string{`"last_leader_change_at":null`, `"peers":[]`, `"last_contact_ms":-1`, `"leader_id":""`} {
		if !strings.Contains(body, frag) {
			t.Errorf("body missing %s: %s", frag, body)
		}
	}
}

func TestRaftStatus_Token(t *testing.T) {
	h := New(fakeRaft{status: consensus.Status{NodeID: "metadata-1"}}, fakeSizes{}, nil, "admin-secret")

	if rec := serve(t, h, http.MethodGet, "/admin/raft/status", ""); rec.Code != http.StatusUnauthorized || errorCode(t, rec) != adminhttp.CodeUnauthorized {
		t.Fatalf("no token: status = %d, body %s", rec.Code, rec.Body.String())
	}
	if rec := serve(t, h, http.MethodGet, "/admin/raft/status", "wrong"); rec.Code != http.StatusUnauthorized {
		t.Fatalf("wrong token: status = %d", rec.Code)
	}
	if rec := serve(t, h, http.MethodGet, "/admin/raft/status", "admin-secret"); rec.Code != http.StatusOK {
		t.Fatalf("right token: status = %d", rec.Code)
	}
}

func TestRaftStatus_MethodNotAllowed(t *testing.T) {
	h := New(fakeRaft{}, fakeSizes{}, nil, "admin-secret")

	rec := serve(t, h, http.MethodPost, "/admin/raft/status", "admin-secret")
	if rec.Code != http.StatusMethodNotAllowed || errorCode(t, rec) != adminhttp.CodeMethodNotAllowed {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}

	// The token is checked first so unauthenticated callers learn nothing.
	if rec := serve(t, h, http.MethodPost, "/admin/raft/status", ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("POST without token: status = %d", rec.Code)
	}
}

func TestRaftStatus_ErrorIsNotLeaked(t *testing.T) {
	h := New(fakeRaft{err: errors.New("raft is already shutdown: secret detail")}, fakeSizes{}, nil, "")

	rec := serve(t, h, http.MethodGet, "/admin/raft/status", "")
	if rec.Code != http.StatusInternalServerError || errorCode(t, rec) != adminhttp.CodeInternalError {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "secret detail") {
		t.Fatalf("internal error leaked: %s", rec.Body.String())
	}
}

type fakeNodes []*castorv1.NodeCapacity

func (f fakeNodes) GetAllNodes() []*castorv1.NodeCapacity { return f }

var leaderRaft = fakeRaft{status: consensus.Status{Role: "LEADER", LeaderID: "metadata-1", LeaderRaftAddr: "metadata-1.metadata:9091"}}

func TestListNodes_Leader(t *testing.T) {
	seen := time.Date(2026, 11, 8, 16, 0, 2, 0, time.FixedZone("IST", 5*3600+1800))
	nodes := fakeNodes{
		{NodeId: "data-2", GrpcAddress: "data-2:9101", Status: castorv1.NodeStatus_NODE_STATUS_OFFLINE, StatusReason: "no heartbeat for 12s", LastSeen: timestamppb.New(seen)},
		{
			NodeId: "data-0", GrpcAddress: "data-0:9101", Status: castorv1.NodeStatus_NODE_STATUS_HEALTHY,
			TotalBytes: 1000, FreeBytes: 900, FreeRatio: 0.9, ChunkCount: 4812, StagingFiles: 1, Zone: "zone-a",
			LastSeen: timestamppb.New(seen),
		},
		{NodeId: "data-1", GrpcAddress: "data-1:9101", Status: castorv1.NodeStatus_NODE_STATUS_DEGRADED, StatusReason: "disk 96% full (free < 5%)", LastSeen: timestamppb.New(seen)},
	}
	h := New(leaderRaft, fakeSizes{}, nodes, "")

	rec := serve(t, h, http.MethodGet, "/admin/nodes", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}

	var got struct {
		Counts map[string]int   `json:"counts"`
		Nodes  []map[string]any `json:"nodes"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	wantCounts := map[string]int{"total": 3, "healthy": 1, "degraded": 1, "offline": 1}
	for k, v := range wantCounts {
		if got.Counts[k] != v {
			t.Errorf("counts.%s = %d, want %d", k, got.Counts[k], v)
		}
	}

	if len(got.Nodes) != 3 {
		t.Fatalf("nodes = %d, want 3", len(got.Nodes))
	}
	for i, id := range []string{"data-0", "data-1", "data-2"} {
		if got.Nodes[i]["node_id"] != id {
			t.Fatalf("nodes[%d] = %v, want sorted by node_id", i, got.Nodes[i]["node_id"])
		}
	}

	want0 := map[string]any{
		"node_id": "data-0", "grpc_address": "data-0:9101", "status": "HEALTHY", "status_reason": "",
		"total_bytes": float64(1000), "free_bytes": float64(900), "free_ratio": 0.9,
		"chunk_count": float64(4812), "staging_files": float64(1), "zone": "zone-a",
		"last_heartbeat_at": "2026-11-08T10:30:02Z", "excluded_from_placement": false,
	}
	if len(got.Nodes[0]) != len(want0) {
		t.Errorf("unexpected key set: %v", got.Nodes[0])
	}
	for k, v := range want0 {
		if got.Nodes[0][k] != v {
			t.Errorf("nodes[0].%s = %#v, want %#v", k, got.Nodes[0][k], v)
		}
	}

	if got.Nodes[1]["status"] != "DEGRADED" || got.Nodes[1]["status_reason"] != "disk 96% full (free < 5%)" || got.Nodes[1]["excluded_from_placement"] != false {
		t.Errorf("degraded node = %v", got.Nodes[1])
	}
	if got.Nodes[2]["status"] != "OFFLINE" || got.Nodes[2]["status_reason"] != "no heartbeat for 12s" || got.Nodes[2]["excluded_from_placement"] != true {
		t.Errorf("offline node = %v", got.Nodes[2])
	}
}

func TestListNodes_LeaderWithEmptyRegistry(t *testing.T) {
	h := New(leaderRaft, fakeSizes{}, fakeNodes{}, "")

	rec := serve(t, h, http.MethodGet, "/admin/nodes", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	if body := rec.Body.String(); !strings.Contains(body, `"nodes":[]`) || !strings.Contains(body, `"total":0`) {
		t.Fatalf("body = %s", body)
	}
}

func TestListNodes_FollowerRedirectsToLeader(t *testing.T) {
	follower := fakeRaft{status: consensus.Status{Role: "FOLLOWER", LeaderID: "metadata-1", LeaderRaftAddr: "metadata-1.metadata:9091"}}
	h := New(follower, fakeSizes{}, fakeNodes{{NodeId: "stale"}}, "")

	rec := serve(t, h, http.MethodGet, "/admin/nodes", "")
	if rec.Code != http.StatusMisdirectedRequest {
		t.Fatalf("status = %d, want 421", rec.Code)
	}
	var body struct {
		Error          adminhttp.ErrorDetail `json:"error"`
		LeaderID       string                `json:"leader_id"`
		LeaderRaftAddr string                `json:"leader_raft_addr"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.Error.Code != CodeNotLeader || body.LeaderID != "metadata-1" || body.LeaderRaftAddr != "metadata-1.metadata:9091" {
		t.Fatalf("body = %s", rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "stale") {
		t.Fatalf("follower leaked its registry: %s", rec.Body.String())
	}
}

func TestListNodes_NoLeader(t *testing.T) {
	h := New(fakeRaft{status: consensus.Status{Role: "CANDIDATE"}}, fakeSizes{}, fakeNodes{}, "")

	rec := serve(t, h, http.MethodGet, "/admin/nodes", "")
	if rec.Code != http.StatusServiceUnavailable || errorCode(t, rec) != CodeNoLeader {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
}

func TestListNodes_TokenAndMethod(t *testing.T) {
	h := New(leaderRaft, fakeSizes{}, fakeNodes{}, "admin-secret")

	if rec := serve(t, h, http.MethodGet, "/admin/nodes", ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("no token: status = %d", rec.Code)
	}
	if rec := serve(t, h, http.MethodDelete, "/admin/nodes", "admin-secret"); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("DELETE: status = %d", rec.Code)
	}
	if rec := serve(t, h, http.MethodGet, "/admin/nodes", "admin-secret"); rec.Code != http.StatusOK {
		t.Fatalf("right token: status = %d", rec.Code)
	}
}

type fakeStatsStore struct {
	fakeSizes
	stats      store.StorageStats
	err        error
	calls      *atomic.Int32
	gotTargets *atomic.Int32
}

func (f fakeStatsStore) StorageStats(_ context.Context, targetReplicas int) (store.StorageStats, error) {
	f.calls.Add(1)
	f.gotTargets.Store(int32(targetReplicas))
	return f.stats, f.err
}

func newFakeStatsStore(st store.StorageStats, err error) fakeStatsStore {
	return fakeStatsStore{stats: st, err: err, calls: &atomic.Int32{}, gotTargets: &atomic.Int32{}}
}

func TestStorageStats_Shape(t *testing.T) {
	orphaned := time.Date(2026, 11, 8, 4, 0, 0, 0, time.FixedZone("IST", 5*3600+1800))
	fs := newFakeStatsStore(store.StorageStats{
		Buckets: 12, Objects: 142050, DeletedObjects: 310, ChunkRefs: 450000,
		UniqueChunks: 310000, LogicalBytes: 1843200000000, UniqueBytes: 1270000000000, StoredBytes: 3810000000000,
		TargetReplicas: 3, UnderReplicatedChunks: 25, ZeroReplicaChunks: 1,
		QuarantineChunks: 1250, QuarantineBytes: 5242880000, OldestOrphanedAt: &orphaned,
		PendingUploads: 2,
	}, nil)
	raft := fakeRaft{status: consensus.Status{Role: "FOLLOWER", AppliedIndex: 1284551}}
	h := New(raft, fs, nil, "")

	rec := serve(t, h, http.MethodGet, "/admin/stats/storage", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	if got := fs.gotTargets.Load(); got != 3 {
		t.Fatalf("targetReplicas = %d, want default 3", got)
	}

	var got map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	want := map[string]any{
		"applied_index": float64(1284551), "cached": false,
		"buckets": float64(12), "objects": float64(142050), "deleted_objects": float64(310),
		"chunk_refs": float64(450000), "unique_chunks": float64(310000),
		"logical_bytes": float64(1843200000000), "unique_bytes": float64(1270000000000), "stored_bytes": float64(3810000000000),
		"dedup":       map[string]any{"bytes_saved": float64(573200000000), "savings_ratio": 0.311, "factor": 1.4513},
		"replication": map[string]any{"target_replicas": float64(3), "under_replicated_chunks": float64(25), "zero_replica_chunks": float64(1)},
		"quarantine":  map[string]any{"chunks": float64(1250), "bytes": float64(5242880000), "oldest_orphaned_at": "2026-11-07T22:30:00Z"},
		"multipart":   map[string]any{"pending_uploads": float64(2)},
	}
	for k, v := range want {
		if !reflect.DeepEqual(got[k], v) {
			t.Errorf("%s = %#v, want %#v", k, got[k], v)
		}
	}
	// Remaining keys: computed_at and scan_duration_ms.
	if len(got) != len(want)+2 {
		t.Errorf("unexpected key set: %v", got)
	}
	if _, err := time.Parse(time.RFC3339, got["computed_at"].(string)); err != nil || !strings.HasSuffix(got["computed_at"].(string), "Z") {
		t.Errorf("computed_at = %v, want RFC 3339 UTC", got["computed_at"])
	}
	if d, ok := got["scan_duration_ms"].(float64); !ok || d < 0 {
		t.Errorf("scan_duration_ms = %v", got["scan_duration_ms"])
	}
}

func TestStorageStats_EmptyStoreNoDivideByZero(t *testing.T) {
	h := New(leaderRaft, newFakeStatsStore(store.StorageStats{TargetReplicas: 3}, nil), nil, "")

	rec := serve(t, h, http.MethodGet, "/admin/stats/storage", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	body := rec.Body.String()
	for _, frag := range []string{`"dedup":{"bytes_saved":0,"savings_ratio":0,"factor":0}`, `"oldest_orphaned_at":null`} {
		if !strings.Contains(body, frag) {
			t.Errorf("body missing %s: %s", frag, body)
		}
	}
}

func TestStorageStats_CachedAndRefresh(t *testing.T) {
	fs := newFakeStatsStore(store.StorageStats{Objects: 1}, nil)
	h := New(leaderRaft, fs, nil, "", WithTargetReplicas(2))

	cachedFlag := func(path string) bool {
		t.Helper()
		rec := serve(t, h, http.MethodGet, path, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: status = %d", path, rec.Code)
		}
		var body struct {
			Cached bool `json:"cached"`
		}
		_ = json.Unmarshal(rec.Body.Bytes(), &body)
		return body.Cached
	}

	if cachedFlag("/admin/stats/storage") {
		t.Fatal("first call reported cached")
	}
	if !cachedFlag("/admin/stats/storage") {
		t.Fatal("second call within TTL not cached")
	}
	if cachedFlag("/admin/stats/storage?refresh=true") {
		t.Fatal("refresh=true reported cached")
	}
	if !cachedFlag("/admin/stats/storage?refresh=false") {
		t.Fatal("refresh=false should use the cache")
	}
	if got := fs.calls.Load(); got != 2 {
		t.Fatalf("scans = %d, want 2", got)
	}
	if got := fs.gotTargets.Load(); got != 2 {
		t.Fatalf("targetReplicas = %d, want 2 from WithTargetReplicas", got)
	}
}

func TestStorageStats_TTLExpiry(t *testing.T) {
	fs := newFakeStatsStore(store.StorageStats{}, nil)
	h := New(leaderRaft, fs, nil, "", WithStatsTTL(20*time.Millisecond))

	serve(t, h, http.MethodGet, "/admin/stats/storage", "")
	time.Sleep(30 * time.Millisecond)
	serve(t, h, http.MethodGet, "/admin/stats/storage", "")
	if got := fs.calls.Load(); got != 2 {
		t.Fatalf("scans = %d, want 2 after TTL expiry", got)
	}
}

func TestStorageStats_BadRefresh(t *testing.T) {
	fs := newFakeStatsStore(store.StorageStats{}, nil)
	h := New(leaderRaft, fs, nil, "")

	rec := serve(t, h, http.MethodGet, "/admin/stats/storage?refresh=yes", "")
	if rec.Code != http.StatusBadRequest || errorCode(t, rec) != CodeBadRequest {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	if fs.calls.Load() != 0 {
		t.Fatal("bad request still scanned")
	}
}

func TestStorageStats_ErrorNotLeakedOrCached(t *testing.T) {
	fs := newFakeStatsStore(store.StorageStats{}, errors.New("badger: secret detail"))
	h := New(leaderRaft, fs, nil, "")

	for range 2 {
		rec := serve(t, h, http.MethodGet, "/admin/stats/storage", "")
		if rec.Code != http.StatusInternalServerError || errorCode(t, rec) != adminhttp.CodeInternalError {
			t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
		}
		if strings.Contains(rec.Body.String(), "secret detail") {
			t.Fatalf("internal error leaked: %s", rec.Body.String())
		}
	}
	if got := fs.calls.Load(); got != 2 {
		t.Fatalf("scans = %d, want 2 (errors are not cached)", got)
	}
}

func TestStorageStats_TokenAndMethod(t *testing.T) {
	h := New(leaderRaft, newFakeStatsStore(store.StorageStats{}, nil), nil, "admin-secret")

	if rec := serve(t, h, http.MethodGet, "/admin/stats/storage", ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("no token: status = %d", rec.Code)
	}
	if rec := serve(t, h, http.MethodPost, "/admin/stats/storage", "admin-secret"); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST: status = %d", rec.Code)
	}
	if rec := serve(t, h, http.MethodGet, "/admin/stats/storage", "admin-secret"); rec.Code != http.StatusOK {
		t.Fatalf("right token: status = %d", rec.Code)
	}
}

func TestDedup(t *testing.T) {
	tests := []struct {
		logical, unique int64
		want            dedupView
	}{
		{0, 0, dedupView{}},
		{100, 100, dedupView{BytesSaved: 0, SavingsRatio: 0, Factor: 1}},
		{200, 100, dedupView{BytesSaved: 100, SavingsRatio: 0.5, Factor: 2}},
		// Pending multipart parts: unique without logical.
		{0, 50, dedupView{BytesSaved: -50, SavingsRatio: 0, Factor: 0}},
		{100, 150, dedupView{BytesSaved: -50, SavingsRatio: -0.5, Factor: 0.6667}},
	}
	for _, tt := range tests {
		if got := dedup(tt.logical, tt.unique); got != tt.want {
			t.Errorf("dedup(%d, %d) = %+v, want %+v", tt.logical, tt.unique, got, tt.want)
		}
	}
}
