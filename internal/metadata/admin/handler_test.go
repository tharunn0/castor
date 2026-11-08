package admin

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tharunn0/castor/internal/adminhttp"
	"github.com/tharunn0/castor/internal/metadata/consensus"
	"github.com/tharunn0/castor/internal/metadata/store"
)

var (
	_ RaftStatusSource = (*consensus.RaftNode)(nil)
	_ SizeSource       = (*store.Store)(nil)
)

type fakeRaft struct {
	status consensus.Status
	err    error
}

func (f fakeRaft) Status() (consensus.Status, error) { return f.status, f.err }

type fakeSizes struct{ lsm, vlog int64 }

func (f fakeSizes) Size() (int64, int64) { return f.lsm, f.vlog }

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
	}}, fakeSizes{lsm: 2061584302, vlog: 104857600}, "")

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
	h := New(fakeRaft{status: consensus.Status{NodeID: "metadata-2", Role: "CANDIDATE", LastContactMs: -1}}, fakeSizes{}, "")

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
	h := New(fakeRaft{status: consensus.Status{NodeID: "metadata-1"}}, fakeSizes{}, "admin-secret")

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
	h := New(fakeRaft{}, fakeSizes{}, "admin-secret")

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
	h := New(fakeRaft{err: errors.New("raft is already shutdown: secret detail")}, fakeSizes{}, "")

	rec := serve(t, h, http.MethodGet, "/admin/raft/status", "")
	if rec.Code != http.StatusInternalServerError || errorCode(t, rec) != adminhttp.CodeInternalError {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "secret detail") {
		t.Fatalf("internal error leaked: %s", rec.Body.String())
	}
}
