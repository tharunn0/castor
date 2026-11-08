package admin

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tharunn0/castor/internal/adminhttp"
	"github.com/tharunn0/castor/internal/data/storage"
)

var _ StorageSource = (*storage.Storage)(nil)

type fakeStore struct {
	fs        storage.FSStats
	fsErr     error
	inv       storage.Inventory
	invErr    error
	chunks    int64
	staging   int32
	scans     *atomic.Int32
	gotStale  *atomic.Int64
	chunkRoot string
}

func newFakeStore() fakeStore {
	return fakeStore{scans: &atomic.Int32{}, gotStale: &atomic.Int64{}, chunkRoot: "/data/chunk"}
}

func (f fakeStore) Inventory(_ context.Context, staleAfter time.Duration) (storage.Inventory, error) {
	f.scans.Add(1)
	f.gotStale.Store(int64(staleAfter))
	return f.inv, f.invErr
}
func (f fakeStore) FilesystemStats() (storage.FSStats, error) { return f.fs, f.fsErr }
func (f fakeStore) ChunkCount() int64                         { return f.chunks }
func (f fakeStore) StagingFiles() int32                       { return f.staging }
func (f fakeStore) ChunkRoot() string                         { return f.chunkRoot }

var testNode = NodeInfo{NodeID: "data-0", AdvertiseAddr: "data-0.data:9101"}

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

func TestNodeStorage_Shape(t *testing.T) {
	fs := newFakeStore()
	fs.fs = storage.FSStats{Type: "ext4", TotalBytes: 393585647616, FreeBytes: 380000000000, UsedBytes: 13585647616, InodesTotal: 24576000, InodesFree: 24550000, InodesUsed: 26000}
	fs.inv = storage.Inventory{ChunkCount: 4812, ChunkBytes: 20182990848, StagingFiles: 1, StagingBytes: 4194304}
	fs.chunks, fs.staging = 4811, 1
	h := New(fs, testNode, "")

	rec := serve(t, h, http.MethodGet, "/admin/node/storage", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	if got := time.Duration(fs.gotStale.Load()); got != time.Hour {
		t.Fatalf("staleAfter = %v, want default 1h", got)
	}

	var got map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	want := map[string]any{
		"node_id": "data-0", "advertise_addr": "data-0.data:9101", "chunk_root": "/data/chunk", "cached": false,
		"filesystem": map[string]any{
			"type": "ext4", "total_bytes": float64(393585647616), "free_bytes": float64(380000000000), "used_bytes": float64(13585647616),
			"inodes_total": float64(24576000), "inodes_free": float64(24550000), "inodes_used": float64(26000),
		},
		"inventory": map[string]any{
			"chunk_count": float64(4812), "chunk_bytes": float64(20182990848),
			"staging_files": float64(1), "staging_bytes": float64(4194304),
			"stale_staging_files": float64(0), "stale_staging_bytes": float64(0),
		},
		"counters": map[string]any{"chunk_count": float64(4811), "staging_files": float64(1)},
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
	if s, _ := got["computed_at"].(string); !strings.HasSuffix(s, "Z") {
		t.Errorf("computed_at = %v, want RFC 3339 UTC", got["computed_at"])
	} else if _, err := time.Parse(time.RFC3339, s); err != nil {
		t.Errorf("computed_at = %q: %v", s, err)
	}
}

func TestNodeStorage_CachedAndRefresh(t *testing.T) {
	fs := newFakeStore()
	h := New(fs, testNode, "", WithStaleAfter(10*time.Minute))

	cached := func(path string) bool {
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

	if cached("/admin/node/storage") {
		t.Fatal("first call reported cached")
	}
	if !cached("/admin/node/storage") {
		t.Fatal("second call within TTL not cached")
	}
	if cached("/admin/node/storage?refresh=1") {
		t.Fatal("refresh=1 reported cached")
	}
	if got := fs.scans.Load(); got != 2 {
		t.Fatalf("scans = %d, want 2", got)
	}
	if got := time.Duration(fs.gotStale.Load()); got != 10*time.Minute {
		t.Fatalf("staleAfter = %v, want 10m from WithStaleAfter", got)
	}
}

func TestNodeStorage_TTLExpiry(t *testing.T) {
	fs := newFakeStore()
	h := New(fs, testNode, "", WithScanTTL(20*time.Millisecond))

	serve(t, h, http.MethodGet, "/admin/node/storage", "")
	time.Sleep(30 * time.Millisecond)
	serve(t, h, http.MethodGet, "/admin/node/storage", "")
	if got := fs.scans.Load(); got != 2 {
		t.Fatalf("scans = %d, want 2 after TTL expiry", got)
	}
}

func TestNodeStorage_Errors(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*fakeStore)
	}{
		{name: "statfs", mutate: func(f *fakeStore) { f.fsErr = errors.New("statfs /data: secret detail") }},
		{name: "walk", mutate: func(f *fakeStore) { f.invErr = errors.New("read shard: secret detail") }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fs := newFakeStore()
			tt.mutate(&fs)
			h := New(fs, testNode, "")

			rec := serve(t, h, http.MethodGet, "/admin/node/storage", "")
			if rec.Code != http.StatusInternalServerError || errorCode(t, rec) != adminhttp.CodeInternalError {
				t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
			}
			if strings.Contains(rec.Body.String(), "secret detail") {
				t.Fatalf("internal error leaked: %s", rec.Body.String())
			}
		})
	}
}

func TestNodeStorage_BadRefresh(t *testing.T) {
	fs := newFakeStore()
	h := New(fs, testNode, "")

	rec := serve(t, h, http.MethodGet, "/admin/node/storage?refresh=maybe", "")
	if rec.Code != http.StatusBadRequest || errorCode(t, rec) != CodeBadRequest {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	if fs.scans.Load() != 0 {
		t.Fatal("bad request still scanned")
	}
}

func TestNodeStorage_TokenAndMethod(t *testing.T) {
	h := New(newFakeStore(), testNode, "admin-secret")

	if rec := serve(t, h, http.MethodGet, "/admin/node/storage", ""); rec.Code != http.StatusUnauthorized || errorCode(t, rec) != adminhttp.CodeUnauthorized {
		t.Fatalf("no token: status = %d", rec.Code)
	}
	if rec := serve(t, h, http.MethodGet, "/admin/node/storage", "wrong"); rec.Code != http.StatusUnauthorized {
		t.Fatalf("wrong token: status = %d", rec.Code)
	}
	if rec := serve(t, h, http.MethodPut, "/admin/node/storage", "admin-secret"); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("PUT: status = %d", rec.Code)
	}
	if rec := serve(t, h, http.MethodGet, "/admin/node/storage", "admin-secret"); rec.Code != http.StatusOK {
		t.Fatalf("right token: status = %d", rec.Code)
	}
}

func TestNodeStorage_RealStorage(t *testing.T) {
	store, err := storage.New(t.TempDir(), 4<<20)
	if err != nil {
		t.Fatalf("storage.New: %v", err)
	}
	ctx := context.Background()
	for range 3 {
		buf := make([]byte, 64<<10)
		_, _ = rand.Read(buf)
		sum := sha256.Sum256(buf)
		if _, err := store.WriteChunk(ctx, bytes.NewReader(buf), hex.EncodeToString(sum[:])); err != nil {
			t.Fatalf("WriteChunk: %v", err)
		}
	}

	rec := serve(t, New(store, testNode, ""), http.MethodGet, "/admin/node/storage", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	var body struct {
		Inventory inventoryView  `json:"inventory"`
		Counters  countersView   `json:"counters"`
		FS        filesystemView `json:"filesystem"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.Inventory.ChunkCount != 3 || body.Inventory.ChunkBytes != 3*(64<<10) {
		t.Fatalf("inventory = %+v", body.Inventory)
	}
	if body.Counters.ChunkCount != 3 || body.Counters.StagingFiles != 0 {
		t.Fatalf("counters = %+v, want to agree with the walk", body.Counters)
	}
	if body.FS.TotalBytes == 0 || body.FS.Type == "" {
		t.Fatalf("filesystem = %+v", body.FS)
	}
}
