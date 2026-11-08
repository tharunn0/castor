// Package admin serves data-svc's internal read-only /admin/* endpoints.
package admin

import (
	"context"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/tharunn0/castor/internal/adminhttp"
	"github.com/tharunn0/castor/internal/data/storage"
)

const CodeBadRequest = "BadRequest"

const (
	defaultScanTTL    = 30 * time.Second
	defaultStaleAfter = time.Hour
)

type StorageSource interface {
	Inventory(ctx context.Context, staleAfter time.Duration) (storage.Inventory, error)
	FilesystemStats() (storage.FSStats, error)
	ChunkCount() int64
	StagingFiles() int32
	ChunkRoot() string
}

type NodeInfo struct {
	NodeID        string
	AdvertiseAddr string
}

type Handler struct {
	store  StorageSource
	node   NodeInfo
	token  string
	logger *slog.Logger

	staleAfter time.Duration
	scanTTL    time.Duration
	cache      *adminhttp.Cache[snapshot]
}

type Option func(*Handler)

func WithLogger(logger *slog.Logger) Option {
	return func(h *Handler) {
		if logger != nil {
			h.logger = logger
		}
	}
}

// WithStaleAfter sets the age at which a staging file counts as stale.
func WithStaleAfter(d time.Duration) Option {
	return func(h *Handler) {
		if d > 0 {
			h.staleAfter = d
		}
	}
}

func WithScanTTL(d time.Duration) Option {
	return func(h *Handler) {
		if d > 0 {
			h.scanTTL = d
		}
	}
}

func New(store StorageSource, node NodeInfo, token string, opts ...Option) *Handler {
	h := &Handler{
		store:      store,
		node:       node,
		token:      token,
		logger:     slog.New(slog.DiscardHandler),
		staleAfter: defaultStaleAfter,
		scanTTL:    defaultScanTTL,
	}
	for _, opt := range opts {
		opt(h)
	}
	h.cache = adminhttp.NewCache[snapshot](h.scanTTL)
	return h
}

func (h *Handler) Register(mux *http.ServeMux) {
	mux.Handle("/admin/node/storage", adminhttp.RequireToken(h.token, adminhttp.GetOnly(http.HandlerFunc(h.nodeStorage))))
}

// snapshot captures the counters together with the walk so that a drift
// between them is real rather than an artefact of caching.
type snapshot struct {
	fs           storage.FSStats
	inventory    storage.Inventory
	chunkCount   int64
	stagingFiles int32
	computedAt   time.Time
	duration     time.Duration
}

type filesystemView struct {
	Type        string `json:"type"`
	TotalBytes  uint64 `json:"total_bytes"`
	FreeBytes   uint64 `json:"free_bytes"`
	UsedBytes   uint64 `json:"used_bytes"`
	InodesTotal uint64 `json:"inodes_total"`
	InodesFree  uint64 `json:"inodes_free"`
	InodesUsed  uint64 `json:"inodes_used"`
}

type inventoryView struct {
	ChunkCount        int64 `json:"chunk_count"`
	ChunkBytes        int64 `json:"chunk_bytes"`
	StagingFiles      int64 `json:"staging_files"`
	StagingBytes      int64 `json:"staging_bytes"`
	StaleStagingFiles int64 `json:"stale_staging_files"`
	StaleStagingBytes int64 `json:"stale_staging_bytes"`
}

type countersView struct {
	ChunkCount   int64 `json:"chunk_count"`
	StagingFiles int32 `json:"staging_files"`
}

type nodeStorageResponse struct {
	NodeID         string         `json:"node_id"`
	AdvertiseAddr  string         `json:"advertise_addr"`
	ChunkRoot      string         `json:"chunk_root"`
	ComputedAt     string         `json:"computed_at"`
	Cached         bool           `json:"cached"`
	ScanDurationMs int64          `json:"scan_duration_ms"`
	Filesystem     filesystemView `json:"filesystem"`
	Inventory      inventoryView  `json:"inventory"`
	Counters       countersView   `json:"counters"`
}

func (h *Handler) nodeStorage(w http.ResponseWriter, r *http.Request) {
	refresh := false
	if raw := r.URL.Query().Get("refresh"); raw != "" {
		v, err := strconv.ParseBool(raw)
		if err != nil {
			adminhttp.WriteError(w, http.StatusBadRequest, CodeBadRequest, "refresh must be a boolean")
			return
		}
		refresh = v
	}

	snap, cached, err := h.cache.Get(r.Context(), refresh, h.compute)
	if err != nil {
		if r.Context().Err() != nil {
			return
		}
		h.logger.Error("admin node storage scan failed", "error", err)
		adminhttp.WriteError(w, http.StatusInternalServerError, adminhttp.CodeInternalError, "failed to scan node storage")
		return
	}

	adminhttp.WriteJSON(w, http.StatusOK, nodeStorageResponse{
		NodeID:         h.node.NodeID,
		AdvertiseAddr:  h.node.AdvertiseAddr,
		ChunkRoot:      h.store.ChunkRoot(),
		ComputedAt:     snap.computedAt.UTC().Format(time.RFC3339),
		Cached:         cached,
		ScanDurationMs: snap.duration.Milliseconds(),
		Filesystem:     filesystemView(snap.fs),
		Inventory:      inventoryView(snap.inventory),
		Counters:       countersView{ChunkCount: snap.chunkCount, StagingFiles: snap.stagingFiles},
	})
}

func (h *Handler) compute(ctx context.Context) (snapshot, error) {
	start := time.Now()
	fs, err := h.store.FilesystemStats()
	if err != nil {
		return snapshot{}, err
	}
	chunks, staging := h.store.ChunkCount(), h.store.StagingFiles()
	inv, err := h.store.Inventory(ctx, h.staleAfter)
	if err != nil {
		return snapshot{}, err
	}
	return snapshot{
		fs:           fs,
		inventory:    inv,
		chunkCount:   chunks,
		stagingFiles: staging,
		computedAt:   time.Now(),
		duration:     time.Since(start),
	}, nil
}
