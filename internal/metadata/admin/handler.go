// Package admin serves metadata-svc's internal read-only /admin/* endpoints.
package admin

import (
	"context"
	"log/slog"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	castorv1 "github.com/tharunn0/castor/api/gen/go/castor/v1"
	"github.com/tharunn0/castor/internal/adminhttp"
	"github.com/tharunn0/castor/internal/metadata/consensus"
	"github.com/tharunn0/castor/internal/metadata/store"
)

const (
	CodeNotLeader  = "NotLeader"
	CodeNoLeader   = "NoLeader"
	CodeBadRequest = "BadRequest"
)

const (
	defaultStatsTTL       = 30 * time.Second
	defaultTargetReplicas = 3
)

type RaftSource interface {
	Status() (consensus.Status, error)
	IsLeader() bool
	LeaderID() string
	LeaderAddr() string
	AppliedIndex() uint64
}

type StoreSource interface {
	Size() (lsm, vlog int64)
	StorageStats(ctx context.Context, targetReplicas int) (store.StorageStats, error)
}

// NodeLister is the leader's in-memory data-node registry.
type NodeLister interface {
	GetAllNodes() []*castorv1.NodeCapacity
}

type Handler struct {
	raft   RaftSource
	store  StoreSource
	nodes  NodeLister
	token  string
	logger *slog.Logger

	targetReplicas int
	statsTTL       time.Duration
	statsCache     *adminhttp.Cache[statsSnapshot]
}

type Option func(*Handler)

func WithLogger(logger *slog.Logger) Option {
	return func(h *Handler) {
		if logger != nil {
			h.logger = logger
		}
	}
}

func WithTargetReplicas(n int) Option {
	return func(h *Handler) {
		if n > 0 {
			h.targetReplicas = n
		}
	}
}

func WithStatsTTL(d time.Duration) Option {
	return func(h *Handler) {
		if d > 0 {
			h.statsTTL = d
		}
	}
}

func New(raft RaftSource, st StoreSource, nodes NodeLister, token string, opts ...Option) *Handler {
	h := &Handler{
		raft:           raft,
		store:          st,
		nodes:          nodes,
		token:          token,
		logger:         slog.New(slog.DiscardHandler),
		targetReplicas: defaultTargetReplicas,
		statsTTL:       defaultStatsTTL,
	}
	for _, opt := range opts {
		opt(h)
	}
	h.statsCache = adminhttp.NewCache[statsSnapshot](h.statsTTL)
	return h
}

func (h *Handler) Register(mux *http.ServeMux) {
	mux.Handle("/admin/raft/status", h.guard(h.raftStatus))
	mux.Handle("/admin/nodes", h.guard(h.listNodes))
	mux.Handle("/admin/stats/storage", h.guard(h.storageStats))
}

func (h *Handler) guard(fn http.HandlerFunc) http.Handler {
	return adminhttp.RequireToken(h.token, adminhttp.GetOnly(fn))
}

type raftStatusResponse struct {
	NodeID             string     `json:"node_id"`
	Role               string     `json:"role"`
	Term               uint64     `json:"term"`
	LeaderID           string     `json:"leader_id"`
	LeaderRaftAddr     string     `json:"leader_raft_addr"`
	RaftAddr           string     `json:"raft_addr"`
	CommitIndex        uint64     `json:"commit_index"`
	AppliedIndex       uint64     `json:"applied_index"`
	LastLogIndex       uint64     `json:"last_log_index"`
	LastLogTerm        uint64     `json:"last_log_term"`
	LastSnapshotIndex  uint64     `json:"last_snapshot_index"`
	LastContactMs      int64      `json:"last_contact_ms"`
	LastLeaderChangeAt *string    `json:"last_leader_change_at"`
	LSMBytes           int64      `json:"lsm_bytes"`
	VlogBytes          int64      `json:"vlog_bytes"`
	Peers              []raftPeer `json:"peers"`
}

type raftPeer struct {
	NodeID   string `json:"node_id"`
	RaftAddr string `json:"raft_addr"`
	Suffrage string `json:"suffrage"`
	IsLeader bool   `json:"is_leader"`
}

func (h *Handler) raftStatus(w http.ResponseWriter, r *http.Request) {
	st, err := h.raft.Status()
	if err != nil {
		h.logger.Error("admin raft status failed", "error", err)
		adminhttp.WriteError(w, http.StatusInternalServerError, adminhttp.CodeInternalError, "failed to read raft status")
		return
	}
	lsm, vlog := h.store.Size()

	resp := raftStatusResponse{
		NodeID:            st.NodeID,
		Role:              st.Role,
		Term:              st.Term,
		LeaderID:          st.LeaderID,
		LeaderRaftAddr:    st.LeaderRaftAddr,
		RaftAddr:          st.RaftAddr,
		CommitIndex:       st.CommitIndex,
		AppliedIndex:      st.AppliedIndex,
		LastLogIndex:      st.LastLogIndex,
		LastLogTerm:       st.LastLogTerm,
		LastSnapshotIndex: st.LastSnapshotIndex,
		LastContactMs:     st.LastContactMs,
		LSMBytes:          lsm,
		VlogBytes:         vlog,
		Peers:             make([]raftPeer, 0, len(st.Peers)),
	}
	if st.LastLeaderChangeAt != nil {
		ts := st.LastLeaderChangeAt.UTC().Format(time.RFC3339)
		resp.LastLeaderChangeAt = &ts
	}
	for _, p := range st.Peers {
		resp.Peers = append(resp.Peers, raftPeer(p))
	}

	adminhttp.WriteJSON(w, http.StatusOK, resp)
}

type nodeCounts struct {
	Total    int `json:"total"`
	Healthy  int `json:"healthy"`
	Degraded int `json:"degraded"`
	Offline  int `json:"offline"`
}

type nodeView struct {
	NodeID                string  `json:"node_id"`
	GRPCAddress           string  `json:"grpc_address"`
	Status                string  `json:"status"`
	StatusReason          string  `json:"status_reason"`
	TotalBytes            int64   `json:"total_bytes"`
	FreeBytes             int64   `json:"free_bytes"`
	FreeRatio             float64 `json:"free_ratio"`
	ChunkCount            int64   `json:"chunk_count"`
	StagingFiles          int32   `json:"staging_files"`
	Zone                  string  `json:"zone"`
	LastHeartbeatAt       string  `json:"last_heartbeat_at"`
	ExcludedFromPlacement bool    `json:"excluded_from_placement"`
}

type nodesResponse struct {
	Counts nodeCounts `json:"counts"`
	Nodes  []nodeView `json:"nodes"`
}

type notLeaderResponse struct {
	adminhttp.ErrorBody
	LeaderID       string `json:"leader_id"`
	LeaderRaftAddr string `json:"leader_raft_addr"`
}

// listNodes is leader-only: the registry is fed by heartbeats that only the
// leader receives, so a follower's view would be empty or stale.
func (h *Handler) listNodes(w http.ResponseWriter, r *http.Request) {
	if !h.raft.IsLeader() {
		leaderAddr := h.raft.LeaderAddr()
		if leaderAddr == "" {
			adminhttp.WriteError(w, http.StatusServiceUnavailable, CodeNoLeader, "no raft leader elected")
			return
		}
		adminhttp.WriteJSON(w, http.StatusMisdirectedRequest, notLeaderResponse{
			ErrorBody: adminhttp.ErrorBody{Error: adminhttp.ErrorDetail{
				Code:    CodeNotLeader,
				Message: "node registry is served by the raft leader",
			}},
			LeaderID:       h.raft.LeaderID(),
			LeaderRaftAddr: leaderAddr,
		})
		return
	}

	nodes := h.nodes.GetAllNodes()
	resp := nodesResponse{Nodes: make([]nodeView, 0, len(nodes))}
	for _, n := range nodes {
		offline := n.GetStatus() == castorv1.NodeStatus_NODE_STATUS_OFFLINE
		switch n.GetStatus() {
		case castorv1.NodeStatus_NODE_STATUS_HEALTHY:
			resp.Counts.Healthy++
		case castorv1.NodeStatus_NODE_STATUS_DEGRADED:
			resp.Counts.Degraded++
		case castorv1.NodeStatus_NODE_STATUS_OFFLINE:
			resp.Counts.Offline++
		}

		var lastHeartbeat string
		if ts := n.GetLastSeen(); ts != nil {
			lastHeartbeat = ts.AsTime().UTC().Format(time.RFC3339)
		}

		resp.Nodes = append(resp.Nodes, nodeView{
			NodeID:                n.GetNodeId(),
			GRPCAddress:           n.GetGrpcAddress(),
			Status:                strings.TrimPrefix(n.GetStatus().String(), "NODE_STATUS_"),
			StatusReason:          n.GetStatusReason(),
			TotalBytes:            n.GetTotalBytes(),
			FreeBytes:             n.GetFreeBytes(),
			FreeRatio:             n.GetFreeRatio(),
			ChunkCount:            n.GetChunkCount(),
			StagingFiles:          n.GetStagingFiles(),
			Zone:                  n.GetZone(),
			LastHeartbeatAt:       lastHeartbeat,
			ExcludedFromPlacement: offline,
		})
	}
	resp.Counts.Total = len(resp.Nodes)
	slices.SortFunc(resp.Nodes, func(a, b nodeView) int { return strings.Compare(a.NodeID, b.NodeID) })

	adminhttp.WriteJSON(w, http.StatusOK, resp)
}

type statsSnapshot struct {
	stats        store.StorageStats
	appliedIndex uint64
	computedAt   time.Time
	duration     time.Duration
}

type dedupView struct {
	BytesSaved   int64   `json:"bytes_saved"`
	SavingsRatio float64 `json:"savings_ratio"`
	Factor       float64 `json:"factor"`
}

type replicationView struct {
	TargetReplicas        int   `json:"target_replicas"`
	UnderReplicatedChunks int64 `json:"under_replicated_chunks"`
	ZeroReplicaChunks     int64 `json:"zero_replica_chunks"`
}

type quarantineView struct {
	Chunks           int64   `json:"chunks"`
	Bytes            int64   `json:"bytes"`
	OldestOrphanedAt *string `json:"oldest_orphaned_at"`
}

type multipartView struct {
	PendingUploads int64 `json:"pending_uploads"`
}

type storageStatsResponse struct {
	ComputedAt     string          `json:"computed_at"`
	AppliedIndex   uint64          `json:"applied_index"`
	Cached         bool            `json:"cached"`
	ScanDurationMs int64           `json:"scan_duration_ms"`
	Buckets        int64           `json:"buckets"`
	Objects        int64           `json:"objects"`
	DeletedObjects int64           `json:"deleted_objects"`
	ChunkRefs      int64           `json:"chunk_refs"`
	UniqueChunks   int64           `json:"unique_chunks"`
	LogicalBytes   int64           `json:"logical_bytes"`
	UniqueBytes    int64           `json:"unique_bytes"`
	StoredBytes    int64           `json:"stored_bytes"`
	Dedup          dedupView       `json:"dedup"`
	Replication    replicationView `json:"replication"`
	Quarantine     quarantineView  `json:"quarantine"`
	Multipart      multipartView   `json:"multipart"`
}

func (h *Handler) storageStats(w http.ResponseWriter, r *http.Request) {
	refresh := false
	if raw := r.URL.Query().Get("refresh"); raw != "" {
		v, err := strconv.ParseBool(raw)
		if err != nil {
			adminhttp.WriteError(w, http.StatusBadRequest, CodeBadRequest, "refresh must be a boolean")
			return
		}
		refresh = v
	}

	snap, cached, err := h.statsCache.Get(r.Context(), refresh, h.computeStats)
	if err != nil {
		if r.Context().Err() != nil {
			return
		}
		h.logger.Error("admin storage stats failed", "error", err)
		adminhttp.WriteError(w, http.StatusInternalServerError, adminhttp.CodeInternalError, "failed to compute storage stats")
		return
	}

	st := snap.stats
	resp := storageStatsResponse{
		ComputedAt:     snap.computedAt.UTC().Format(time.RFC3339),
		AppliedIndex:   snap.appliedIndex,
		Cached:         cached,
		ScanDurationMs: snap.duration.Milliseconds(),
		Buckets:        st.Buckets,
		Objects:        st.Objects,
		DeletedObjects: st.DeletedObjects,
		ChunkRefs:      st.ChunkRefs,
		UniqueChunks:   st.UniqueChunks,
		LogicalBytes:   st.LogicalBytes,
		UniqueBytes:    st.UniqueBytes,
		StoredBytes:    st.StoredBytes,
		Dedup:          dedup(st.LogicalBytes, st.UniqueBytes),
		Replication: replicationView{
			TargetReplicas:        st.TargetReplicas,
			UnderReplicatedChunks: st.UnderReplicatedChunks,
			ZeroReplicaChunks:     st.ZeroReplicaChunks,
		},
		Quarantine: quarantineView{
			Chunks: st.QuarantineChunks,
			Bytes:  st.QuarantineBytes,
		},
		Multipart: multipartView{PendingUploads: st.PendingUploads},
	}
	if st.OldestOrphanedAt != nil {
		ts := st.OldestOrphanedAt.UTC().Format(time.RFC3339)
		resp.Quarantine.OldestOrphanedAt = &ts
	}

	adminhttp.WriteJSON(w, http.StatusOK, resp)
}

func (h *Handler) computeStats(ctx context.Context) (statsSnapshot, error) {
	applied := h.raft.AppliedIndex()
	start := time.Now()
	st, err := h.store.StorageStats(ctx, h.targetReplicas)
	if err != nil {
		return statsSnapshot{}, err
	}
	return statsSnapshot{
		stats:        st,
		appliedIndex: applied,
		computedAt:   time.Now(),
		duration:     time.Since(start),
	}, nil
}

func dedup(logical, unique int64) dedupView {
	d := dedupView{BytesSaved: logical - unique}
	if logical > 0 {
		d.SavingsRatio = round4(1 - float64(unique)/float64(logical))
	}
	if unique > 0 {
		d.Factor = round4(float64(logical) / float64(unique))
	}
	return d
}

func round4(f float64) float64 {
	return math.Round(f*1e4) / 1e4
}
