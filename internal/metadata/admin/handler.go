// Package admin serves metadata-svc's internal read-only /admin/* endpoints.
package admin

import (
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"

	castorv1 "github.com/tharunn0/castor/api/gen/go/castor/v1"
	"github.com/tharunn0/castor/internal/adminhttp"
	"github.com/tharunn0/castor/internal/metadata/consensus"
)

const (
	CodeNotLeader = "NotLeader"
	CodeNoLeader  = "NoLeader"
)

type RaftSource interface {
	Status() (consensus.Status, error)
	IsLeader() bool
	LeaderID() string
	LeaderAddr() string
}

type SizeSource interface {
	Size() (lsm, vlog int64)
}

// NodeLister is the leader's in-memory data-node registry.
type NodeLister interface {
	GetAllNodes() []*castorv1.NodeCapacity
}

type Handler struct {
	raft   RaftSource
	sizes  SizeSource
	nodes  NodeLister
	token  string
	logger *slog.Logger
}

type Option func(*Handler)

func WithLogger(logger *slog.Logger) Option {
	return func(h *Handler) {
		if logger != nil {
			h.logger = logger
		}
	}
}

func New(raft RaftSource, sizes SizeSource, nodes NodeLister, token string, opts ...Option) *Handler {
	h := &Handler{
		raft:   raft,
		sizes:  sizes,
		nodes:  nodes,
		token:  token,
		logger: slog.New(slog.DiscardHandler),
	}
	for _, opt := range opts {
		opt(h)
	}
	return h
}

func (h *Handler) Register(mux *http.ServeMux) {
	mux.Handle("/admin/raft/status", h.guard(h.raftStatus))
	mux.Handle("/admin/nodes", h.guard(h.listNodes))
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
	lsm, vlog := h.sizes.Size()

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
