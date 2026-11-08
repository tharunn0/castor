// Package admin serves metadata-svc's internal read-only /admin/* endpoints.
package admin

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/tharunn0/castor/internal/adminhttp"
	"github.com/tharunn0/castor/internal/metadata/consensus"
)

type RaftStatusSource interface {
	Status() (consensus.Status, error)
}

type SizeSource interface {
	Size() (lsm, vlog int64)
}

type Handler struct {
	raft   RaftStatusSource
	sizes  SizeSource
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

func New(raft RaftStatusSource, sizes SizeSource, token string, opts ...Option) *Handler {
	h := &Handler{
		raft:   raft,
		sizes:  sizes,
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
