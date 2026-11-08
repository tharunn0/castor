package consensus

import (
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/hashicorp/raft"
)

// Status is a point-in-time view of this node's Raft state.
type Status struct {
	NodeID            string
	Role              string // LEADER | FOLLOWER | CANDIDATE | SHUTDOWN
	Term              uint64
	LeaderID          string
	LeaderRaftAddr    string
	RaftAddr          string
	CommitIndex       uint64
	AppliedIndex      uint64
	LastLogIndex      uint64
	LastLogTerm       uint64
	LastSnapshotIndex uint64
	// LastContactMs is 0 on the leader and -1 if this node never heard from one.
	LastContactMs      int64
	LastLeaderChangeAt *time.Time
	Peers              []Peer
}

type Peer struct {
	NodeID   string
	RaftAddr string
	Suffrage string // VOTER | NONVOTER | STAGING
	IsLeader bool
}

func (r *RaftNode) Status() (Status, error) {
	if r.raft == nil {
		return Status{}, ErrRaftNotInitialized
	}

	future := r.raft.GetConfiguration()
	if err := future.Error(); err != nil {
		return Status{}, err
	}

	state := r.raft.State()
	leaderAddr, leaderID := r.raft.LeaderWithID()
	stats := r.raft.Stats()

	st := Status{
		NodeID:             r.cfg.NodeID,
		Role:               strings.ToUpper(state.String()),
		Term:               r.raft.CurrentTerm(),
		LeaderID:           string(leaderID),
		LeaderRaftAddr:     string(leaderAddr),
		RaftAddr:           string(r.transport.LocalAddr()),
		CommitIndex:        r.raft.CommitIndex(),
		AppliedIndex:       r.raft.AppliedIndex(),
		LastLogIndex:       statUint(stats, "last_log_index"),
		LastLogTerm:        statUint(stats, "last_log_term"),
		LastSnapshotIndex:  statUint(stats, "last_snapshot_index"),
		LastContactMs:      lastContactMs(state, r.raft.LastContact()),
		LastLeaderChangeAt: r.lastLeaderChange.Load(),
	}

	servers := future.Configuration().Servers
	st.Peers = make([]Peer, 0, len(servers))
	for _, s := range servers {
		st.Peers = append(st.Peers, Peer{
			NodeID:   string(s.ID),
			RaftAddr: string(s.Address),
			Suffrage: strings.ToUpper(s.Suffrage.String()),
			IsLeader: leaderID != "" && s.ID == leaderID,
		})
	}
	slices.SortFunc(st.Peers, func(a, b Peer) int { return strings.Compare(a.NodeID, b.NodeID) })

	return st, nil
}

// AppliedIndex is the last log index applied to the local FSM.
func (r *RaftNode) AppliedIndex() uint64 {
	if r.raft == nil {
		return 0
	}
	return r.raft.AppliedIndex()
}

func lastContactMs(state raft.RaftState, last time.Time) int64 {
	if state == raft.Leader {
		return 0
	}
	if last.IsZero() {
		return -1
	}
	return time.Since(last).Milliseconds()
}

// statUint parses a numeric raft.Stats value; a missing or malformed key is
// reported as 0 because Stats is advisory, not a contract.
func statUint(stats map[string]string, key string) uint64 {
	v, err := strconv.ParseUint(stats[key], 10, 64)
	if err != nil {
		return 0
	}
	return v
}

// watchLeaderChanges records when this node last saw a new leader; it backs
// the admin API's last_leader_change_at.
func (r *RaftNode) watchLeaderChanges(ch <-chan raft.Observation) {
	for {
		select {
		case <-r.stopCh:
			return
		case obs := <-ch:
			lo, ok := obs.Data.(raft.LeaderObservation)
			if !ok || lo.LeaderID == "" {
				continue
			}
			now := time.Now().UTC()
			r.lastLeaderChange.Store(&now)
		}
	}
}
