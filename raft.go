package raft

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

type ServerState int32

const (
	StateFollower ServerState = iota
	StateCandidate
	StateLeader
)

func (s ServerState) String() string {
	switch s {
	case StateFollower:
		return "Follower"
	case StateCandidate:
		return "Candidate"
	case StateLeader:
		return "Leader"
	default:
		return "Unknown"
	}
}

type PersistentState struct {
	CurrentTerm int `json:"current_term"`
	VotedFor    int `json:"voted_for"` // -1 if not voted
}

// Raft is the core consensus module.
type Raft struct {
	mu     sync.Mutex
	logger *log.Logger

	// Configuration
	id     int
	peers  []PeerConfig
	config Config

	// Persistent state (must be saved to stable storage before responding to RPCs)
	persistent PersistentState

	// Volatile state
	state       ServerState
	commitIndex int
	lastApplied int

	// Leader-only volatile state (reinitialized after election)
	nextIndex  map[int]int
	matchIndex map[int]int

	// Log
	raftLog *RaftLog

	// Channels
	commitCh   chan CommitEntry // entries ready to apply to state machine
	newEntryCh chan struct{}    // signals new entries appended by leader
	stopCh     chan struct{}    // signals shutdown

	// Timers
	electionResetTime time.Time

	// HTTP client for peer communication
	httpClient *http.Client

	// For tracking if we're running
	running int32
}

// NewRaft creates and starts a new Raft consensus module.
func NewRaft(config Config, commitCh chan CommitEntry) (*Raft, error) {
	raftLog, err := NewRaftLog(config.StoragePath)
	if err != nil {
		return nil, fmt.Errorf("creating raft log: %w", err)
	}

	r := &Raft{
		id:     config.ID,
		peers:  config.Peers,
		config: config,
		persistent: PersistentState{
			CurrentTerm: 0,
			VotedFor:    -1,
		},
		state:       StateFollower,
		commitIndex: 0,
		lastApplied: 0,
		nextIndex:   make(map[int]int),
		matchIndex:  make(map[int]int),
		raftLog:     raftLog,
		commitCh:    commitCh,
		newEntryCh:  make(chan struct{}, 1),
		stopCh:      make(chan struct{}),
		httpClient: &http.Client{
			Timeout: 100 * time.Millisecond,
		},
		logger: log.New(os.Stderr, fmt.Sprintf("[Raft %d] ", config.ID), log.LstdFlags|log.Lmicroseconds),
	}

	// Load persistent state from disk if available
	if err := r.loadPersistentState(); err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("loading persistent state: %w", err)
	}

	atomic.StoreInt32(&r.running, 1)

	// Start background goroutines
	go r.electionTimer()
	go r.applyCommitted()

	r.logger.Printf("Started as %s, term=%d", r.state, r.persistent.CurrentTerm)

	return r, nil
}

// Submit submits a command to the Raft cluster.
// Returns the log index, term, and whether this server is the leader.
func (r *Raft) Submit(command interface{}) (int, int, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.state != StateLeader {
		return -1, -1, false
	}

	entry := LogEntry{
		Term:    r.persistent.CurrentTerm,
		Command: command,
	}
	r.raftLog.AppendEntry(entry)
	index := r.raftLog.LastIndex()

	r.logger.Printf("Submit: appended entry at index=%d, term=%d", index, r.persistent.CurrentTerm)

	// Signal replication goroutines
	select {
	case r.newEntryCh <- struct{}{}:
	default:
	}

	return index, r.persistent.CurrentTerm, true
}

// GetState returns the current term and whether this server is the leader.
func (r *Raft) GetState() (int, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.persistent.CurrentTerm, r.state == StateLeader
}

// Stop shuts down the Raft module.
func (r *Raft) Stop() {
	if atomic.CompareAndSwapInt32(&r.running, 1, 0) {
		close(r.stopCh)
		r.logger.Println("Stopped")
	}
}

// RequestVote handles the RequestVote RPC from a candidate.
func (r *Raft) RequestVote(args RequestVoteArgs, reply *RequestVoteReply) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.logger.Printf("RequestVote from candidate=%d, term=%d", args.CandidateID, args.Term)

	// If the candidate's term is greater, update our term and become follower
	if args.Term > r.persistent.CurrentTerm {
		r.becomeFollower(args.Term)
	}

	reply.Term = r.persistent.CurrentTerm
	reply.VoteGranted = false

	// Grant vote only if:
	// 1. Candidate's term is current
	// 2. We haven't voted yet (or already voted for this candidate)
	// 3. Candidate's log is at least as up-to-date as ours
	if args.Term == r.persistent.CurrentTerm &&
		(r.persistent.VotedFor == -1 || r.persistent.VotedFor == args.CandidateID) &&
		r.candidateLogIsUpToDate(args.LastLogIndex, args.LastLogTerm) {

		reply.VoteGranted = true
		r.persistent.VotedFor = args.CandidateID
		r.savePersistentState()

		// Reset election timer since we just interacted with a valid candidate
		r.electionResetTime = time.Now()

		r.logger.Printf("Granted vote to candidate=%d for term=%d", args.CandidateID, args.Term)
	} else {
		r.logger.Printf("Denied vote to candidate=%d (votedFor=%d, logOK=%v)",
			args.CandidateID, r.persistent.VotedFor,
			r.candidateLogIsUpToDate(args.LastLogIndex, args.LastLogTerm))
	}
}

// AppendEntries handles the AppendEntries RPC from the leader.
func (r *Raft) AppendEntries(args AppendEntriesArgs, reply *AppendEntriesReply) {
	r.mu.Lock()
	defer r.mu.Unlock()

	// If leader's term is greater, update and become follower
	if args.Term > r.persistent.CurrentTerm {
		r.becomeFollower(args.Term)
	}

	reply.Success = false
	reply.Term = r.persistent.CurrentTerm

	// Reject if leader's term is stale
	if args.Term < r.persistent.CurrentTerm {
		r.logger.Printf("AppendEntries rejected: stale term (leader=%d, ours=%d)", args.Term, r.persistent.CurrentTerm)
		return
	}

	// Valid leader; reset election timer
	r.electionResetTime = time.Now()
	r.state = StateFollower

	// Consistency check: do we have the entry at prevLogIndex with prevLogTerm?
	if args.PrevLogIndex > 0 {
		if args.PrevLogIndex >= r.raftLog.Len() {
			// We don't have the entry at prevLogIndex
			reply.ConflictIndex = r.raftLog.Len()
			reply.ConflictTerm = -1
			r.logger.Printf("AppendEntries: missing prevLogIndex=%d (our log len=%d)", args.PrevLogIndex, r.raftLog.Len())
			return
		}

		prevTerm := r.raftLog.TermAt(args.PrevLogIndex)
		if prevTerm != args.PrevLogTerm {
			// Term conflict; provide info for fast backtracking
			reply.ConflictTerm = prevTerm
			// Find first index with conflictTerm
			reply.ConflictIndex = args.PrevLogIndex
			for reply.ConflictIndex > 1 &&
				r.raftLog.TermAt(reply.ConflictIndex-1) == prevTerm {
				reply.ConflictIndex--
			}
			r.logger.Printf("AppendEntries: term conflict at index=%d (expected=%d, got=%d)",
				args.PrevLogIndex, args.PrevLogTerm, prevTerm)
			return
		}
	}

	// Append new entries (handling conflicts)
	if len(args.Entries) > 0 {
		r.raftLog.AppendEntries(args.PrevLogIndex, args.Entries)
		r.savePersistentState()
	}

	// Update commit index
	if args.LeaderCommit > r.commitIndex {
		lastNewIndex := args.PrevLogIndex + len(args.Entries)
		if args.LeaderCommit < lastNewIndex {
			r.commitIndex = args.LeaderCommit
		} else {
			r.commitIndex = lastNewIndex
		}
		r.logger.Printf("AppendEntries: updated commitIndex=%d", r.commitIndex)
	}

	reply.Success = true
}

// ─────────────────────────────────────────────────────────────
// Election Logic
// ─────────────────────────────────────────────────────────────

// electionTimer runs the election timeout loop.
func (r *Raft) electionTimer() {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-r.stopCh:
			return
		case <-ticker.C:
			r.mu.Lock()
			state := r.state
			elapsed := time.Since(r.electionResetTime)
			r.mu.Unlock()

			if state == StateLeader {
				continue
			}

			if elapsed >= r.electionTimeout() {
				r.startElection()
			}
		}
	}
}

// electionTimeout returns a random election timeout duration.
func (r *Raft) electionTimeout() time.Duration {
	base := r.config.ElectionTimeout
	if base == 0 {
		base = 150 * time.Millisecond
	}
	// Add random jitter of 0-150ms
	jitter := time.Duration(rand.Int63n(int64(base)))
	return base + jitter
}

// startElection begins a leader election.
func (r *Raft) startElection() {
	r.mu.Lock()

	r.state = StateCandidate
	r.persistent.CurrentTerm++
	currentTerm := r.persistent.CurrentTerm
	r.persistent.VotedFor = r.id
	r.electionResetTime = time.Now()
	r.savePersistentState()

	lastLogIndex := r.raftLog.LastIndex()
	lastLogTerm := r.raftLog.LastTerm()

	r.logger.Printf("Starting election for term=%d", currentTerm)
	r.mu.Unlock()

	// Vote counting
	var votesReceived int32 = 1 // Vote for ourselves
	var wg sync.WaitGroup

	for _, peer := range r.peers {
		if peer.ID == r.id {
			continue
		}
		wg.Add(1)
		go func(peer PeerConfig) {
			defer wg.Done()

			args := RequestVoteArgs{
				Term:         currentTerm,
				CandidateID:  r.id,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			}

			var reply RequestVoteReply
			if err := r.sendRequestVote(peer, args, &reply); err != nil {
				r.logger.Printf("RequestVote to peer=%d failed: %v", peer.ID, err)
				return
			}

			r.mu.Lock()
			defer r.mu.Unlock()

			// If we received a higher term, step down
			if reply.Term > r.persistent.CurrentTerm {
				r.becomeFollower(reply.Term)
				return
			}

			// If we're no longer a candidate (e.g., someone else won), abort
			if r.state != StateCandidate || r.persistent.CurrentTerm != currentTerm {
				return
			}

			if reply.VoteGranted {
				votes := atomic.AddInt32(&votesReceived, 1)
				majority := int32(len(r.peers)/2 + 1)

				r.logger.Printf("Vote received from peer=%d (total=%d, needed=%d)",
					peer.ID, votes, majority)

				if votes >= majority {
					r.becomeLeader()
				}
			}
		}(peer)
	}
}

// becomeFollower transitions the server to follower state.
// Must be called with r.mu held.
func (r *Raft) becomeFollower(term int) {
	r.logger.Printf("Becoming Follower for term=%d (was %s, term=%d)",
		term, r.state, r.persistent.CurrentTerm)

	r.state = StateFollower
	r.persistent.CurrentTerm = term
	r.persistent.VotedFor = -1
	r.electionResetTime = time.Now()
	r.savePersistentState()
}

// becomeLeader transitions the server to leader state.
// Must be called with r.mu held.
func (r *Raft) becomeLeader() {
	if r.state == StateLeader {
		return
	}
	r.logger.Printf("Becoming Leader for term=%d", r.persistent.CurrentTerm)
	r.state = StateLeader

	// Initialize leader-specific volatile state
	for _, peer := range r.peers {
		r.nextIndex[peer.ID] = r.raftLog.LastIndex() + 1
		r.matchIndex[peer.ID] = 0
	}

	// Start heartbeat/replication goroutines for each peer
	for _, peer := range r.peers {
		if peer.ID == r.id {
			continue
		}
		go r.replicationLoop(peer, r.persistent.CurrentTerm)
	}
}

// ─────────────────────────────────────────────────────────────
// Log Replication
// ─────────────────────────────────────────────────────────────

// replicationLoop sends AppendEntries RPCs to a peer continuously.
func (r *Raft) replicationLoop(peer PeerConfig, leaderTerm int) {
	ticker := time.NewTicker(r.heartbeatInterval())
	defer ticker.Stop()

	for {
		select {
		case <-r.stopCh:
			return
		case <-ticker.C:
			if !r.sendAppendEntries(peer, leaderTerm) {
				return // No longer leader
			}
		case <-r.newEntryCh:
			if !r.sendAppendEntries(peer, leaderTerm) {
				return
			}
		}
	}
}

// heartbeatInterval returns the heartbeat tick interval.
func (r *Raft) heartbeatInterval() time.Duration {
	if r.config.HeartbeatTick > 0 {
		return r.config.HeartbeatTick
	}
	return 50 * time.Millisecond
}

// sendAppendEntries sends an AppendEntries RPC to a peer.
// Returns false if this server is no longer the leader.
func (r *Raft) sendAppendEntries(peer PeerConfig, leaderTerm int) bool {
	r.mu.Lock()

	// Verify we're still the leader for the same term
	if r.state != StateLeader || r.persistent.CurrentTerm != leaderTerm {
		r.mu.Unlock()
		return false
	}

	nextIdx := r.nextIndex[peer.ID]
	prevLogIndex := nextIdx - 1
	prevLogTerm := r.raftLog.TermAt(prevLogIndex)
	if prevLogTerm < 0 {
		prevLogTerm = 0
	}

	entries := r.raftLog.GetEntriesFrom(nextIdx)
	commitIndex := r.commitIndex

	args := AppendEntriesArgs{
		Term:         leaderTerm,
		LeaderID:     r.id,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: commitIndex,
	}
	r.mu.Unlock()

	var reply AppendEntriesReply
	if err := r.sendAppendEntriesRPC(peer, args, &reply); err != nil {
		// Network error; peer might be down
		return true // Still leader, just peer is unreachable
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	// Check if we received a higher term → step down
	if reply.Term > r.persistent.CurrentTerm {
		r.becomeFollower(reply.Term)
		return false
	}

	// Verify we're still leader for this term
	if r.state != StateLeader || r.persistent.CurrentTerm != leaderTerm {
		return false
	}

	if reply.Success {
		// Update nextIndex and matchIndex for this peer
		r.matchIndex[peer.ID] = prevLogIndex + len(entries)
		r.nextIndex[peer.ID] = r.matchIndex[peer.ID] + 1

		r.logger.Printf("AppendEntries success: peer=%d, matchIndex=%d, nextIndex=%d",
			peer.ID, r.matchIndex[peer.ID], r.nextIndex[peer.ID])

		// Check if we can advance the commit index
		r.advanceCommitIndex()
	} else {
		// Fast backtracking using conflict info
		if reply.ConflictTerm >= 0 {
			// Find last entry in our log with conflictTerm
			conflictIdx := -1
			for i := r.raftLog.Len() - 1; i > 0; i-- {
				if r.raftLog.TermAt(i) == reply.ConflictTerm {
					conflictIdx = i
					break
				}
			}
			if conflictIdx >= 0 {
				r.nextIndex[peer.ID] = conflictIdx + 1
			} else {
				r.nextIndex[peer.ID] = reply.ConflictIndex
			}
		} else {
			r.nextIndex[peer.ID] = reply.ConflictIndex
		}

		if r.nextIndex[peer.ID] < 1 {
			r.nextIndex[peer.ID] = 1
		}

		r.logger.Printf("AppendEntries failed: peer=%d, backtrack nextIndex to %d",
			peer.ID, r.nextIndex[peer.ID])
	}

	return true
}

// advanceCommitIndex checks if the commit index can be advanced.
// Must be called with r.mu held.
func (r *Raft) advanceCommitIndex() {
	// Find the highest index N such that:
	// 1. N > commitIndex
	// 2. log[N].term == currentTerm
	// 3. A majority of servers have matchIndex >= N
	for n := r.raftLog.LastIndex(); n > r.commitIndex; n-- {
		if r.raftLog.TermAt(n) != r.persistent.CurrentTerm {
			continue // Only commit entries from current term
		}

		// Count replications (including ourselves)
		replicationCount := 1
		for _, peer := range r.peers {
			if peer.ID != r.id && r.matchIndex[peer.ID] >= n {
				replicationCount++
			}
		}

		majority := len(r.peers)/2 + 1
		if replicationCount >= majority {
			r.commitIndex = n
			r.logger.Printf("Advanced commitIndex to %d (replicated on %d/%d servers)",
				n, replicationCount, len(r.peers))
			break
		}
	}
}

// ─────────────────────────────────────────────────────────────
// State Machine Application
// ─────────────────────────────────────────────────────────────

// applyCommitted sends newly committed entries to the commit channel.
func (r *Raft) applyCommitted() {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-r.stopCh:
			return
		case <-ticker.C:
			r.mu.Lock()
			for r.commitIndex > r.lastApplied {
				r.lastApplied++
				entry, ok := r.raftLog.GetEntry(r.lastApplied)
				if !ok {
					r.logger.Printf("WARN: entry at lastApplied=%d not found", r.lastApplied)
					break
				}

				commitEntry := CommitEntry{
					Command: entry.Command,
					Index:   r.lastApplied,
					Term:    entry.Term,
				}
				r.mu.Unlock()

				r.logger.Printf("Applying entry index=%d, term=%d", r.lastApplied, entry.Term)
				r.commitCh <- commitEntry

				r.mu.Lock()
			}
			r.mu.Unlock()
		}
	}
}

// ─────────────────────────────────────────────────────────────
// Helper Methods
// ─────────────────────────────────────────────────────────────

// candidateLogIsUpToDate returns true if the candidate's log is at
// least as up-to-date as ours.
// Must be called with r.mu held.
func (r *Raft) candidateLogIsUpToDate(candidateLastIndex, candidateLastTerm int) bool {
	ourLastIndex := r.raftLog.LastIndex()
	ourLastTerm := r.raftLog.LastTerm()

	if candidateLastTerm != ourLastTerm {
		return candidateLastTerm > ourLastTerm
	}
	return candidateLastIndex >= ourLastIndex
}

// ─────────────────────────────────────────────────────────────
// Persistence
// ─────────────────────────────────────────────────────────────

// savePersistentState saves term and votedFor to disk.
// Must be called with r.mu held.
func (r *Raft) savePersistentState() {
	if r.config.StoragePath == "" {
		return
	}
	data, err := json.Marshal(r.persistent)
	if err != nil {
		r.logger.Printf("ERROR: marshaling persistent state: %v", err)
		return
	}
	if err := os.WriteFile(r.config.StoragePath+".meta", data, 0644); err != nil {
		r.logger.Printf("ERROR: saving persistent state: %v", err)
	}
}

// loadPersistentState restores term and votedFor from disk.
func (r *Raft) loadPersistentState() error {
	if r.config.StoragePath == "" {
		return os.ErrNotExist
	}
	data, err := os.ReadFile(r.config.StoragePath + ".meta")
	if err != nil {
		return err
	}
	return json.Unmarshal(data, &r.persistent)
}

// ─────────────────────────────────────────────────────────────
// HTTP-based RPC Transport
// ─────────────────────────────────────────────────────────────

// sendRequestVote sends a RequestVote RPC over HTTP.
func (r *Raft) sendRequestVote(peer PeerConfig, args RequestVoteArgs, reply *RequestVoteReply) error {
	return r.sendRPC(peer.Address+"/raft/request-vote", args, reply)
}

// sendAppendEntriesRPC sends an AppendEntries RPC over HTTP.
func (r *Raft) sendAppendEntriesRPC(peer PeerConfig, args AppendEntriesArgs, reply *AppendEntriesReply) error {
	return r.sendRPC(peer.Address+"/raft/append-entries", args, reply)
}

// sendRPC is a generic HTTP-based RPC helper.
func (r *Raft) sendRPC(url string, args, reply interface{}) error {
	body, err := json.Marshal(args)
	if err != nil {
		return fmt.Errorf("marshaling args: %w", err)
	}

	resp, err := r.httpClient.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("HTTP POST to %s: %w", url, err)
	}
	defer resp.Body.Close()

	return json.NewDecoder(resp.Body).Decode(reply)
}
