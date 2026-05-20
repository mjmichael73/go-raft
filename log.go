package raft

import (
	"encoding/json"
	"fmt"
	"os"
	"sync"
)

type RaftLog struct {
	mu      sync.RWMutex
	entries []LogEntry
	path    string
}

func NewRaftLog(storagePath string) (*RaftLog, error) {
	rl := &RaftLog{
		entries: []LogEntry{
			{Term: 0, Index: 0},
		},
		path: storagePath,
	}

	if storagePath != "" {
		if err := rl.load(); err != nil && !os.IsNotExist(err) {
			return nil, fmt.Errorf("loading raft log: %w", err)
		}
	}

	return rl, nil
}

func (rl *RaftLog) AppendEntry(entry LogEntry) {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	entry.Index = len(rl.entries)
	rl.entries = append(rl.entries, entry)
	rl.persist()
}

func (rl *RaftLog) AppendEntries(prevIndex int, entries []LogEntry) {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	for i, entry := range entries {
		idx := prevIndex + 1 + i
		if idx < len(rl.entries) {
			if rl.entries[idx].Term != entry.Term {
				rl.entries = rl.entries[:idx]
				rl.entries = append(rl.entries, entries[i:]...)
				break
			}
		} else {
			rl.entries = append(rl.entries, entries[i:]...)
			break
		}
	}
	rl.persist()
}

func (rl *RaftLog) GetEntry(index int) (LogEntry, bool) {
	rl.mu.RLock()
	defer rl.mu.RUnlock()

	if index < 0 || index >= len(rl.entries) {
		return LogEntry{}, false
	}

	return rl.entries[index], true
}

func (rl *RaftLog) GetEntriesFrom(index int) []LogEntry {
	rl.mu.RLock()
	defer rl.mu.RUnlock()

	if index >= len(rl.entries) {
		return nil
	}

	result := make([]LogEntry, len(rl.entries)-index)
	copy(result, rl.entries[index:])
	return result
}

func (rl *RaftLog) LastIndex() int {
	rl.mu.RLock()
	defer rl.mu.RUnlock()
	return len(rl.entries) - 1
}

func (rl *RaftLog) LastTerm() int {
	rl.mu.RLock()
	defer rl.mu.RUnlock()
	if len(rl.entries) == 0 {
		return 0
	}
	return rl.entries[len(rl.entries)-1].Term
}

func (rl *RaftLog) TermAt(index int) int {
	rl.mu.RLock()
	defer rl.mu.RUnlock()
	if index < 0 || index >= len(rl.entries) {
		return -1
	}
	return rl.entries[index].Term
}

// Len returns the total number of log entries (including sentinel).
func (rl *RaftLog) Len() int {
	rl.mu.RLock()
	defer rl.mu.RUnlock()
	return len(rl.entries)
}

// persist saves the log to disk.
func (rl *RaftLog) persist() {
	if rl.path == "" {
		return
	}
	data, err := json.Marshal(rl.entries)
	if err != nil {
		return
	}
	_ = os.WriteFile(rl.path+".log", data, 0644)
}

// load restores the log from disk.
func (rl *RaftLog) load() error {
	data, err := os.ReadFile(rl.path + ".log")
	if err != nil {
		return err
	}
	return json.Unmarshal(data, &rl.entries)
}
