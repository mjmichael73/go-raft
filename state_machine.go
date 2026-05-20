package raft

import (
	"fmt"
	"sync"
)

// KVStore is a simple key-value state machine driven by Raft.
type KVStore struct {
	mu       sync.RWMutex
	store    map[string]string
	commitCh chan CommitEntry
	raft     *Raft

	// Pending client requests waiting for log entries to be committed
	pendingMu sync.Mutex
	pending   map[int]chan Result // index → channel
}

// Result represents the result of a command applied to the state machine.
type Result struct {
	Value string
	Err   error
}

// NewKVStore creates a new key-value store backed by Raft.
func NewKVStore(raft *Raft, commitCh chan CommitEntry) *KVStore {
	kv := &KVStore{
		store:    make(map[string]string),
		commitCh: commitCh,
		raft:     raft,
		pending:  make(map[int]chan Result),
	}
	go kv.applyLoop()
	return kv
}

// Set stores a key-value pair through Raft consensus.
func (kv *KVStore) Set(key, value string) error {
	cmd := Command{Op: "set", Key: key, Value: value}
	return kv.propose(cmd)
}

// Delete removes a key through Raft consensus.
func (kv *KVStore) Delete(key string) error {
	cmd := Command{Op: "delete", Key: key}
	return kv.propose(cmd)
}

// Get reads a value directly from the local state machine.
// Note: For linearizable reads, you'd need to implement a read index mechanism.
func (kv *KVStore) Get(key string) (string, bool) {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	val, ok := kv.store[key]
	return val, ok
}

// propose proposes a command to the Raft cluster and waits for it to be committed.
func (kv *KVStore) propose(cmd Command) error {
	index, _, isLeader := kv.raft.Submit(cmd)
	if !isLeader {
		return fmt.Errorf("not the leader")
	}

	// Register a pending channel for this log index
	ch := make(chan Result, 1)
	kv.pendingMu.Lock()
	kv.pending[index] = ch
	kv.pendingMu.Unlock()

	// Wait for the command to be applied
	result := <-ch
	return result.Err
}

// applyLoop applies committed Raft log entries to the KV state machine.
func (kv *KVStore) applyLoop() {
	for entry := range kv.commitCh {
		cmd, ok := entry.Command.(Command)
		if !ok {
			// Try JSON unmarshaling (when decoded from JSON transport)
			if m, ok2 := entry.Command.(map[string]interface{}); ok2 {
				cmd = Command{
					Op:    m["op"].(string),
					Key:   m["key"].(string),
					Value: fmt.Sprintf("%v", m["value"]),
				}
			}
		}

		var result Result

		kv.mu.Lock()
		switch cmd.Op {
		case "set":
			kv.store[cmd.Key] = cmd.Value
		case "delete":
			delete(kv.store, cmd.Key)
		default:
			result.Err = fmt.Errorf("unknown operation: %s", cmd.Op)
		}
		kv.mu.Unlock()

		// Notify any waiting client
		kv.pendingMu.Lock()
		if ch, ok := kv.pending[entry.Index]; ok {
			ch <- result
			delete(kv.pending, entry.Index)
		}
		kv.pendingMu.Unlock()
	}
}
