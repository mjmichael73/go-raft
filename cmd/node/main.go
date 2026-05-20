package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/mjmichael73/go-raft"
)

func main() {
	var (
		id          = flag.Int("id", 1, "Server ID")
		address     = flag.String("addr", ":8001", "Server address")
		peersFlag   = flag.String("peers", "", "Comma-separated peer addresses (id:addr,...)")
		storagePath = flag.String("storage", "", "Path prefix for persistent storage")
	)
	flag.Parse()

	peers := parsePeers(*peersFlag)

	allPeers := append(peers, raft.PeerConfig{ID: *id, Address: "http://127.0.0.1" + *address})

	config := raft.Config{
		ID:              *id,
		Peers:           allPeers,
		ElectionTimeout: 150 * time.Millisecond,
		HeartbeatTick:   50 * time.Millisecond,
		StoragePath:     fmt.Sprintf("%s/node-%d", *storagePath, *id),
	}

	if *storagePath != "" {
		if err := os.MkdirAll(*storagePath, 0755); err != nil {
			log.Fatalf("creating storage directory: %v", err)
		}
	}

	commitCh := make(chan raft.CommitEntry, 100)

	raftNode, err := raft.NewRaft(config, commitCh)
	if err != nil {
		log.Fatalf("creating raft node: %v", err)
	}

	kvStore := raft.NewKVStore(raftNode, commitCh)

	server := raft.NewServer(*id, *address, raftNode, kvStore)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigCh
		fmt.Println("\nShutting down...")
		raftNode.Stop()
		os.Exit(0)
	}()

	log.Fatalf("Server error: %v", server.Start())
}

func parsePeers(peersFlag string) []raft.PeerConfig {
	if peersFlag == "" {
		return nil
	}

	var peers []raft.PeerConfig
	for _, p := range strings.Split(peersFlag, ",") {
		parts := strings.SplitN(p, ":", 2)
		if len(parts) != 2 {
			log.Fatalf("invalid peer format: %s (expected id:address)", p)
		}
		var id int
		fmt.Sscanf(parts[0], "%d", &id)
		peers = append(peers, raft.PeerConfig{ID: id, Address: parts[1]})
	}
	return peers
}
