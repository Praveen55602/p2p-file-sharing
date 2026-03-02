package message

import (
	"sync"
)

// PeerStore manages a thread-safe list of known, active peers in the swarm
type PeerStore struct {
	mu    sync.RWMutex
	peers map[string]bool
}

func NewPeerStore() *PeerStore {
	return &PeerStore{
		peers: make(map[string]bool),
	}
}

// Add safely registers a new peer address
func (ps *PeerStore) Add(addr string) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.peers[addr] = true
}

// GetAll safely retrieves a snapshot of all known peer addresses
func (ps *PeerStore) GetAll() []string {
	ps.mu.RLock()
	defer ps.mu.RUnlock()

	list := make([]string, 0, len(ps.peers))
	for addr := range ps.peers {
		list = append(list, addr)
	}
	return list
}

// Has checks if we already know about a peer
func (ps *PeerStore) Has(addr string) bool {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	return ps.peers[addr]
}
