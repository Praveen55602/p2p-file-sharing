package p2p

import (
	"p2p-network/p2p/proto"
	"sync"
)

// PeerStore manages a thread-safe list of known, active peers in the swarm
type PeerStore struct {
	mu    sync.RWMutex
	peers map[string]proto.P2PNodeClient
}

func NewPeerStore() *PeerStore {
	return &PeerStore{
		peers: make(map[string]proto.P2PNodeClient),
	}
}

// Add safely registers a new peer address
func (ps *PeerStore) Add(addr string, client proto.P2PNodeClient) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.peers[addr] = client
}

func (ps *PeerStore) Remove(addr string) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	delete(ps.peers, addr)
}

func (ps *PeerStore) AddClient(addr string, client proto.P2PNodeClient) {
	// ps.mu.Lock()
	// defer ps.mu.Unlock()
	ps.peers[addr] = client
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
	_, ok := ps.peers[addr]
	return ok
}
