package p2p

import (
	"encoding/gob"
	"fmt"
	"log"
	"net"
	"os"
	"p2p-network/p2p/message"
	"path/filepath"
	"sync"

	"github.com/Praveen55602/file-chunker/assembler"
	"github.com/Praveen55602/file-chunker/manifest"
)

// Node represents a single peer in our P2P network
type Node struct {
	ListenAddr string
	Listener   net.Listener
	KnownPeers *message.PeerStore

	// State management for our active download
	mu           sync.Mutex // Protects state from concurrent goroutines
	workerQueue  chan string
	assembler    *assembler.Assembler       // Handles the file writing
	activeChunks map[string]bool            // The checklist to see what all chunks are downloaded.
	peerLacks    map[string]map[string]bool //Tracks what peers DO NOT have.
	peerLacksMu  sync.RWMutex
}

// NewNode initializes a new node
func NewNode(listenAddr string) *Node {
	return &Node{
		ListenAddr:   listenAddr,
		KnownPeers:   message.NewPeerStore(),
		activeChunks: make(map[string]bool),
		// We use a large buffered channel so we can instantly dump
		// thousands of hashes into it without blocking the main thread.
		workerQueue: make(chan string, 50000),
		peerLacks:   make(map[string]map[string]bool),
	}
}

// Start boots up the TCP server and begins accepting connections
func (n *Node) Start() error {
	ln, err := net.Listen("tcp", n.ListenAddr)
	if err != nil {
		return err
	}
	n.Listener = ln
	log.Printf("[Node: %s] node listening on %s", n.ListenAddr, n.ListenAddr)

	return n.acceptLoop()
}

func (n *Node) acceptLoop() error {
	for {
		conn, err := n.Listener.Accept()
		if err != nil {
			log.Printf("Accept error : %v", err)
			continue
		}
		encoder := gob.NewEncoder(conn)
		//fix the addresss
		n.sendHandshake(encoder, conn.RemoteAddr().String())
		go n.handleConnection(conn, encoder)
	}
}

func (n *Node) handleConnection(conn net.Conn, encoder *gob.Encoder) {
	// In production, we'd want to handle connection teardown gracefully,
	// but for now, ensure it closes when the function exits.
	defer conn.Close()

	// Set up a decoder to read incoming messages continuously
	decoder := gob.NewDecoder(conn)

	//Infinite read loop from this specific connection
	for {
		var msg message.Message
		// Decode blocks until a complete Gob message is received
		err := decoder.Decode(&msg)
		if err != nil {
			//this remote addrs problem needs to be addressed.
			log.Printf("[Node: %s] connection closed or decode error from %s: %v\n", n.ListenAddr, conn.RemoteAddr(), err)
			return
		}

		// 3. Route the message based on its Type
		n.processMessage(encoder, msg)
	}
}

func (n *Node) processMessage(encoder *gob.Encoder, msg message.Message) {
	switch msg.Type {
	case message.MsgHandshake:
		n.msgHandshakeHandler(msg, encoder)
	case message.MsgRequestPeers:
		// A peer is asking who we know(gossip protocol) Send them our peerStore
		n.msgRequestPeersHandler(msg, encoder)
	case message.MsgProvidePeers:
		// Someone has responded so our request for known peers
		n.msgProvidePeerListHandler(msg)
	case message.MsgProvideChunk:
		// someone send us some data that we had requested
		n.msgProvideChunkHandler(msg)
	case message.MsgRequestChunk:
		n.msgRequestChunkHandler(msg, encoder)
	case message.MsgCancelChunk:
	case message.MsgChunkNotFound:
		n.msgChunkNotFoundHandler(msg)
	}

}

func (n *Node) msgChunkNotFoundHandler(msg message.Message) {
	payload, ok := msg.Payload.(message.ChunkNotFoundPayload)
	if !ok {
		return
	}
	n.peerLacksMu.Lock()
	if n.peerLacks[payload.PeerAddr] == nil {
		n.peerLacks[payload.PeerAddr] = make(map[string]bool)
	}
	n.peerLacks[payload.PeerAddr][payload.Hash] = true // Mark it!
	n.peerLacksMu.Unlock()

	log.Printf("[Node %s] Peer %s rejected chunk %s. Re-queuing.\n", n.ListenAddr, payload.PeerAddr, payload.Hash[:8])

	// Instantly put it back on the queue, skipping the 5-second timeout!
	n.workerQueue <- payload.Hash
}

func (n *Node) msgRequestChunkHandler(msg message.Message, encoder *gob.Encoder) {
	payload, ok := msg.Payload.(message.RequestChunkPayload)
	if !ok {
		return
	}

	// 1. The peer wants a chunk! Let's look for it on our local disk.
	chunkPath := filepath.Join("./chunks", payload.Hash)
	data, err := os.ReadFile(chunkPath)
	if err != nil {
		log.Printf("[Node %s] I don't have chunk %s. Telling peer.\n", n.ListenAddr, payload.Hash[:8])
		encoder.Encode(&message.Message{
			Type:    message.MsgChunkNotFound,
			Payload: message.ChunkNotFoundPayload{Hash: payload.Hash, PeerAddr: n.ListenAddr},
		})
		return
	}

	// 2. We have the data! Package it into our response envelope.
	response := message.Message{
		Type: message.MsgProvideChunk,
		Payload: message.ProvideChunkPayload{
			Hash: payload.Hash,
			Data: data,
		},
	}

	// 3. Send the heavy bytes back over the exact same TCP connection
	if err := encoder.Encode(&response); err != nil {
		log.Printf("[Node %s] Failed to upload chunk to peer: %v\n", n.ListenAddr, err)
	} else {
		log.Printf("[Node %s] Uploaded chunk %s to peer!\n", n.ListenAddr, payload.Hash[:8])
	}
}

func (n *Node) msgProvideChunkHandler(msg message.Message) {
	payload, ok := msg.Payload.(message.ProvideChunkPayload)
	if !ok {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	// If we already finished this chunk (maybe two peers sent it), ignore it
	if n.activeChunks[payload.Hash] {
		return
	}

	// Hand it to the chunker to verify the SHA-256 hash and write to disk
	err := n.assembler.WriteChunk(payload.Hash, payload.Data)
	if err != nil {
		log.Printf("REJECTED CHUNK %s: %v\n", payload.Hash[:8], err)
		// FAULT TOLERANCE: The peer sent us bad data. Put it back on the queue!

		//this might cause issue, since if someone sends wrong hash then we might accidently add a unknown hash in our worker queue
		n.workerQueue <- payload.Hash
		return
	}

	// Success! Mark it off the checklist
	n.activeChunks[payload.Hash] = true
	log.Printf("[Node %s] Verified and saved chunk %s\n", n.ListenAddr, payload.Hash[:8])

	// Check if the entire file is done
	// n.checkIfDownloadComplete()
}

func (n *Node) msgHandshakeHandler(msg message.Message, encoder *gob.Encoder) {
	payload, ok := msg.Payload.(message.HandshakePayload)
	if !ok {
		log.Printf("[Node: %s] failed to decode HandshakePayload\n", n.ListenAddr)
		return
	}

	log.Printf("[Node %s] handshake received! from peer %s\n", n.ListenAddr, payload.ListenAddr)
	log.Printf("[Node: %s] preparing to connect with peer %s\n", n.ListenAddr, payload.ListenAddr)
	// NOW we safely add them to our address book
	n.KnownPeers.Add(payload.ListenAddr)
	n.requestPeers(encoder, payload.ListenAddr)
	go n.chunkWorker(payload.ListenAddr, encoder)
}

func (n *Node) msgRequestPeersHandler(msg message.Message, encoder *gob.Encoder) {
	payload, ok := msg.Payload.(string)
	if !ok {
		log.Println("Failed to decode peer list request payload")
		return
	}

	peerList := n.KnownPeers.GetAll()
	response := message.Message{
		Type:    message.MsgProvidePeers,
		Payload: message.PeerListPayload{Peers: peerList, SenderAddrs: n.ListenAddr},
	}
	encoder.Encode(&response)
	log.Printf("[Node: %s] shared %d known peers with %s\n", n.ListenAddr, len(peerList), payload)
}

func (n *Node) msgProvidePeerListHandler(msg message.Message) {
	payload, ok := msg.Payload.(message.PeerListPayload)
	if !ok {
		log.Println("Failed to decode PeerListPayload")
		return
	}
	log.Printf("[Node: %s] received list of %d peers, from node %s\n", n.ListenAddr, len(payload.Peers), payload.SenderAddrs)
	for _, addr := range payload.Peers {
		// Don't dial ourselves, and don't dial people we already know
		if addr == n.ListenAddr || n.KnownPeers.Has(addr) {
			continue
		}
		log.Printf("[Node: %s] discovered new peer %s! connecting...\n", n.ListenAddr, addr)

		// Run in a goroutine so we don't block the read loop
		go func(addr string) {
			if err := n.ConnectToPeer(addr); err != nil {
				log.Printf("Error connecting to peer %s: %v\n", addr, err)
			}
		}(addr)
	}
}

func (n *Node) provideManifest(payload message.ManifestPayload) {
	log.Printf("[Node %s] Received Manifest for file: %s (Size: %d bytes)\n", n.ListenAddr, payload.Manifest.Filename, payload.Manifest.TotalSize)

	// Initialize our state safely using the Mutex
	n.mu.Lock()
	targetFile := payload.Manifest.Filename
	assembler, err := assembler.NewAssembler(payload.Manifest, targetFile)
	if err != nil {
		log.Printf("Failed to initialize assembler: %v\n", err)
		n.mu.Unlock()
		return
	}
	n.assembler = assembler

	// Populate our checklist
	for _, hash := range payload.Manifest.ChunkHashes {
		n.activeChunks[hash] = false
	}
	n.mu.Unlock()
}

func (n *Node) requestChunks(encoder *gob.Encoder, chunkHashes []string) {
	n.mu.Lock()
	defer n.mu.Unlock()

	for _, hash := range chunkHashes {
		// Means chunk already downloaded
		if n.activeChunks[hash] {
			continue
		}

		req := message.Message{
			Type:    message.MsgRequestChunk,
			Payload: hash,
		}

		if err := encoder.Encode(&req); err != nil {
			log.Printf("Failed to request chunk %s: %v\n", hash[:8], err)
		}
	}
}

// requestPeers sends a request for the peer's address book
func (n *Node) requestPeers(encoder *gob.Encoder, addr string) {
	log.Printf("[Node: %s] requesting peers from node %s\n", n.ListenAddr, addr)
	req := message.Message{
		Type:    message.MsgRequestPeers,
		Payload: n.ListenAddr,
	}
	if err := encoder.Encode(&req); err != nil {
		log.Printf("[Node: %s], failed to ask for peers from the node %s due to error: %v\n", n.ListenAddr, addr, err)
	}
}

func (n *Node) ConnectToPeer(peerAddr string) error {
	//Dial the remote peer
	conn, err := net.Dial("tcp", peerAddr)
	if err != nil {
		return fmt.Errorf("[Node: %s] failed to dial peer %s: %v", n.ListenAddr, peerAddr, err)
	}
	log.Printf("[Node: %s] successfully dialed %s\n", n.ListenAddr, peerAddr)

	encoder := gob.NewEncoder(conn)
	n.sendHandshake(encoder, peerAddr) // Tell them our real address

	go n.handleConnection(conn, encoder)

	return nil
}

// sendHandshake introduces our true listening address to the peer
func (n *Node) sendHandshake(encoder *gob.Encoder, addr string) {
	req := message.Message{
		Type: message.MsgHandshake,
		Payload: message.HandshakePayload{
			ListenAddr: n.ListenAddr, // e.g., "localhost:4000"
		},
	}
	if err := encoder.Encode(&req); err != nil {
		log.Printf("[Node: %s] failed to send handshake: %v\n", n.ListenAddr, err)
	} else {
		log.Printf("[Node: %s] successfully sent handshake message to node %s\n", n.ListenAddr, addr)
	}
}

func (n *Node) StartDownload(manifest *manifest.Manifest, targetFile string) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	log.Printf("Initializing download for %s (%d chunks)\n", manifest.Filename, len(manifest.ChunkHashes))

	assembler, err := assembler.NewAssembler(manifest, targetFile)
	if err != nil {
		return err
	}
	n.assembler = assembler
	n.activeChunks = make(map[string]bool)
	// Dump every single hash onto the conveyor belt
	for _, hash := range manifest.ChunkHashes {
		n.activeChunks[hash] = false
		n.workerQueue <- hash // The sleeping workers will instantly wake up and grab these!
	}

	return nil
}
