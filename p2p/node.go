package p2p

import (
	"encoding/gob"
	"fmt"
	"log"
	"net"
)

// Node represents a single peer in our P2P network
type Node struct {
	ListenAddr string
	Listener   net.Listener
}

// NewNode initializes a new node
func NewNode(listenAddr string) *Node {
	return &Node{
		ListenAddr: listenAddr,
	}
}

// Start boots up the TCP server and begins accepting connections
func (n *Node) Start() error {
	ln, err := net.Listen("tcp", n.ListenAddr)
	if err != nil {
		return err
	}
	n.Listener = ln
	log.Printf("Node listening on %s", n.ListenAddr)

	return n.acceptLoop()
}

func (n *Node) acceptLoop() error {
	for {
		conn, err := n.Listener.Accept()
		if err != nil {
			log.Printf("Accept error : %v", err)
			continue
		}
		log.Printf("Accepted new peer connection from %s\n", conn.RemoteAddr())

		// Handle each peer connection concurrently
		go n.handleConnection(conn)
	}
}

func (n *Node) handleConnection(conn net.Conn) {
	// In production, we'd want to handle connection teardown gracefully,
	// but for now, ensure it closes when the function exits.
	defer conn.Close()

	// gob encoder to send the initial message to the peer
	encoder := gob.NewEncoder(conn)
	handshakeMsg := Message{
		Type:    MsgHandshake,
		Payload: []byte(n.ListenAddr),
	}

	if err := encoder.Encode(&handshakeMsg); err != nil {
		log.Printf("Failed to send handshake: %v\n", err)
		return
	}

	// Set up a decoder to read incoming messages continuously
	decoder := gob.NewDecoder(conn)

	//Infinite read loop from this specific connection
	for {
		var msg Message
		// Decode blocks until a complete Gob message is received
		err := decoder.Decode(&msg)
		if err != nil {
			log.Printf("Connection closed or decode error from %s: %v\n", conn.RemoteAddr(), err)
			return
		}

		// 3. Route the message based on its Type
		n.processMessage(conn, msg)
	}
}

func (n *Node) processMessage(conn net.Conn, msg Message) {
	switch msg.Type {
	case MsgHandshake:
		log.Printf("[Node %s] Received Handshake from peer: %s\n", n.ListenAddr, string(msg.Payload))
	case MsgRequestFile:
		log.Printf("[Node %s] Peer %s is requesting a file...\n", n.ListenAddr, conn.RemoteAddr())
		// TODO: Implement file retrieval and chunk transmission
	default:
		log.Printf("Received unknown message type: %d\n", msg.Type)
	}
}

func (n *Node) ConnectToPeer(peerAddr string) error {
	//Dial the remote peer
	conn, err := net.Dial("tcp", peerAddr)
	if err != nil {
		return fmt.Errorf("failed to dial peer %s: %w", peerAddr, err)
	}
	log.Printf("Node %s successfully dialed and connected to peer %s\n", n.ListenAddr, peerAddr)

	// Hand off the connection to our handler concurrently
	// This allows us to dial multiple peers without blocking
	go n.handleConnection(conn)

	return nil
}
