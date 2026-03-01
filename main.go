package main

import (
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
	defer conn.Close()
	// For now, we'll just send a simple greeting to prove it works
	fmt.Fprintf(conn, "Handshake successful. Welcome to the node!\n")

	// TODO: Implement read loop to receive messages from this peer
}

func main() {
	// Boot up our first node on port 3000
	node := NewNode(":3000")
	log.Fatal(node.Start())
}
