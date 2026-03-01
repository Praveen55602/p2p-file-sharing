package main

import (
	"fmt"
	"log"
	"net"
	"time"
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
	// Send a quick greeting
	fmt.Fprintf(conn, "Hello from node %s!\n", n.ListenAddr)

	//Buffer to hold incoming data
	buf := make([]byte, 1024)

	//Infinite read loop from this specific connection
	for {
		readLen, err := conn.Read(buf)
		if err != nil {
			log.Printf("Connection closed or error reading from %s: %v\n", conn.RemoteAddr(), err)
			return // Exit the goroutine if the connection drops
		}
		// Print whatever we receive from the peer
		fmt.Printf("[Received at %s]: %s", n.ListenAddr, string(buf[:readLen]))
	}
}

func main() {
	// Boot up our first node on port 3000
	node := NewNode(":3000")
	go func() {
		log.Fatal(node.Start())
	}()

	// Give Node 1 a split second to ensure its listener is ready
	time.Sleep(1 * time.Second)

	// Boot up another node to test the p2p connection
	// Boot up our first node on port 3000
	node2 := NewNode(":4000")
	go func() {
		log.Fatal(node2.Start())
	}()

	// Give Node 2 a split second to ensure its listener is ready
	time.Sleep(1 * time.Second)

	if err := node2.ConnectToPeer("localhost" + node.ListenAddr); err != nil {
		log.Fatal(err)
	}

	// Prevent the main thread from exiting immediately.
	// An empty select statement blocks forever, keeping our background goroutines running.
	select {}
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
