package main

import (
	"flag"
	"log"
	"p2p-network/p2p"
	"time"
)

func main() {
	listenAddr := flag.String("listen", ":3000", "Port to listen on")
	peerAddr := flag.String("peer", "", "Initial peer to connect to")
	flag.Parse()

	node := p2p.NewNode(*listenAddr)

	// 1. Start listening
	go func() {
		if err := node.Start(); err != nil {
			log.Fatalf("Server failed: %v", err)
		}
	}()
	time.Sleep(1 * time.Second) // Let the server boot

	// 2. If a peer flag was provided, dial it to join the swarm
	if *peerAddr != "" {
		log.Printf("Bootstrapping network by connecting to %s...\n", *peerAddr)
		if err := node.ConnectToPeer(*peerAddr); err != nil {
			log.Printf("Failed to connect to initial peer: %v", err)
		}
	}

	// 3. Keep the node running
	select {}
}
