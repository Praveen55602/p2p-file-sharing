package main

import (
	"log"
	"p2p-network/p2p"
	"time"
)

func main() {
	// Boot up our first node on port 3000
	node := p2p.NewNode(":3000")
	go func() {
		log.Fatal(node.Start())
	}()

	// Give Node 1 a split second to ensure its listener is ready
	time.Sleep(1 * time.Second)

	// Boot up another node to test the p2p connection
	// Boot up our first node on port 3000
	node2 := p2p.NewNode(":4000")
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
