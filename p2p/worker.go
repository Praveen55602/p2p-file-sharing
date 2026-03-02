package p2p

// import (
// 	"encoding/gob"
// 	"log"
// 	"p2p-network/p2p/message"
// 	"time"
// )

// // chunkWorker acts as a dedicated downloader for a specific peer connection.
// // It constantly pulls missing hashes from the channel and requests them.
// func (n *Node) chunkWorker(peerAddr string, encoder *gob.Encoder) {

// 	// This loop will naturally pause (block) if the channel is empty,
// 	// costing zero CPU until a download actually starts.
// 	for hash := range n.workerQueue {

// 		n.peerLacksMu.RLock()
// 		if n.peerLacks[peerAddr] != nil && n.peerLacks[peerAddr][hash] {
// 			n.peerLacksMu.Unlock()
// 			n.workerQueue <- hash
// 			// Optional but recommended: Add a tiny sleep so if NO peers have it,
// 			// your CPU doesn't spin at 100% instantly processing the same hash.
// 			time.Sleep(10 * time.Millisecond)
// 			continue
// 		}
// 		n.peerLacksMu.RUnlock()

// 		req := message.Message{
// 			Type:    message.MsgRequestChunk,
// 			Payload: hash,
// 		}

// 		err := encoder.Encode(&req)
// 		if err != nil {
// 			log.Printf("[Node %s] Lost connection to %s. Re-queuing chunk %s\n", n.ListenAddr, peerAddr, hash[:8])

// 			// FAULT TOLERANCE: The peer died before we could ask.
// 			// Put the hash right back on the conveyor belt for another worker to grab.
// 			n.workerQueue <- hash

// 			// Kill this specific worker goroutine since the connection is dead.
// 			return
// 		}

// 		// (In a highly advanced production system, you would wait for a response here
// 		// before grabbing the next hash to avoid overwhelming the peer's bandwidth.
// 		// For our MVP, we will let the workers pull as fast as they can!)
// 	}
// }
