package p2p

import (
	"context"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"p2p-network/p2p/proto"

	"github.com/Praveen55602/file-chunker/assembler"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type Node struct {
	// This ensures our struct officially satisfies the gRPC server interface
	proto.UnimplementedP2PNodeServer

	ListenAddr string
	KnownPeers *PeerStore
	grpcServer *grpc.Server

	// Maps a peer's address to their active gRPC Client Stub
	peers   map[string]proto.P2PNodeClient
	peersMu sync.RWMutex

	// Download State
	mu           sync.Mutex
	assembler    *assembler.Assembler
	activeChunks map[string]bool
	workQueue    chan string
}

func NewNode(listenAddr string) *Node {
	return &Node{
		ListenAddr:   listenAddr,
		KnownPeers:   NewPeerStore(),
		peers:        make(map[string]proto.P2PNodeClient),
		activeChunks: make(map[string]bool),
		workQueue:    make(chan string, 50000),
	}
}

// Start boots up the gRPC HTTP/2 server
func (n *Node) Start() error {
	lis, err := net.Listen("tcp", n.ListenAddr)
	if err != nil {
		return err
	}

	n.grpcServer = grpc.NewServer()

	// We register our Node struct to handle the P2PNode endpoints we generated
	proto.RegisterP2PNodeServer(n.grpcServer, n)

	log.Printf("gRPC P2P Node listening on %s\n", n.ListenAddr)

	// This blocks forever and handles all incoming connections and multiplexing automatically!
	return n.grpcServer.Serve(lis)
}

// 1. Handshake: A peer is introducing themselves to us
func (n *Node) Handshake(ctx context.Context, req *proto.NodeInfo) (*proto.NodeInfo, error) {
	log.Printf("[Node %s] Handshake received from %s", n.ListenAddr, req.ListenAddr)
	n.KnownPeers.Add(req.ListenAddr)

	// We reply with our own address
	return &proto.NodeInfo{ListenAddr: n.ListenAddr}, nil
}

// 2. Gossip: A peer is asking for our address book
func (n *Node) ExchangePeers(ctx context.Context, req *proto.PeerList) (*proto.PeerList, error) {
	// Add any new peers they told us about
	for _, addr := range req.Addresses {
		if addr != n.ListenAddr && !n.KnownPeers.Has(addr) {
			log.Printf("[Node %s] Discovered new peer via gossip: %s", n.ListenAddr, addr)
			n.KnownPeers.Add(addr)
			// (In the next step, we will trigger the client to dial them here)
		}
	}

	// Reply with everyone we know
	return &proto.PeerList{Addresses: n.KnownPeers.GetAll()}, nil
}

// 3. The Download: A peer wants a file chunk!
func (n *Node) DownloadChunk(req *proto.ChunkRequest, stream proto.P2PNode_DownloadChunkServer) error {
	chunkPath := filepath.Join("./chunks", req.Hash)
	file, err := os.Open(chunkPath)
	if err != nil {
		// gRPC uses standard status codes. This explicitly tells the client "I don't have it!"
		return status.Errorf(codes.NotFound, "Chunk not found on this node")
	}
	defer file.Close()

	// THE MAGIC FIX: We stream the 512KB chunk in tiny 64KB blocks.
	// If the client's Watchdog timer cancels the request, stream.Send() will instantly
	// throw an error and break the loop, saving us from reading the rest of the file!
	buf := make([]byte, 64*1024)
	for {
		bytesRead, err := file.Read(buf)
		if err == io.EOF {
			break // File is done!
		}
		if err != nil {
			return err
		}

		// Push the 64KB block over the HTTP/2 stream
		if err := stream.Send(&proto.ChunkPayload{Data: buf[:bytesRead]}); err != nil {
			log.Printf("[Node %s] Upload aborted by client for chunk %s", n.ListenAddr, req.Hash[:8])
			return err
		}
	}

	log.Printf("[Node %s] Successfully uploaded chunk %s", n.ListenAddr, req.Hash[:8])
	return nil
}

// ConnectToPeer acts as the gRPC Client, establishing a connection and gossiping
func (n *Node) ConnectToPeer(peerAddr string) error {
	// 1. Prevent dialing ourselves or peers we already established connections with
	if peerAddr == n.ListenAddr || n.KnownPeers.Has(peerAddr) {
		return nil
	}
	log.Printf("[Node %s] Dialing peer %s...", n.ListenAddr, peerAddr)

	// 2. Establish the HTTP/2 connection (Using 'insecure' because we aren't using TLS/SSL certificates for local testing)
	conn, err := grpc.NewClient(peerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}

	// 3. Create the Client Stub from our generated protobuf code
	client := proto.NewP2PNodeClient(conn)

	// We use a 5-second timeout for the initial introduction
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// --- THE HANDSHAKE ---
	reqInfo := &proto.NodeInfo{ListenAddr: n.ListenAddr}
	_, err = client.Handshake(ctx, reqInfo)
	if err != nil {
		conn.Close()
		return err
	}

	n.KnownPeers.Add(peerAddr)

	// Save this client stub in our connection pool so the chunk workers can use it later!
	n.peersMu.Lock()
	n.peers[peerAddr] = client
	n.peersMu.Unlock()

	log.Printf("[Node %s] Handshake successful! with peer %s\n", n.ListenAddr, peerAddr)

	// --- THE GOSSIP (Peer Exchange) ---
	peerListReq := &proto.PeerList{Addresses: n.KnownPeers.GetAll()}
	peerListRes, err := client.ExchangePeers(ctx, peerListReq)
	if err != nil {
		log.Printf("Failed to exchange peers with %s: %v", peerAddr, err)
		return nil // We don't drop the connection just because gossip failed
	}

	// Process the new peers they just gave us
	for _, newPeerAddr := range peerListRes.Addresses {
		if newPeerAddr != n.ListenAddr && !n.KnownPeers.Has(newPeerAddr) {
			log.Printf("[Node %s] Discovered new peer via gossip: %s! Auto-dialing...\n", n.ListenAddr, newPeerAddr)

			// Recursively dial the newly discovered peer in the background!
			go n.ConnectToPeer(newPeerAddr)
		}
	}

	// (In the next step, we will start the chunkWorker goroutine here)

	return nil
}
