package p2p

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"p2p-network/p2p/common"
	"p2p-network/p2p/proto"

	"github.com/Praveen55602/file-chunker/assembler"
	"github.com/Praveen55602/file-chunker/manifest"
	man "github.com/Praveen55602/file-chunker/manifest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type Node struct {
	// This ensures our struct officially satisfies the gRPC server interface
	proto.UnimplementedP2PNodeServer
	ListenAddr      string
	PublicAddr      string
	KnownPeers      *PeerStore
	AutoDialedPeers *PeerStore
	grpcServer      *grpc.Server
	mu              sync.Mutex
	activeLeechers  map[*manifest.Manifest]Leecher
}

func NewNode(listenAddr string, publicAddr string) *Node {
	return &Node{
		ListenAddr:      listenAddr,
		PublicAddr:      publicAddr,
		KnownPeers:      NewPeerStore(),
		AutoDialedPeers: NewPeerStore(),
		activeLeechers:  make(map[*manifest.Manifest]Leecher),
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
	n.KnownPeers.Add(req.ListenAddr, nil)

	// We reply with our own address
	return &proto.NodeInfo{ListenAddr: n.PublicAddr}, nil
}

// 2. Gossip: A peer is asking for our address book
func (n *Node) ExchangePeers(ctx context.Context, req *proto.PeerList) (*proto.PeerList, error) {
	// Add any new peers they told us about
	for _, addr := range req.Addresses {
		if addr != n.ListenAddr && !n.KnownPeers.Has(addr) && addr != n.PublicAddr {
			log.Printf("[Node %s] Discovered new peer via gossip: %s", n.ListenAddr, addr)
			n.KnownPeers.Add(addr, nil)
		}
	}

	// Reply with everyone we know
	return &proto.PeerList{Addresses: n.KnownPeers.GetAll()}, nil
}

// 3. The Download: A peer wants a file chunk!
func (n *Node) DownloadChunk(req *proto.ChunkRequest, stream proto.P2PNode_DownloadChunkServer) error {

	chunkDir := common.GetFilePath(common.ChunkDir) //common.GetChunksDir()
	if chunkDir == "" {
		// log.Printf("[DownloadChunk] failed to get files directory: %w", err)
		return status.Errorf(codes.Internal, "Internal server error")
	}

	//need to work and find some better logic for this part
	fileName := req.ManifestId[:len(req.ManifestId)-4]
	// fileName, err := common.GetFileNameFromManifest(tmpManifest)
	// if err != nil {
	// 	log.Printf("[DownloadChunk] failed to get file name from manifest: %w", err)
	// 	return status.Errorf(codes.Internal, "Internal server error")
	// }
	chunkPath := filepath.Join(chunkDir, fileName, req.Hash)
	file, err := os.Open(chunkPath)
	if err != nil {
		// gRPC uses standard status codes. This explicitly tells the client "I don't have it!"
		return status.Errorf(codes.NotFound, "Chunk not found on this node failed to open file")
	}
	defer file.Close()

	// We stream the 512KB chunk in tiny 64KB blocks.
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
	if peerAddr == n.ListenAddr || n.KnownPeers.Has(peerAddr) || peerAddr == n.PublicAddr {
		log.Printf("[ConnectToPeer] Already known peer %s!", peerAddr)
		return nil
	}
	log.Printf("[Node %s] Dialing peer %s...", n.ListenAddr, peerAddr)

	// 2. Establish the HTTP/2 connection (Using 'insecure' because we aren't using TLS/SSL certificates for local testing)
	conn, err := grpc.NewClient(peerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("failed to dial peer %s: %w", peerAddr, err)
	}

	// 3. Create the Client Stub from our generated protobuf code
	client := proto.NewP2PNodeClient(conn)

	// We use a 5-second timeout for the initial introduction
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// --- THE HANDSHAKE ---
	reqInfo := &proto.NodeInfo{ListenAddr: n.PublicAddr}
	_, err = client.Handshake(ctx, reqInfo)
	if err != nil {
		conn.Close()
		return fmt.Errorf("failed to handshake with %s: %w", peerAddr, err)
	}

	// Save this client stub in our connection pool so the chunk workers can use it later!
	n.KnownPeers.Add(peerAddr, client)

	log.Printf("[Node %s] Handshake successful! with peer %s\n", n.ListenAddr, peerAddr)

	// --- THE GOSSIP (Peer Exchange) ---
	peerListReq := &proto.PeerList{Addresses: n.KnownPeers.GetAll()}
	// peerListReq.Addresses = append(peerListReq.Addresses, n.ListenAddr)

	peerListRes, err := client.ExchangePeers(ctx, peerListReq)
	if err != nil {
		log.Printf("Failed to exchange peers with %s: %v", peerAddr, err)
		return nil // We don't drop the connection just because gossip failed
	}

	// Process the new peers they just gave us
	for _, newPeerAddr := range peerListRes.Addresses {
		if newPeerAddr != n.ListenAddr && !n.KnownPeers.Has(newPeerAddr) && newPeerAddr != n.PublicAddr &&
			!n.AutoDialedPeers.Has(newPeerAddr) {
			log.Printf("[Node %s] Discovered new peer via gossip: %s! Auto-dialing...\n", n.ListenAddr, newPeerAddr)
			n.AutoDialedPeers.Add(newPeerAddr, nil)
			// Recursively dial the newly discovered peer in the background!
			go func() {
				if err := n.ConnectToPeer(newPeerAddr); err != nil {
					log.Printf("failed to connect with discovered peer: %s err: %v\n", newPeerAddr, err)
				}
				n.AutoDialedPeers.Remove(newPeerAddr)
			}()
		}
	}
	return nil
}

// filename
func (n *Node) StartDownload(manifestDir string, downloadDir string) (*man.Manifest, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	// runtime.Breakpoint()
	manifest, err := manifest.LoadManifest(manifestDir)
	if err != nil {
		log.Print(err)
		return nil, err
	}

	if n.activeLeechers[manifest].LeechingOn != nil {
		return nil, fmt.Errorf("download already in progress")
	}
	log.Printf("Initializing download for %s (%d chunks)\n", manifest.Filename, len(manifest.ChunkHashes))

	// runtime.Breakpoint()
	filePath, err := downloadDirectorySetup(manifest, downloadDir)
	if err != nil {
		return nil, err
	}

	// runtime.Breakpoint()
	fileChunkDir, err := chunkDirectorySetup(manifest)
	if err != nil {
		return nil, err
	}
	//create a assembler which will assemble the chunks and create a file for that at filePath
	assembler, err := assembler.NewAssembler(manifest, filePath)
	if err != nil {
		return nil, err
	}

	// runtime.Breakpoint()
	downloadCtx, cancel := context.WithCancel(context.Background())
	leecher := NewLeecher(manifest, cancel)

	n.KnownPeers.mu.RLock()
	for addrs, client := range n.KnownPeers.peers {
		//create a connection with the peer so that we can download chunks from it.
		if client == nil {
			conn, err := grpc.NewClient(addrs, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				return nil, err
			}
			// 3. Create the Client Stub from our generated protobuf code
			client = proto.NewP2PNodeClient(conn)
			n.KnownPeers.AddClient(addrs, client)
		}
		newWorker := NewWorker(downloadCtx, assembler, fileChunkDir, leecher.leechQueue, addrs, client, leecher)
		leecher.AddNewWorker(newWorker, addrs)
	}
	n.KnownPeers.mu.RUnlock()

	n.activeLeechers[manifest] = *leecher

	leecher.StartLeeching()

	return manifest, nil
}

func (n *Node) StopDownload(manifest *man.Manifest) {
	n.mu.Lock()
	leecher, ok := n.activeLeechers[manifest]
	n.mu.Unlock()
	if !ok {
		log.Printf("Failed to stop the download")
		return
	}
	leecher.StopLeecher()
	delete(n.activeLeechers, manifest)
	log.Printf("Download stopped for %s\n", manifest.Filename)
}

func chunkDirectorySetup(manifest *man.Manifest) (string, error) {
	// create a chunk directory if not already there
	chunkDir := common.GetFilePath(common.ChunkDir) //common.GetChunkSaveDir()
	if chunkDir == "" {
		return "", fmt.Errorf("failed to get chunk directory")
	}

	err := os.MkdirAll(chunkDir, 0755)
	if err != nil {
		return "", fmt.Errorf("failed to create chunk directory %s: %w", chunkDir, err)
	}

	// create another directory inside chunkDir to store the chunks
	fileChunkDirName, err := common.GetFileNameFromManifest(*manifest)
	if err != nil {
		return "", err
	}
	fileChunkDir := filepath.Join(chunkDir, fileChunkDirName)
	if err := os.MkdirAll(fileChunkDir, os.ModePerm); err != nil {
		return "", fmt.Errorf("failed to create chunks directory: %s for the file: %s to save the chunks: %w", fileChunkDir, manifest.Filename, err)
	}
	return fileChunkDir, nil
}

func downloadDirectorySetup(manifest *man.Manifest, downloadDir string) (string, error) {
	//create download directory if not already there
	err := os.MkdirAll(downloadDir, 0755)
	if err != nil {
		return "", fmt.Errorf("failed to create download directory %s: %w", downloadDir, err)
	}

	// create a file path to store the file that will be generated from chunks
	fileName, err := common.GetFileNameFromManifest(*manifest)
	if err != nil {
		return "", err
	}
	return filepath.Join(downloadDir, fileName), nil

}
