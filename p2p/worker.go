package p2p

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"os"
	"p2p-network/p2p/proto"
	"path/filepath"
	"time"

	"github.com/Praveen55602/file-chunker/assembler"
)

type Worker struct {
	assembler     *assembler.Assembler
	chunksSaveDir string
	workQueue     chan string
	peerAddr      string
	peerClient    proto.P2PNodeClient
	downloadCtx   context.Context
	StopWorker    context.CancelFunc
	leecher       *Leecher
}

func NewWorker(ctx context.Context, assembler *assembler.Assembler, chunksSaveDir string, workQueue chan string, peerAddr string, peerClient proto.P2PNodeClient, leecher *Leecher) *Worker {

	w := &Worker{}
	w.downloadCtx, w.StopWorker = context.WithCancel(ctx)
	w.assembler = assembler
	w.chunksSaveDir = chunksSaveDir
	w.workQueue = workQueue
	w.peerAddr = peerAddr
	w.peerClient = peerClient
	w.leecher = leecher
	return w
}

func (w *Worker) Start() {
	//inform the client as well that we've planned to pull some chunks from them
	log.Printf("Started gRPC chunk worker for peer %s\n", w.peerAddr)
	for {
		select {
		case <-w.downloadCtx.Done():
			log.Printf("Shutting down worker for peer %s\n", w.peerAddr)
			return
		case hash, ok := <-w.workQueue:
			if !ok {
				log.Printf("Shuttting down worker for peer %s as channel is closed", w.peerAddr)
				return
			}
			w.HandleDownload(hash)
		}
	}
}

func (w *Worker) HandleDownload(hash string) {
	// 1. THE WATCHDOG: Give the peer exactly 10 seconds to stream the entire 512KB chunk.
	// If they fail, gRPC will automatically sever the stream and return an error!
	chunkCtx, cancel := context.WithTimeout(w.downloadCtx, 50*time.Second)
	defer cancel()
	chunkData, err := w.DownloadChunksFromStream(chunkCtx, hash)
	if err != nil {
		w.workQueue <- hash // Put it back on the conveyor belt
		time.Sleep(10 * time.Millisecond)
		return
	}

	//some delay in worker while assembling to see the workers in action
	time.Sleep(5 * time.Second)
	// Verify and Save
	err = w.assembler.WriteChunk(hash, chunkData)
	if err != nil {
		log.Printf("REJECTED CHUNK %s from %s: %v\n", hash[:8], w.peerAddr, err)
		w.workQueue <- hash // Data was corrupted, try again!
	} else {
		log.Printf("Successfully downloaded and verified chunk %s from %s\n", hash[:8], w.peerAddr)

		//save chunk
		if err := w.saveChunk(chunkData); err != nil {
			log.Print(err)
		}
		w.leecher.downloadProgress(hash)
	}
}

func (w *Worker) DownloadChunksFromStream(ctx context.Context, hash string) ([]byte, error) {
	//fix this part as well
	req := &proto.ChunkRequest{Hash: hash, ManifestId: "testfile.jpg"}
	stream, err := w.peerClient.DownloadChunk(ctx, req)
	if err != nil {
		// Did they explicitly tell us they don't have it?
		return nil, err
	}

	var chunkData []byte

	for {
		payload, err := stream.Recv()
		if err == io.EOF {
			return chunkData, nil
		}
		if err == nil {
			// Append the block to our buffer
			chunkData = append(chunkData, payload.Data...)
			continue
		}
		// log.Printf("Stream failed from %s for chunk %s: %v\n", w.peerAddr, hash[:8], err)
		return nil, err
	}
}

func (w *Worker) saveChunk(chunkData []byte) error {
	hash := sha256.Sum256(chunkData)
	hashedString := hex.EncodeToString(hash[:])
	chunkPath := filepath.Join(w.chunksSaveDir, hashedString)
	if err := os.WriteFile(chunkPath, chunkData, 0755); err != nil {
		return fmt.Errorf("failed to save chunk %s: %w", hashedString, err)
	}
	return nil
}
