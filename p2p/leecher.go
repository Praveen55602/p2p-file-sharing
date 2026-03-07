package p2p

import (
	"context"
	"log"

	"github.com/Praveen55602/file-chunker/manifest"
)

type Leecher struct {
	manifest     *manifest.Manifest
	LeechingOn   map[string]*Worker
	Stop         context.CancelFunc
	leechQueue   chan string
	activeChunks map[string]bool
}

func NewLeecher(manifest *manifest.Manifest, stop context.CancelFunc) *Leecher {
	return &Leecher{
		manifest:     manifest,
		LeechingOn:   make(map[string]*Worker),
		Stop:         stop,
		leechQueue:   make(chan string, 50000),
		activeChunks: make(map[string]bool),
	}
}

func (l *Leecher) StartLeeching() {
	for _, worker := range l.LeechingOn {
		go worker.Start()
	}
	for _, hash := range l.manifest.ChunkHashes {
		l.activeChunks[hash] = false
		l.leechQueue <- hash // The sleeping workers will instantly wake up!
	}
}

func (l *Leecher) AddNewWorker(worker *Worker, peerAddr string) {
	l.LeechingOn[peerAddr] = worker
}

func (l *Leecher) StopLeecher() {
	//once l.stop() is called all workers will also get stop automatically.
	l.Stop()
}

func (l *Leecher) downloadProgress(hash string) {
	l.activeChunks[hash] = true
	for _, done := range l.activeChunks {
		if !done {
			return // Still missing chunks
		}
	}
	log.Printf("🎉 DOWNLOAD COMPLETE! for file %s\n", l.manifest.Filename)
	//stop all the workers
	l.StopLeecher()
}
