package p2p

import (
	"context"
	"log"
	"time"

	"github.com/Praveen55602/file-chunker/manifest"
)

type Leecher struct {
	manifest         *manifest.Manifest
	LeechingOn       map[string]*Worker
	Stop             context.CancelFunc
	downloadWatchDog *time.Timer
	leechQueue       chan string
	activeChunks     map[string]bool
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

	l.downloadWatchDog = time.AfterFunc(3*time.Minute, func() {
		log.Printf("No data received from any peers for the last %d minutes. Aborting download, Please try again after some time. \n", 3)
		l.StopLeecher()
	})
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
	l.downloadWatchDog.Reset(5 * time.Minute)
	for _, done := range l.activeChunks {
		if !done {
			return // Still missing chunks
		}
	}
	log.Printf("🎉 DOWNLOAD COMPLETE! for file %s\n", l.manifest.Filename)
	l.downloadWatchDog.Stop()
	//stop all the workers
	l.StopLeecher()
}
