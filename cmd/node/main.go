package main

import (
	"log"
	"p2p-network/p2p"
	"p2p-network/p2p/common"
	"path/filepath"
	"runtime"
	"time"

	"github.com/Praveen55602/file-chunker/chunker"
)

func main() {
	filePath := GetFilePath("../../testfile.jpg")
	if filePath == "" {
		log.Print("failed to get file path")
		return
	}

	outputDir := GetFilePath("../../p2p/chunk_dir/testfile")

	_, err := chunker.Split(filePath, outputDir, 900)
	if err != nil {
		log.Print(err)
		return
	}

	//simulate having 5 nodes
	node1 := p2p.NewNode("localhost:1000")
	go func() {
		if err := node1.Start(); err != nil {
			log.Fatalf("Critical server failure: %v", err)
		}
	}()
	node2 := p2p.NewNode("localhost:2000")
	go func() {
		if err := node2.Start(); err != nil {
			log.Fatalf("Critical server failure: %v", err)
		}
	}()
	node3 := p2p.NewNode("localhost:3000")
	go func() {
		if err := node3.Start(); err != nil {
			log.Fatalf("Critical server failure: %v", err)
		}
	}()
	node4 := p2p.NewNode("localhost:4000")
	go func() {
		if err := node4.Start(); err != nil {
			log.Fatalf("Critical server failure: %v", err)
		}
	}()

	//give some time for nodes to setup
	time.Sleep(1 * time.Second)
	node4.ConnectToPeer(node2.ListenAddr)
	time.Sleep(1 * time.Second)
	node2.ConnectToPeer(node3.ListenAddr)
	time.Sleep(1 * time.Second)
	node1.ConnectToPeer(node3.ListenAddr)

	//let network form
	time.Sleep(2 * time.Second)
	//start download on node1 so node1 will be the leecher and all other nodes will be seeders
	manifestDir := GetFilePath(common.ManifestDir)
	if manifestDir == "" {
		log.Print("failed to get manifest path")
		return
	}

	downloadDir := GetFilePath(common.DowloadDir)
	if downloadDir == "" {
		log.Print("failed to get download path")
		return
	}
	_, err = node1.StartDownload(manifestDir, downloadDir)
	if err != nil {
		log.Print(err)
		return
	}

	select {}
}

func GetFilePath(fileRelPathToMain string) string {
	_, filename, _, ok := runtime.Caller(0)
	if !ok {
		return ""
	}
	// Return the directory containing main.go
	baseDir := filepath.Dir(filename)
	return filepath.Clean(filepath.Join(baseDir, fileRelPathToMain))

}
