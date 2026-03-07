package main

import (
	"bufio"
	"flag"
	"fmt"
	"log"
	"os"
	"p2p-network/p2p"
	"p2p-network/p2p/common"
	"time"
)

func main() {
	//open terminal open 4 instances of the program
	/*
		Step 1 open 4 instances of the program with following command in 4 terminals
			instance 1 ------
			go run ./cmd/node/main.go -listen=localhost:1000 -manifest="../../testfile-manifest.json" -chunks="../../p2p/test/chunks_dir1" -download="../../download_1"

			instance 2 -------
			go run ./cmd/node/main.go -listen=localhost:2000 -chunks="../../p2p/test/chunks_dir2" -peer=localhost:1000

			instance 3-------
			go run ./cmd/node/main.go -listen=localhost:3000 -chunks="../../p2p/test/chunks_dir3" -peer=localhost:2000

			instance 4---------
			go run ./cmd/node/main.go -listen=localhost:4000 -manifest="../../testfile-manifest.json" -chunks="../../p2p/test/chunks_dir4" -peer=localhost:2000 -download="../../download_4"

		Watch the network form, once the entire network is formed go onto step 2

		Step 2
			go into terminal with peer4 and type download and press enter, once done after that do the same in terminal 1 as well.

		watch peer 1 and peer 4 download chunks and serve at the same time
		peer 2 and peer 4 have some chunks for the file, while peer 3 has all the chunks. Once we start downloading all peers will start serving the leeching peers and leechers will also serve to each other all the chunks that they have downloaded. At the end we'll have 2 download folder 1 from peer 1 and other from peer 4 both will have the full file named testfile.jpg, both of them could be compared to original which is at location P2P/testfile.jpg. chunk_dir1 and chunk_dir4 will have all the chunks.

	*/
	listenAddr := flag.String("listen", ":3000", "Port to listen on")
	peerAddr := flag.String("peer", "", "Initial peer to connect to")
	manifestPath := flag.String("manifest", "", "path to manifest file relative to the main.go file")
	chunksPath := flag.String("chunks", "", "path to chunks directory relative to the main.go file")
	DowloadPath := flag.String("download", "", "path to the download directory relative to the main.go file")
	flag.Parse()

	if *chunksPath == "" {
		fmt.Print("Please provide chuks directory path")
		return
	}
	common.ChunkDir = *chunksPath

	node := p2p.NewNode(*listenAddr)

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

	inputChan := make(chan string)

	// Run input listener in a separate goroutine
	go func() {
		scanner := bufio.NewScanner(os.Stdin)
		for scanner.Scan() {
			inputChan <- scanner.Text()
		}
	}()

	for cmd := range inputChan {
		if cmd == "quit" {
			return
		}
		if cmd == "download" {
			if *manifestPath == "" {
				fmt.Print("manifest directory not provided")
				return
			}
			if *DowloadPath == "" {
				fmt.Print("download directory not provided")
				return
			}
			common.ManifestDir = *manifestPath
			common.DowloadDir = *DowloadPath
			manifestDir := common.GetFilePath(*manifestPath)
			if manifestDir == "" {
				log.Print("failed to get manifest path")
				return
			}

			downloadDir := common.GetFilePath(common.DowloadDir)
			if downloadDir == "" {
				log.Print("failed to get download path")
				return
			}
			_, err := node.StartDownload(manifestDir, downloadDir)
			if err != nil {
				log.Print(err)
				return
			}
			fmt.Println("Executing:", cmd)
		}
	}
}
