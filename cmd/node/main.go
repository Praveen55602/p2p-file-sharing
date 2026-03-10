package main

import (
	"bufio"
	"flag"
	"fmt"
	"log"
	"os"
	"p2p-network/p2p"
	"p2p-network/p2p/common"
	"path/filepath"
	"strings"
	"time"
)

func main() {
	listenAddr := flag.String("listen", ":3000", "Port to listen on")
	advitise := flag.String("advertise", ":3000", "Public address for the node")
	flag.Parse()

	if *listenAddr == "" {
		log.Print("please provide listen address")
		return
	}
	if *advitise == "" {
		log.Print("please provide public address for the node")
		return
	}
	node := p2p.NewNode(*listenAddr, *advitise)

	go func() {
		if err := node.Start(); err != nil {
			log.Fatalf("Server failed: %v", err)
		}
	}()
	time.Sleep(1 * time.Second) // Let the server boot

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
		if strings.Contains(cmd, "download") {
			cmdData := strings.Split(cmd, " ")
			if len(cmdData) < 2 {
				log.Print("please provide manifest path ")
				continue
			}
			manifestPath := &cmdData[1]
			if *manifestPath == "" {
				log.Print("please provide manifest path ")
				continue
			}
			var err error
			common.ManifestDir, err = filepath.Abs(*manifestPath)
			if err != nil {
				log.Print(err)
				continue
			}

			downloadDir := common.GetFilePath(common.DowloadDir)
			if downloadDir == "" {
				log.Print("failed to get download path")
				return
			}
			_, err = node.StartDownload(common.ManifestDir, downloadDir)
			if err != nil {
				log.Print(err)
				continue
			}
			fmt.Println("Executing:", cmd)
		} else if strings.Contains(cmd, "connect") {
			cmdData := strings.Split(cmd, " ")
			if len(cmdData) < 2 {
				log.Print("please provide peer address ")
				continue
			}
			peerAddr := &cmdData[1]
			log.Printf("connecting to %s...\n", *peerAddr)
			if err := node.ConnectToPeer(*peerAddr); err != nil {
				log.Printf("Failed to connect to peer: %v", err)
			}
		}

	}
}
