package common

import (
	"fmt"

	"github.com/Praveen55602/file-chunker/manifest"
)

// later we'll make it constand and private
var (
	ChunkDir    = `P2P/p2p/chunks_dir`
	ManifestDir = ``
	DowloadDir  = `P2P/downloads`
)

func GetFileNameFromManifest(m manifest.Manifest) (string, error) {
	nameLen := len(m.Filename) - len(m.FileExtention)
	if nameLen <= 0 {
		return "", fmt.Errorf("malformed filename in manifest")
	}
	return m.Filename[:nameLen], nil
}
