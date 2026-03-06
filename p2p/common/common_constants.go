package common

import (
	"fmt"
	"path/filepath"

	"github.com/Praveen55602/file-chunker/manifest"
)

// later we'll make it constand and private
var (
	ChunkGetDir  = `../../p2p/chunk_dir`
	ChunkSaveDir = `../../downloads/chunks`
	ManifestDir  = `../../p2p/chunk_dir/testfile/testfile-manifest.json`
	DowloadDir   = `../../downloads`
)

func GetChunksDir() (string, error) {
	return filepath.Abs(ChunkGetDir)
}

func GetChunkSaveDir() (string, error) {
	return ChunkSaveDir, nil //filepath.Abs(ChunkSaveDir)
}

func GetFileNameFromManifest(m manifest.Manifest) (string, error) {
	nameLen := len(m.Filename) - len(m.FileExtention)
	if nameLen <= 0 {
		return "", fmt.Errorf("malformed filename in manifest")
	}
	return m.Filename[:nameLen], nil
}
