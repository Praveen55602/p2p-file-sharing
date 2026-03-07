package common

import (
	"fmt"
	"path/filepath"
	"runtime"

	"github.com/Praveen55602/file-chunker/manifest"
)

// later we'll make it constand and private
var (
	ChunkDir    = `../../p2p/chunk_dir`
	ManifestDir = `../../p2p/chunk_dir/testfile/testfile-manifest.json`
	DowloadDir  = `../../downloads`
)

func GetFileNameFromManifest(m manifest.Manifest) (string, error) {
	nameLen := len(m.Filename) - len(m.FileExtention)
	if nameLen <= 0 {
		return "", fmt.Errorf("malformed filename in manifest")
	}
	return m.Filename[:nameLen], nil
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
