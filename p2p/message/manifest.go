package message

import (
	"encoding/gob"

	"github.com/Praveen55602/file-chunker/manifest"
)

// --- Specific Payload Structs ---

// ManifestPayload wraps the chunker Manifest
type ManifestPayload struct {
	Manifest *manifest.Manifest
}

// RequestChunkPayload is sent when a node wants a specific piece
type RequestChunkPayload struct {
	Hash string
	Addr string
}

// ProvideChunkPayload is the actual file data being transferred
type ProvideChunkPayload struct {
	Hash string
	Data []byte
}

func init() {
	// Register our custom payloads so the Gob encoder knows how to serialize them
	gob.Register(ManifestPayload{})
	gob.Register(RequestChunkPayload{})
	gob.Register(ProvideChunkPayload{})
}
