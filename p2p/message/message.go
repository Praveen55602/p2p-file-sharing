package message

import "encoding/gob"

// MessageType defines the kind of command being sent
type MessageType int

const (
	MsgHandshake MessageType = iota //0
	MsgProvideManifest
	MsgProvideChunk
	MsgRequestChunk
	MsgCancelChunk
	MsgChunkNotFound
	MsgRequestPeers
	MsgProvidePeers
)

// Message is the standard envelope. // We use 'any' for the Payload so Gob can encode different structs.
type Message struct {
	Type    MessageType
	Payload any
}

// PeerListPayload holds an array of IP:Port strings
type PeerListPayload struct {
	Peers       []string
	SenderAddrs string
}

// HandshakePayload contains the true address the node accepts connections on
type HandshakePayload struct {
	ListenAddr string
}

type ChunkNotFoundPayload struct {
	Hash     string
	PeerAddr string
}

func init() {
	// ... existing registrations
	gob.Register(HandshakePayload{})
	gob.Register(PeerListPayload{})
	gob.Register(ChunkNotFoundPayload{})
}
