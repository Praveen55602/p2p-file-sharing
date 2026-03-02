package message

import "encoding/gob"

// MessageType defines the kind of command being sent
type MessageType int

const (
	MsgHandshake       MessageType = iota //0
	MsgProvideManifest                    // Node 1 sends the file blueprint to Node 2
	MsgProvideChunk                       // Node 1 sends the actual chunk bytes back
	MsgRequestChunk                       // Node 2 asks for a specific chunk hash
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

func init() {
	// ... existing registrations
	gob.Register(HandshakePayload{})
	gob.Register(PeerListPayload{})
}
