package p2p

// MessageType defines the kind of command being sent
type MessageType int

const (
	MsgHandshake MessageType = iota //0
	MsgRequestPeerList
	MsgProvidePeerList
	MsgRequestFile
	MsgProvideFileChunk
)

// Message is the standard envelope for all network communication
type Message struct {
	Type    MessageType
	Payload []byte // The actual data, formatted depending on the Type
}
