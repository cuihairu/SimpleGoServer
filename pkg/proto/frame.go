package proto

import "fmt"

type FrameType uint8

const (
	REQUEST     FrameType = iota // request; expects a RESPONSE with the same StreamId
	RESPONSE                     // response; correlated to REQUEST/HELLO/SUBSCRIBE by StreamId
	PUBLISH                      // publish; pushes to a topic (StreamId reused as the topic hash, payload carries the topic)
	SUBSCRIBE                    // subscribe to a topic
	UNSUBSCRIBE                  // unsubscribe from a topic
	PING                         // heartbeat probe
	PONG                         // heartbeat reply
	CLOSE                        // graceful-close notice; the peer may disconnect on its own once it sees it
	HELLO                        // handshake first frame, negotiating the protocol version (payload is a versions list)
)

func (t FrameType) String() string {
	switch t {
	case REQUEST:
		return "REQUEST"
	case RESPONSE:
		return "RESPONSE"
	case PUBLISH:
		return "PUBLISH"
	case SUBSCRIBE:
		return "SUBSCRIBE"
	case UNSUBSCRIBE:
		return "UNSUBSCRIBE"
	case PING:
		return "PING"
	case PONG:
		return "PONG"
	case CLOSE:
		return "CLOSE"
	case HELLO:
		return "HELLO"
	default:
		return fmt.Sprintf("FrameType(%d)", uint8(t))
	}
}

// HeaderSize is the fixed size of the frame header in bytes:
// [type:1][flags:1][streamId:4][length:4], all integers big-endian.
const HeaderSize = 10

// MaxFrameSize bounds the payload length accepted when decoding. A peer
// announcing a larger frame is treated as protocol error and disconnected,
// which keeps a malicious or broken peer from exhausting memory.
const MaxFrameSize = 1 << 20 // 1MB

type FrameHeader struct {
	FrameType FrameType
	Flags     uint8
	StreamId  uint32
	Length    int32
}

// Id packs frame type and stream id into a single 32-bit value,
// mainly for logging and tracing.
func (f *FrameHeader) Id() uint32 {
	return (uint32(f.FrameType) << 24) | (f.StreamId & 0x00FFFFFF)
}

func (f FrameHeader) String() string {
	return fmt.Sprintf("{type:%s flags:%d streamId:%d length:%d}", f.FrameType, f.Flags, f.StreamId, f.Length)
}

// Frame is a fully decoded protocol frame: header plus payload.
//
// Field order is deliberate: scratch sits between Header and Payload so the
// pointer field lands on an 8-byte boundary and the struct lands exactly on
// the 64-byte size class. The same fields appended after Payload measure 72
// bytes, which rounds up to the 80-byte class — 16 wasted bytes on every
// heap-allocated frame, including the ones the public EncodeJSON hands out.
type Frame struct {
	Header  FrameHeader
	scratch [HeaderSize]byte
	Payload []byte

	// Pool plumbing (unexported, invisible to composite literals with field
	// names): fromPool admits recycling, released makes release idempotent,
	// and payloadCell is the pool cell the payload buffer came from. scratch
	// above is an inline header read buffer — a decode reads its 10 header
	// bytes into space the frame already owns instead of allocating one per
	// frame. See pool.go for the ownership contract.
	fromPool    bool
	released    bool
	payloadCell *[]byte
}

func (f *Frame) String() string {
	return fmt.Sprintf("Frame(header:%s payload:%d bytes)", f.Header, len(f.Payload))
}
