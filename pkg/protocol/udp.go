package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// PacketKind categorizes packets received on a multiplexed UDP socket.
type PacketKind uint8

const (
	PacketUnknown PacketKind = iota
	PacketWireGuard
	PacketSTUN
	PacketEchoReq
	PacketEchoResp
	PacketPunchPing
	PacketPunchPong
	PacketRelayData
)

const (
	// CustomMagic is the leading byte for all LANParty custom UDP frames
	// (echo/probe, hole-punch ping/pong, and encrypted relay wrapper).
	CustomMagic byte = 0xFE

	// Sub-type bytes following CustomMagic.
	FrameEchoReq   byte = 0x01
	FrameEchoResp  byte = 0x02
	FramePunchPing byte = 0x03
	FramePunchPong byte = 0x04
	FrameRelayData byte = 0x10

	// STUNMagicCookie is RFC 5389 fixed magic cookie at bytes [4:8].
	STUNMagicCookie uint32 = 0x2112A442

	// RelayHeaderSize = Magic(1) + SubType(1) + SessionToken(8) + TargetPeerID(8) = 18 bytes.
	RelayHeaderSize = 18
)

var (
	ErrPacketTooShort = errors.New("packet too short")
	ErrInvalidMagic   = errors.New("invalid custom frame magic")
	ErrInvalidSubType = errors.New("invalid custom frame subtype")
)

// ClassifyPacket inspects a UDP datagram to route it safely on a multiplexed socket.
//
// Important protocol disambiguation:
//   - WireGuard messages start with type [1..4] followed by 3 reserved zero bytes ([1..4, 0, 0, 0]).
//   - STUN Binding Response starts with 0x01 0x01 (same first byte as WG Handshake Initiation!),
//     so STUN is identified by its RFC 5389 Magic Cookie (0x2112A442 at bytes 4..7) and top two zero bits.
//   - Custom LANParty frames always start with CustomMagic (0xFE).
func ClassifyPacket(b []byte) PacketKind {
	if len(b) < 2 {
		return PacketUnknown
	}

	// 1. Custom LANParty control / relay frames.
	if b[0] == CustomMagic {
		switch b[1] {
		case FrameEchoReq:
			return PacketEchoReq
		case FrameEchoResp:
			return PacketEchoResp
		case FramePunchPing:
			return PacketPunchPing
		case FramePunchPong:
			return PacketPunchPong
		case FrameRelayData:
			return PacketRelayData
		default:
			return PacketUnknown
		}
	}

	// 2. RFC 5389 STUN frames: top 2 bits of byte 0 are 00, length >= 20, magic cookie matches,
	// and the 16-bit STUN body length is 4-byte aligned and matches len(b)-20.
	if len(b) >= 20 && (b[0]&0xC0) == 0x00 && binary.BigEndian.Uint32(b[4:8]) == STUNMagicCookie {
		stunLen := int(binary.BigEndian.Uint16(b[2:4]))
		if stunLen%4 == 0 && 20+stunLen == len(b) {
			return PacketSTUN
		}
	}

	// 3. WireGuard frames: type in [1..4] and reserved bytes [1..3] are all zero.
	// Minimum WireGuard packet is 32 bytes (keepalive transport data is 32 bytes).
	if len(b) >= 4 && b[0] >= 1 && b[0] <= 4 && b[1] == 0 && b[2] == 0 && b[3] == 0 {
		return PacketWireGuard
	}

	return PacketUnknown
}

// RelayFrame wraps an opaque WireGuard ciphertext payload for relay forwarding.
// The relay server authenticates SessionToken and routes Payload to TargetPeerID
// without being able to decrypt the inner WireGuard datagram.
type RelayFrame struct {
	SessionToken uint64
	TargetPeerID uint64
	Payload      []byte
}

// EncodeRelayFrame encodes a RelayFrame into a newly allocated byte slice.
func EncodeRelayFrame(f RelayFrame) []byte {
	out := make([]byte, RelayHeaderSize+len(f.Payload))
	out[0] = CustomMagic
	out[1] = FrameRelayData
	binary.BigEndian.PutUint64(out[2:10], f.SessionToken)
	binary.BigEndian.PutUint64(out[10:18], f.TargetPeerID)
	copy(out[RelayHeaderSize:], f.Payload)
	return out
}

// DecodeRelayFrame parses a RelayFrame from raw UDP bytes.
// The returned Payload aliases b[RelayHeaderSize:].
func DecodeRelayFrame(b []byte) (RelayFrame, error) {
	if len(b) < RelayHeaderSize {
		return RelayFrame{}, fmt.Errorf("%w: got %d, want >= %d", ErrPacketTooShort, len(b), RelayHeaderSize)
	}
	if b[0] != CustomMagic {
		return RelayFrame{}, ErrInvalidMagic
	}
	if b[1] != FrameRelayData {
		return RelayFrame{}, ErrInvalidSubType
	}
	return RelayFrame{
		SessionToken: binary.BigEndian.Uint64(b[2:10]),
		TargetPeerID: binary.BigEndian.Uint64(b[10:18]),
		Payload:      b[RelayHeaderSize:],
	}, nil
}

// PunchFrame is a lightweight probe exchanged directly between peers during hole punching
// and periodic path-quality RTT measurement.
type PunchFrame struct {
	IsPong    bool
	Nonce     uint64
	SenderID  uint64
	Timestamp int64
}

const PunchFrameSize = 2 + 8 + 8 + 8

// EncodePunchFrame encodes a PunchPing or PunchPong frame.
func EncodePunchFrame(f PunchFrame) []byte {
	out := make([]byte, PunchFrameSize)
	out[0] = CustomMagic
	if f.IsPong {
		out[1] = FramePunchPong
	} else {
		out[1] = FramePunchPing
	}
	binary.BigEndian.PutUint64(out[2:10], f.Nonce)
	binary.BigEndian.PutUint64(out[10:18], f.SenderID)
	binary.BigEndian.PutUint64(out[18:26], uint64(f.Timestamp))
	return out
}

// DecodePunchFrame decodes a PunchPing or PunchPong frame.
func DecodePunchFrame(b []byte) (PunchFrame, error) {
	if len(b) < PunchFrameSize {
		return PunchFrame{}, fmt.Errorf("%w: got %d, want >= %d", ErrPacketTooShort, len(b), PunchFrameSize)
	}
	if b[0] != CustomMagic {
		return PunchFrame{}, ErrInvalidMagic
	}
	var isPong bool
	switch b[1] {
	case FramePunchPing:
		isPong = false
	case FramePunchPong:
		isPong = true
	default:
		return PunchFrame{}, ErrInvalidSubType
	}
	return PunchFrame{
		IsPong:    isPong,
		Nonce:     binary.BigEndian.Uint64(b[2:10]),
		SenderID:  binary.BigEndian.Uint64(b[10:18]),
		Timestamp: int64(binary.BigEndian.Uint64(b[18:26])),
	}, nil
}
